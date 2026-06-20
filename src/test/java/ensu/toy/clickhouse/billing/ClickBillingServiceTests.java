package ensu.toy.clickhouse.billing;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest
class ClickBillingServiceTests {

    private static final String AD_ID = "ad-sync-step-1";

    @Autowired
    ClickBillingService clickBillingService;

    @Autowired
    BillingReconciliationService reconciliationService;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        jdbcTemplate.update("delete from async_shadow_billing_results");
        jdbcTemplate.update("delete from async_shadow_ad_state");
        jdbcTemplate.update("delete from processed_kafka_messages");
        jdbcTemplate.update("delete from ad_billing_summary");
        jdbcTemplate.update("delete from outbox_events");
        jdbcTemplate.update("delete from billing_ledger");
        jdbcTemplate.update("delete from ad_clicks");
        jdbcTemplate.update("delete from ads");
    }

    @Test
    void billsOnlyOnceForSameClickId() {
        insertActiveAd(AD_ID, 100, 1_000);

        ClickBillingResult first = clickBillingService.billClick("click-duplicate", AD_ID);
        List<ClickBillingResult> retries = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            retries.add(clickBillingService.billClick("click-duplicate", AD_ID));
        }

        assertThat(first.status()).isEqualTo(ClickBillingStatus.BILLED);
        assertThat(retries).allMatch(result -> result.status() == ClickBillingStatus.DUPLICATE);
        assertThat(countRows("billing_ledger", "type = 'CLICK_DEBIT'")).isEqualTo(1);
        assertThat(countRows("ad_clicks", "click_id = 'click-duplicate'")).isEqualTo(1);
        assertThat(countRows("outbox_events", "event_type = 'CLICK_BILLED'")).isEqualTo(1);
        assertThat(countRows("outbox_events", "event_type = 'CLICK_BILLING_REQUESTED'")).isEqualTo(1);
        assertThat(countRows("outbox_events", "status = 'PENDING'")).isEqualTo(2);
        assertThat(balanceOf(AD_ID)).isEqualTo(900);
        assertThat(reconciliationService.validate().healthy()).isTrue();
    }

    @Test
    void neverOverdrawsBalanceUnderConcurrentClicks() throws Exception {
        insertActiveAd(AD_ID, 100, 1_000);

        int requestCount = 100;
        CountDownLatch start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(16);
        List<Future<ClickBillingResult>> futures = new ArrayList<>();

        for (int i = 0; i < requestCount; i++) {
            String clickId = "click-concurrent-" + i;
            futures.add(executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return clickBillingService.billClick(clickId, AD_ID);
            }));
        }

        start.countDown();

        List<ClickBillingResult> results = new ArrayList<>();
        for (Future<ClickBillingResult> future : futures) {
            results.add(future.get(10, TimeUnit.SECONDS));
        }
        executor.shutdown();

        assertThat(results).filteredOn(ClickBillingResult::billed).hasSize(10);
        assertThat(results).filteredOn(result -> result.status() == ClickBillingStatus.BUDGET_EXHAUSTED).hasSize(90);
        assertThat(balanceOf(AD_ID)).isZero();
        assertThat(statusOf(AD_ID)).isEqualTo("PAUSED_BUDGET_EXHAUSTED");
        assertThat(countRows("billing_ledger", "type = 'CLICK_DEBIT'")).isEqualTo(10);
        assertThat(countRows("ad_clicks", "status = 'BILLED'")).isEqualTo(10);
        assertThat(countRows("ad_clicks", "status = 'REJECTED_BUDGET_EXHAUSTED'")).isEqualTo(90);
        assertThat(countRows("outbox_events", "event_type = 'CLICK_BILLED'")).isEqualTo(10);
        assertThat(countRows("outbox_events", "event_type = 'CLICK_BILLING_REQUESTED'")).isEqualTo(100);
        assertThat(reconciliationService.validate().healthy()).isTrue();
    }

    @Test
    void reconciliationFindsBalanceMismatch() {
        insertActiveAd(AD_ID, 100, 1_000);
        clickBillingService.billClick("click-reconcile", AD_ID);

        jdbcTemplate.update("update ads set balance_amount = 123 where id = ?", AD_ID);

        assertThat(reconciliationService.findBalanceMismatches())
                .singleElement()
                .satisfies(mismatch -> {
                    assertThat(mismatch.adId()).isEqualTo(AD_ID);
                    assertThat(mismatch.storedBalance()).isEqualTo(123);
                    assertThat(mismatch.ledgerBalance()).isEqualTo(900);
                });

        assertThat(reconciliationService.validate().issuesOfType(BillingReconciliationIssueType.BALANCE_MISMATCH))
                .singleElement()
                .satisfies(issue -> {
                    assertThat(issue.adId()).isEqualTo(AD_ID);
                    assertThat(issue.expectedAmount()).isEqualTo(900);
                    assertThat(issue.actualAmount()).isEqualTo(123);
                });
    }

    private void insertActiveAd(String adId, long costPerClick, long chargedAmount) {
        Instant now = Instant.now();
        jdbcTemplate.update("""
                insert into ads (
                    id,
                    title,
                    cost_per_click,
                    charged_amount,
                    spent_amount,
                    balance_amount,
                    status,
                    created_at,
                    updated_at
                ) values (?, ?, ?, ?, 0, ?, 'ACTIVE', ?, ?)
                """,
                adId,
                "step 1 ad",
                costPerClick,
                chargedAmount,
                chargedAmount,
                Timestamp.from(now),
                Timestamp.from(now));

        jdbcTemplate.update("""
                insert into billing_ledger (
                    id,
                    ad_id,
                    click_id,
                    type,
                    amount,
                    balance_after,
                    memo,
                    request_id,
                    created_at
                ) values (?, ?, null, 'CHARGE', ?, ?, ?, ?, ?)
                """,
                UUID.randomUUID().toString(),
                adId,
                chargedAmount,
                chargedAmount,
                "test charge",
                "charge-" + UUID.randomUUID(),
                Timestamp.from(now));
    }

    private long balanceOf(String adId) {
        return jdbcTemplate.queryForObject("select balance_amount from ads where id = ?", Long.class, adId);
    }

    private String statusOf(String adId) {
        return jdbcTemplate.queryForObject("select status from ads where id = ?", String.class, adId);
    }

    private int countRows(String table, String whereClause) {
        Integer count = jdbcTemplate.queryForObject("select count(*) from " + table + " where " + whereClause, Integer.class);
        return count == null ? 0 : count;
    }
}
