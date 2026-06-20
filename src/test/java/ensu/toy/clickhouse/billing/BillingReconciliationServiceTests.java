package ensu.toy.clickhouse.billing;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest
class BillingReconciliationServiceTests {

    private static final String AD_ID = "ad-reconciliation-step-2";

    @Autowired
    BillingReconciliationService reconciliationService;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        cleanTables();
    }

    @AfterEach
    void tearDown() {
        cleanTables();
        ensureClickDebitUniqueIndex();
    }

    @Test
    void reportsHealthyWhenLedgerAndClickStateMatch() {
        insertActiveAd(AD_ID, 100, 1_000);
        insertBilledClickWithDebit("click-ok", AD_ID, 100, 900);

        BillingReconciliationReport report = reconciliationService.validate();

        assertThat(report.healthy()).isTrue();
        assertThat(report.issues()).isEmpty();
    }

    @Test
    void reportsSpentAmountMismatch() {
        insertActiveAd(AD_ID, 100, 1_000);
        insertBilledClickWithDebit("click-spent-mismatch", AD_ID, 100, 900);
        jdbcTemplate.update("update ads set spent_amount = 777 where id = ?", AD_ID);

        BillingReconciliationReport report = reconciliationService.validate();

        assertThat(report.issuesOfType(BillingReconciliationIssueType.SPENT_AMOUNT_MISMATCH))
                .singleElement()
                .satisfies(issue -> {
                    assertThat(issue.adId()).isEqualTo(AD_ID);
                    assertThat(issue.expectedAmount()).isEqualTo(100);
                    assertThat(issue.actualAmount()).isEqualTo(777);
                });
    }

    @Test
    void reportsBilledClickWithoutDebit() {
        insertActiveAd(AD_ID, 100, 1_000);
        insertClick("click-missing-debit", AD_ID, "BILLED", "OK");

        BillingReconciliationReport report = reconciliationService.validate();

        assertThat(report.issuesOfType(BillingReconciliationIssueType.BILLED_CLICK_WITHOUT_DEBIT))
                .singleElement()
                .satisfies(issue -> {
                    assertThat(issue.adId()).isEqualTo(AD_ID);
                    assertThat(issue.referenceId()).isEqualTo("click-missing-debit");
                });
    }

    @Test
    void reportsDebitWithoutBilledClick() {
        insertActiveAd(AD_ID, 100, 1_000);
        insertClick("click-rejected-with-debit", AD_ID, "REJECTED_BUDGET_EXHAUSTED", "BUDGET_EXHAUSTED");
        insertClickDebit(AD_ID, "click-rejected-with-debit", 100, 900);

        BillingReconciliationReport report = reconciliationService.validate();

        assertThat(report.issuesOfType(BillingReconciliationIssueType.DEBIT_WITHOUT_BILLED_CLICK))
                .singleElement()
                .satisfies(issue -> {
                    assertThat(issue.adId()).isEqualTo(AD_ID);
                    assertThat(issue.referenceId()).isEqualTo("click-rejected-with-debit");
                });
    }

    @Test
    void reportsDuplicateClickDebitWhenDatabaseDefenseIsBypassed() {
        insertActiveAd(AD_ID, 100, 1_000);
        insertClick("click-duplicate-ledger", AD_ID, "BILLED", "OK");

        jdbcTemplate.execute("drop index if exists uq_billing_click_debit");
        insertClickDebit(AD_ID, "click-duplicate-ledger", 100, 900);
        insertClickDebit(AD_ID, "click-duplicate-ledger", 100, 800);

        BillingReconciliationReport report = reconciliationService.validate();

        assertThat(report.issuesOfType(BillingReconciliationIssueType.DUPLICATE_CLICK_DEBIT))
                .singleElement()
                .satisfies(issue -> {
                    assertThat(issue.adId()).isEqualTo(AD_ID);
                    assertThat(issue.referenceId()).isEqualTo("click-duplicate-ledger");
                    assertThat(issue.expectedAmount()).isEqualTo(1);
                    assertThat(issue.actualAmount()).isEqualTo(2);
                });
    }

    @Test
    void reportsUnknownLedgerType() {
        insertActiveAd(AD_ID, 100, 1_000);
        Instant now = Instant.now();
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
                ) values (?, ?, null, 'SURPRISE', 1, 1, 'bad fixture', ?, ?)
                """,
                UUID.randomUUID().toString(),
                AD_ID,
                "unknown-" + UUID.randomUUID(),
                Timestamp.from(now));

        BillingReconciliationReport report = reconciliationService.validate();

        assertThat(report.issuesOfType(BillingReconciliationIssueType.UNKNOWN_LEDGER_TYPE))
                .singleElement()
                .satisfies(issue -> {
                    assertThat(issue.adId()).isEqualTo(AD_ID);
                    assertThat(issue.message()).contains("SURPRISE");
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
                "step 2 ad",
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

    private void insertBilledClickWithDebit(String clickId, String adId, long amount, long balanceAfter) {
        insertClick(clickId, adId, "BILLED", "OK");
        insertClickDebit(adId, clickId, amount, balanceAfter);
        jdbcTemplate.update("""
                update ads
                set
                    spent_amount = spent_amount + ?,
                    balance_amount = balance_amount - ?
                where id = ?
                """,
                amount,
                amount,
                adId);
    }

    private void insertClick(String clickId, String adId, String status, String reason) {
        Instant now = Instant.now();
        jdbcTemplate.update("""
                insert into ad_clicks (
                    id,
                    click_id,
                    ad_id,
                    status,
                    decision_reason,
                    clicked_at,
                    created_at,
                    updated_at
                ) values (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                UUID.randomUUID().toString(),
                clickId,
                adId,
                status,
                reason,
                Timestamp.from(now),
                Timestamp.from(now),
                Timestamp.from(now));
    }

    private void insertClickDebit(String adId, String clickId, long amount, long balanceAfter) {
        jdbcTemplate.update("""
                insert into billing_ledger (
                    id,
                    ad_id,
                    click_id,
                    type,
                    amount,
                    balance_after,
                    memo,
                    created_at
                ) values (?, ?, ?, 'CLICK_DEBIT', ?, ?, 'test debit', ?)
                """,
                UUID.randomUUID().toString(),
                adId,
                clickId,
                amount,
                balanceAfter,
                Timestamp.from(Instant.now()));
    }

    private void cleanTables() {
        jdbcTemplate.update("delete from async_shadow_billing_results");
        jdbcTemplate.update("delete from async_shadow_ad_state");
        jdbcTemplate.update("delete from processed_kafka_messages");
        jdbcTemplate.update("delete from ad_billing_summary");
        jdbcTemplate.update("delete from outbox_events");
        jdbcTemplate.update("delete from billing_ledger");
        jdbcTemplate.update("delete from ad_clicks");
        jdbcTemplate.update("delete from ads");
    }

    private void ensureClickDebitUniqueIndex() {
        jdbcTemplate.execute("""
                create unique index if not exists uq_billing_click_debit
                    on billing_ledger(click_id, type)
                """);
    }
}
