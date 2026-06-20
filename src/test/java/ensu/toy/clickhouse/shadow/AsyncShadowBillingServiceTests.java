package ensu.toy.clickhouse.shadow;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest
class AsyncShadowBillingServiceTests {

    private static final String AD_ID = "ad-shadow-1";

    @Autowired
    AsyncShadowBillingService shadowBillingService;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        jdbcTemplate.update("delete from async_shadow_billing_results");
        jdbcTemplate.update("delete from async_shadow_ad_state");
        jdbcTemplate.update("delete from ad_billing_summary");
        jdbcTemplate.update("delete from processed_kafka_messages");
        jdbcTemplate.update("delete from outbox_events");
        jdbcTemplate.update("delete from billing_ledger");
        jdbcTemplate.update("delete from ad_clicks");
        jdbcTemplate.update("delete from ads");
    }

    @Test
    void projectsRequestedClickAsShadowBilledWhenBudgetExists() {
        insertActiveAd(AD_ID, 100, 1_000);
        insertActualClick("click-shadow-1", AD_ID, "BILLED");

        AsyncShadowBillingResult result = shadowBillingService.project(requestedMessage(
                "shadow-message-1",
                AD_ID,
                "click-shadow-1",
                100));

        assertThat(result.shadowStatus()).isEqualTo(AsyncShadowBillingStatus.BILLED);
        assertThat(result.actualStatus()).isEqualTo("BILLED");
        assertThat(result.matchedActual()).isTrue();
        assertThat(result.amount()).isEqualTo(100);
        assertThat(result.shadowBalanceAfter()).isEqualTo(900);
        assertThat(countRows("processed_kafka_messages")).isEqualTo(1);
    }

    @Test
    void ignoresDuplicateShadowMessage() {
        insertActiveAd(AD_ID, 100, 1_000);
        insertActualClick("click-shadow-dup", AD_ID, "BILLED");
        String message = requestedMessage("shadow-message-dup", AD_ID, "click-shadow-dup", 100);

        AsyncShadowBillingResult first = shadowBillingService.project(message);
        AsyncShadowBillingResult duplicate = shadowBillingService.project(message);

        assertThat(first).isEqualTo(duplicate);
        assertThat(countRows("async_shadow_billing_results")).isEqualTo(1);
        assertThat(shadowBalanceOf(AD_ID)).isEqualTo(900);
        assertThat(countRows("processed_kafka_messages")).isEqualTo(1);
    }

    @Test
    void projectsBudgetExhaustedAndMatchesActualRejection() {
        insertActiveAd(AD_ID, 100, 100);
        insertActualClick("click-shadow-ok", AD_ID, "BILLED");
        insertActualClick("click-shadow-exhausted", AD_ID, "REJECTED_BUDGET_EXHAUSTED");

        AsyncShadowBillingResult first = shadowBillingService.project(requestedMessage(
                "shadow-message-ok",
                AD_ID,
                "click-shadow-ok",
                100));
        AsyncShadowBillingResult second = shadowBillingService.project(requestedMessage(
                "shadow-message-exhausted",
                AD_ID,
                "click-shadow-exhausted",
                100));

        assertThat(first.shadowStatus()).isEqualTo(AsyncShadowBillingStatus.BILLED);
        assertThat(second.shadowStatus()).isEqualTo(AsyncShadowBillingStatus.BUDGET_EXHAUSTED);
        assertThat(second.actualStatus()).isEqualTo("REJECTED_BUDGET_EXHAUSTED");
        assertThat(second.matchedActual()).isTrue();
        assertThat(second.shadowBalanceAfter()).isZero();
    }

    @Test
    void detectsMismatchAgainstActualSynchronousResult() {
        insertActiveAd(AD_ID, 100, 100);
        insertActualClick("click-shadow-mismatch", AD_ID, "BILLED");
        shadowBillingService.project(requestedMessage("shadow-message-first", AD_ID, "click-shadow-first", 100));

        AsyncShadowBillingResult mismatch = shadowBillingService.project(requestedMessage(
                "shadow-message-mismatch",
                AD_ID,
                "click-shadow-mismatch",
                100));

        assertThat(mismatch.shadowStatus()).isEqualTo(AsyncShadowBillingStatus.BUDGET_EXHAUSTED);
        assertThat(mismatch.actualStatus()).isEqualTo("BILLED");
        assertThat(mismatch.matchedActual()).isFalse();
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
                ) values (?, 'shadow ad', ?, ?, 0, ?, 'ACTIVE', ?, ?)
                """,
                adId,
                costPerClick,
                chargedAmount,
                chargedAmount,
                Timestamp.from(now),
                Timestamp.from(now));
    }

    private void insertActualClick(String clickId, String adId, String status) {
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
                ) values (?, ?, ?, ?, 'fixture', ?, ?, ?)
                """,
                UUID.randomUUID().toString(),
                clickId,
                adId,
                status,
                Timestamp.from(now),
                Timestamp.from(now),
                Timestamp.from(now));
    }

    private String requestedMessage(String outboxEventId, String adId, String clickId, long costPerClick) {
        return """
                {
                  "outboxEventId": "%s",
                  "aggregateType": "AD",
                  "aggregateId": "%s",
                  "eventType": "CLICK_BILLING_REQUESTED",
                  "createdAt": "2026-06-13T00:00:00Z",
                  "payload": {
                    "clickId": "%s",
                    "adId": "%s",
                    "costPerClick": %d,
                    "requestedAt": "2026-06-13T00:00:00Z"
                  }
                }
                """.formatted(outboxEventId, adId, clickId, adId, costPerClick);
    }

    private int countRows(String table) {
        Integer count = jdbcTemplate.queryForObject("select count(*) from " + table, Integer.class);
        return count == null ? 0 : count;
    }

    private long shadowBalanceOf(String adId) {
        Long balance = jdbcTemplate.queryForObject(
                "select shadow_balance_amount from async_shadow_ad_state where ad_id = ?",
                Long.class,
                adId);
        return balance == null ? 0 : balance;
    }
}
