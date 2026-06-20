package ensu.toy.clickhouse.analytics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest
class ClickBilledEventProjectionServiceTests {

    @Autowired
    ClickBilledEventProjectionService projectionService;

    @Autowired
    AdBillingSummaryRepository summaryRepository;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        jdbcTemplate.update("delete from async_shadow_billing_results");
        jdbcTemplate.update("delete from async_shadow_ad_state");
        jdbcTemplate.update("delete from ad_billing_summary");
        jdbcTemplate.update("delete from processed_kafka_messages");
    }

    @Test
    void projectsClickBilledEventIntoSummary() {
        ClickBilledEventProjectionResult result = projectionService.project(message(
                "outbox-projection-1",
                "ad-projection-1",
                "click-projection-1",
                100,
                900));

        assertThat(result.messageId()).isEqualTo("outbox-projection-1");
        assertThat(result.processed()).isTrue();

        AdBillingSummary summary = summaryRepository.findByAdId("ad-projection-1").orElseThrow();
        assertThat(summary.billedClickCount()).isEqualTo(1);
        assertThat(summary.billedAmount()).isEqualTo(100);
        assertThat(summary.lastClickId()).isEqualTo("click-projection-1");
        assertThat(summary.lastBilledAt()).isNotNull();
        assertThat(countRows("processed_kafka_messages")).isEqualTo(1);
    }

    @Test
    void ignoresDuplicateKafkaMessageByOutboxEventId() {
        String message = message(
                "outbox-duplicate-1",
                "ad-projection-duplicate",
                "click-projection-duplicate",
                100,
                900);

        ClickBilledEventProjectionResult first = projectionService.project(message);
        ClickBilledEventProjectionResult duplicate = projectionService.project(message);

        assertThat(first.processed()).isTrue();
        assertThat(duplicate.processed()).isFalse();

        AdBillingSummary summary = summaryRepository.findByAdId("ad-projection-duplicate").orElseThrow();
        assertThat(summary.billedClickCount()).isEqualTo(1);
        assertThat(summary.billedAmount()).isEqualTo(100);
        assertThat(countRows("processed_kafka_messages")).isEqualTo(1);
    }

    @Test
    void accumulatesDifferentMessagesForSameAd() {
        projectionService.project(message("outbox-same-ad-1", "ad-same", "click-1", 100, 900));
        projectionService.project(message("outbox-same-ad-2", "ad-same", "click-2", 250, 650));

        AdBillingSummary summary = summaryRepository.findByAdId("ad-same").orElseThrow();
        assertThat(summary.billedClickCount()).isEqualTo(2);
        assertThat(summary.billedAmount()).isEqualTo(350);
        assertThat(summary.lastClickId()).isEqualTo("click-2");
        assertThat(countRows("processed_kafka_messages")).isEqualTo(2);
    }

    @Test
    void rejectsUnsupportedEventType() {
        String message = """
                {
                  "outboxEventId": "outbox-wrong-type",
                  "aggregateType": "AD",
                  "aggregateId": "ad-wrong-type",
                  "eventType": "SOMETHING_ELSE",
                  "createdAt": "2026-06-13T00:00:00Z",
                  "payload": {}
                }
                """;

        assertThatThrownBy(() -> projectionService.project(message))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported event type");

        assertThat(countRows("processed_kafka_messages")).isZero();
    }

    private String message(String outboxEventId, String adId, String clickId, long amount, long balanceAfter) {
        return """
                {
                  "outboxEventId": "%s",
                  "aggregateType": "AD",
                  "aggregateId": "%s",
                  "eventType": "CLICK_BILLED",
                  "createdAt": "2026-06-13T00:00:00Z",
                  "payload": {
                    "clickId": "%s",
                    "adId": "%s",
                    "amount": %d,
                    "balanceAfter": %d,
                    "billedAt": "2026-06-13T00:00:00Z"
                  }
                }
                """.formatted(outboxEventId, adId, clickId, adId, amount, balanceAfter);
    }

    private int countRows(String table) {
        Integer count = jdbcTemplate.queryForObject("select count(*) from " + table, Integer.class);
        return count == null ? 0 : count;
    }
}
