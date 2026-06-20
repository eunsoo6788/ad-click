package ensu.toy.clickhouse.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest
class OutboxEventRelayTests {

    @Autowired
    OutboxEventRepository repository;

    @Autowired
    OutboxEventRelay relay;

    @Autowired
    CapturingOutboxEventSender sender;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        jdbcTemplate.update("delete from async_shadow_billing_results");
        jdbcTemplate.update("delete from async_shadow_ad_state");
        jdbcTemplate.update("delete from processed_kafka_messages");
        jdbcTemplate.update("delete from ad_billing_summary");
        jdbcTemplate.update("delete from outbox_events");
        sender.reset();
    }

    @Test
    void publishesPendingEventsAndMarksThemPublished() {
        String eventId = repository.insertPending(
                "AD",
                "ad-outbox-1",
                "CLICK_BILLED",
                "{\"clickId\":\"click-1\"}",
                Instant.now());

        OutboxRelayResult result = relay.publishReadyEvents(10);

        assertThat(result.attempted()).isEqualTo(1);
        assertThat(result.published()).isEqualTo(1);
        assertThat(result.failed()).isZero();
        assertThat(sender.sentEvents()).extracting(OutboxEvent::id).containsExactly(eventId);

        OutboxEvent stored = repository.findById(eventId).orElseThrow();
        assertThat(stored.status()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(stored.publishedAt()).isNotNull();
        assertThat(stored.lastError()).isNull();
    }

    @Test
    void marksFailedEventsAndRetriesThemLater() {
        String eventId = repository.insertPending(
                "AD",
                "ad-outbox-2",
                "CLICK_BILLED",
                "{\"clickId\":\"click-2\"}",
                Instant.now());

        sender.failWith(new IllegalStateException("kafka unavailable"));
        OutboxRelayResult failedResult = relay.publishReadyEvents(10);

        assertThat(failedResult.attempted()).isEqualTo(1);
        assertThat(failedResult.published()).isZero();
        assertThat(failedResult.failed()).isEqualTo(1);

        OutboxEvent failed = repository.findById(eventId).orElseThrow();
        assertThat(failed.status()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(failed.attemptCount()).isEqualTo(1);
        assertThat(failed.lastError()).contains("kafka unavailable");

        sender.reset();
        OutboxRelayResult retryResult = relay.publishReadyEvents(10);

        assertThat(retryResult.attempted()).isEqualTo(1);
        assertThat(retryResult.published()).isEqualTo(1);
        assertThat(retryResult.failed()).isZero();
        assertThat(sender.sentEvents()).extracting(OutboxEvent::id).containsExactly(eventId);

        OutboxEvent published = repository.findById(eventId).orElseThrow();
        assertThat(published.status()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(published.attemptCount()).isEqualTo(1);
        assertThat(published.lastError()).isNull();
    }

    @TestConfiguration
    static class TestOutboxSenderConfiguration {

        @Bean
        CapturingOutboxEventSender capturingOutboxEventSender() {
            return new CapturingOutboxEventSender();
        }
    }

    static class CapturingOutboxEventSender implements OutboxEventSender {

        private final List<OutboxEvent> sentEvents = new CopyOnWriteArrayList<>();
        private RuntimeException failure;

        @Override
        public void send(OutboxEvent event) {
            sentEvents.add(event);
            if (failure != null) {
                throw failure;
            }
        }

        void failWith(RuntimeException failure) {
            this.failure = failure;
        }

        List<OutboxEvent> sentEvents() {
            return List.copyOf(sentEvents);
        }

        void reset() {
            sentEvents.clear();
            failure = null;
        }
    }
}
