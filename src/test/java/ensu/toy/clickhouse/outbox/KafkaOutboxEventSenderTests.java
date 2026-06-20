package ensu.toy.clickhouse.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class KafkaOutboxEventSenderTests {

    private final KafkaTemplate<String, String> kafkaTemplate = mock();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final KafkaOutboxEventSender sender = new KafkaOutboxEventSender(
            kafkaTemplate,
            "outbox-events",
            "click-billed-events",
            "click-billing-requested-events");

    @Test
    void publishesClickBilledEventToClickBilledTopic() throws Exception {
        OutboxEvent event = clickBilledEvent();
        when(kafkaTemplate.send(eq("click-billed-events"), eq("ad-kafka-1"), org.mockito.ArgumentMatchers.anyString()))
                .thenReturn(CompletableFuture.<SendResult<String, String>>completedFuture(null));

        sender.send(event);

        ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(eq("click-billed-events"), eq("ad-kafka-1"), messageCaptor.capture());

        JsonNode envelope = objectMapper.readTree(messageCaptor.getValue());
        assertThat(envelope.get("outboxEventId").asText()).isEqualTo("outbox-kafka-1");
        assertThat(envelope.get("aggregateType").asText()).isEqualTo("AD");
        assertThat(envelope.get("aggregateId").asText()).isEqualTo("ad-kafka-1");
        assertThat(envelope.get("eventType").asText()).isEqualTo("CLICK_BILLED");
        assertThat(envelope.get("payload").get("clickId").asText()).isEqualTo("click-kafka-1");
        assertThat(envelope.get("payload").get("amount").asLong()).isEqualTo(100);
    }

    @Test
    void propagatesKafkaPublishFailure() {
        OutboxEvent event = clickBilledEvent();
        CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("broker down"));
        when(kafkaTemplate.send(eq("click-billed-events"), eq("ad-kafka-1"), org.mockito.ArgumentMatchers.anyString()))
                .thenReturn(failed);

        assertThatThrownBy(() -> sender.send(event))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Failed to publish outbox event outbox-kafka-1");
    }

    private OutboxEvent clickBilledEvent() {
        return new OutboxEvent(
                "outbox-kafka-1",
                "AD",
                "ad-kafka-1",
                "CLICK_BILLED",
                "click-billed-events",
                "{\"clickId\":\"click-kafka-1\",\"adId\":\"ad-kafka-1\",\"amount\":100,\"balanceAfter\":900}",
                """
                        {
                          "outboxEventId": "outbox-kafka-1",
                          "aggregateType": "AD",
                          "aggregateId": "ad-kafka-1",
                          "eventType": "CLICK_BILLED",
                          "createdAt": "2026-06-13T00:00:00Z",
                          "payload": {
                            "clickId": "click-kafka-1",
                            "adId": "ad-kafka-1",
                            "amount": 100,
                            "balanceAfter": 900
                          }
                        }
                        """,
                OutboxEventStatus.PENDING,
                0,
                null,
                Instant.parse("2026-06-13T00:00:00Z"),
                null);
    }
}
