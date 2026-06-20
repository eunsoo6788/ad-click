package ensu.toy.clickhouse.outbox;

import java.time.Instant;

public record OutboxEvent(
        String id,
        String aggregateType,
        String aggregateId,
        String eventType,
        String topic,
        String payloadJson,
        String messageJson,
        OutboxEventStatus status,
        int attemptCount,
        String lastError,
        Instant createdAt,
        Instant publishedAt
) {
}
