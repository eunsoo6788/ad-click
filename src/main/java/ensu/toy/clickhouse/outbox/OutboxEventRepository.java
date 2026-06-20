package ensu.toy.clickhouse.outbox;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class OutboxEventRepository {

    private static final RowMapper<OutboxEvent> ROW_MAPPER = (rs, rowNum) -> new OutboxEvent(
            rs.getString("id"),
            rs.getString("aggregate_type"),
            rs.getString("aggregate_id"),
            rs.getString("event_type"),
            rs.getString("topic"),
            rs.getString("payload_json"),
            rs.getString("message_json"),
            OutboxEventStatus.valueOf(rs.getString("status")),
            rs.getInt("attempt_count"),
            rs.getString("last_error"),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("published_at") == null ? null : rs.getTimestamp("published_at").toInstant());

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public OutboxEventRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public String insertPending(
            String aggregateType,
            String aggregateId,
            String eventType,
            String payloadJson,
            Instant createdAt
    ) {
        String id = UUID.randomUUID().toString();
        String topic = topicFor(eventType);
        String messageJson = messageJson(id, aggregateType, aggregateId, eventType, payloadJson, createdAt);
        jdbcTemplate.update("""
                insert into outbox_events (
                    id,
                    aggregate_type,
                    aggregate_id,
                    event_type,
                    topic,
                    payload_json,
                    message_json,
                    status,
                    attempt_count,
                    created_at
                ) values (?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?)
                """,
                id,
                aggregateType,
                aggregateId,
                eventType,
                topic,
                payloadJson,
                messageJson,
                Timestamp.from(createdAt));
        return id;
    }

    public List<OutboxEvent> findReadyToPublish(int limit) {
        return jdbcTemplate.query("""
                select
                    id,
                    aggregate_type,
                    aggregate_id,
                    event_type,
                    topic,
                    payload_json,
                    message_json,
                    status,
                    attempt_count,
                    last_error,
                    created_at,
                    published_at
                from outbox_events
                where status in ('PENDING', 'FAILED')
                order by created_at, id
                limit ?
                """,
                ROW_MAPPER,
                limit);
    }

    public Optional<OutboxEvent> findById(String id) {
        return jdbcTemplate.query("""
                select
                    id,
                    aggregate_type,
                    aggregate_id,
                    event_type,
                    topic,
                    payload_json,
                    message_json,
                    status,
                    attempt_count,
                    last_error,
                    created_at,
                    published_at
                from outbox_events
                where id = ?
                """, ROW_MAPPER, id).stream().findFirst();
    }

    public void markPublished(String id, Instant publishedAt) {
        jdbcTemplate.update("""
                update outbox_events
                set
                    status = 'PUBLISHED',
                    published_at = ?,
                    last_error = null
                where id = ?
                """,
                Timestamp.from(publishedAt),
                id);
    }

    public void markFailed(String id, String errorMessage) {
        jdbcTemplate.update("""
                update outbox_events
                set
                    status = 'FAILED',
                    attempt_count = attempt_count + 1,
                    last_error = ?
                where id = ?
                """,
                abbreviate(errorMessage),
                id);
    }

    private String abbreviate(String value) {
        if (value == null) {
            return null;
        }
        return value.length() <= 1000 ? value : value.substring(0, 1000);
    }

    private String topicFor(String eventType) {
        return switch (eventType) {
            case "CLICK_BILLED" -> "click-billed-events";
            case "CLICK_BILLING_REQUESTED" -> "click-billing-requested-events";
            default -> "outbox-events";
        };
    }

    private String messageJson(
            String id,
            String aggregateType,
            String aggregateId,
            String eventType,
            String payloadJson,
            Instant createdAt
    ) {
        try {
            JsonNode payload = objectMapper.readTree(payloadJson);
            return objectMapper.writeValueAsString(Map.of(
                    "outboxEventId", id,
                    "aggregateType", aggregateType,
                    "aggregateId", aggregateId,
                    "eventType", eventType,
                    "createdAt", createdAt.toString(),
                    "payload", payload));
        } catch (Exception ex) {
            throw new IllegalArgumentException("Failed to build outbox message JSON", ex);
        }
    }
}
