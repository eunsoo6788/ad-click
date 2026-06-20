package ensu.toy.clickhouse.analytics;

import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ClickBilledEventProjectionService {

    private static final String TOPIC = "click-billed-events";
    private static final String EVENT_TYPE = "CLICK_BILLED";

    private final JdbcTemplate jdbcTemplate;
    private final AdBillingSummaryRepository summaryRepository;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    @Autowired
    public ClickBilledEventProjectionService(
            JdbcTemplate jdbcTemplate,
            AdBillingSummaryRepository summaryRepository,
            ObjectMapper objectMapper
    ) {
        this(jdbcTemplate, summaryRepository, objectMapper, Clock.systemUTC());
    }

    ClickBilledEventProjectionService(
            JdbcTemplate jdbcTemplate,
            AdBillingSummaryRepository summaryRepository,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.summaryRepository = summaryRepository;
        this.objectMapper = objectMapper;
        this.clock = clock;
    }

    @Transactional
    public ClickBilledEventProjectionResult project(String messageJson) {
        try {
            JsonNode envelope = objectMapper.readTree(messageJson);
            String messageId = requiredText(envelope, "outboxEventId");
            String eventType = requiredText(envelope, "eventType");
            if (!EVENT_TYPE.equals(eventType)) {
                throw new IllegalArgumentException("Unsupported event type: " + eventType);
            }

            boolean firstProcessing = markMessageProcessed(messageId, eventType);
            if (!firstProcessing) {
                return new ClickBilledEventProjectionResult(messageId, false);
            }

            JsonNode payload = envelope.required("payload");
            String adId = requiredText(payload, "adId");
            String clickId = requiredText(payload, "clickId");
            long amount = requiredLong(payload, "amount");
            Instant billedAt = Instant.parse(requiredText(payload, "billedAt"));
            summaryRepository.addClickBilling(adId, clickId, amount, billedAt, Instant.now(clock));
            return new ClickBilledEventProjectionResult(messageId, true);
        } catch (Exception ex) {
            if (ex instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new IllegalArgumentException("Failed to project CLICK_BILLED event", ex);
        }
    }

    private boolean markMessageProcessed(String messageId, String eventType) {
        try {
            jdbcTemplate.update("""
                    insert into processed_kafka_messages (
                        message_id,
                        topic,
                        event_type,
                        processed_at
                    ) values (?, ?, ?, ?)
                    """,
                    messageId,
                    TOPIC,
                    eventType,
                    Timestamp.from(Instant.now(clock)));
            return true;
        } catch (DuplicateKeyException ex) {
            return false;
        }
    }

    private String requiredText(JsonNode node, String fieldName) {
        JsonNode value = node.required(fieldName);
        if (!value.isTextual()) {
            throw new IllegalArgumentException(fieldName + " must be a string");
        }
        return value.asText();
    }

    private long requiredLong(JsonNode node, String fieldName) {
        JsonNode value = node.required(fieldName);
        if (!value.canConvertToLong()) {
            throw new IllegalArgumentException(fieldName + " must be a number");
        }
        return value.asLong();
    }
}
