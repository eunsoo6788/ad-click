package ensu.toy.clickhouse.shadow;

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
public class AsyncShadowBillingService {

    private static final String TOPIC = "click-billing-requested-events";
    private static final String EVENT_TYPE = "CLICK_BILLING_REQUESTED";

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    @Autowired
    public AsyncShadowBillingService(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this(jdbcTemplate, objectMapper, Clock.systemUTC());
    }

    AsyncShadowBillingService(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper, Clock clock) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.clock = clock;
    }

    @Transactional
    public AsyncShadowBillingResult project(String messageJson) {
        try {
            JsonNode envelope = objectMapper.readTree(messageJson);
            String messageId = requiredText(envelope, "outboxEventId");
            String eventType = requiredText(envelope, "eventType");
            if (!EVENT_TYPE.equals(eventType)) {
                throw new IllegalArgumentException("Unsupported event type: " + eventType);
            }

            AsyncShadowBillingResult existing = findResult(messageId);
            if (existing != null) {
                return existing;
            }

            boolean firstProcessing = markMessageProcessed(messageId, eventType);
            if (!firstProcessing) {
                AsyncShadowBillingResult duplicateResult = findResult(messageId);
                if (duplicateResult != null) {
                    return duplicateResult;
                }
                throw new IllegalStateException("Message was processed but shadow result is missing: " + messageId);
            }

            JsonNode payload = envelope.required("payload");
            String adId = requiredText(payload, "adId");
            String clickId = requiredText(payload, "clickId");
            long costPerClick = requiredLong(payload, "costPerClick");

            ShadowAdState state = loadOrCreateState(adId);
            Instant processedAt = Instant.now(clock);
            AsyncShadowBillingStatus shadowStatus;
            long amount = 0;
            long balanceAfter = state == null ? 0 : state.shadowBalanceAmount();
            String reason;

            if (state == null) {
                shadowStatus = AsyncShadowBillingStatus.AD_NOT_FOUND;
                reason = "AD_NOT_FOUND";
            } else if (state.shadowBalanceAmount() >= costPerClick) {
                amount = costPerClick;
                balanceAfter = state.shadowBalanceAmount() - costPerClick;
                debitShadowState(adId, costPerClick, processedAt);
                shadowStatus = AsyncShadowBillingStatus.BILLED;
                reason = "OK";
            } else {
                shadowStatus = AsyncShadowBillingStatus.BUDGET_EXHAUSTED;
                reason = "BUDGET_EXHAUSTED";
            }

            String actualStatus = actualClickStatus(clickId);
            boolean matchedActual = matchesActual(shadowStatus, actualStatus);
            insertResult(
                    messageId,
                    clickId,
                    adId,
                    shadowStatus,
                    actualStatus,
                    matchedActual,
                    amount,
                    balanceAfter,
                    reason,
                    processedAt);

            return findResult(messageId);
        } catch (Exception ex) {
            if (ex instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new IllegalArgumentException("Failed to project CLICK_BILLING_REQUESTED shadow event", ex);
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

    private ShadowAdState loadOrCreateState(String adId) {
        ShadowAdState existing = findState(adId);
        if (existing != null) {
            return existing;
        }

        AdSnapshot ad = findAdSnapshot(adId);
        if (ad == null) {
            return null;
        }

        try {
            Instant now = Instant.now(clock);
            jdbcTemplate.update("""
                    insert into async_shadow_ad_state (
                        ad_id,
                        cost_per_click,
                        initial_charged_amount,
                        shadow_spent_amount,
                        shadow_balance_amount,
                        updated_at
                    ) values (?, ?, ?, 0, ?, ?)
                    """,
                    adId,
                    ad.costPerClick(),
                    ad.chargedAmount(),
                    ad.chargedAmount(),
                    Timestamp.from(now));
        } catch (DuplicateKeyException ignored) {
            // Another consumer initialized this ad state first. Read the winner below.
        }
        return findState(adId);
    }

    private ShadowAdState findState(String adId) {
        return jdbcTemplate.query("""
                select ad_id, cost_per_click, shadow_balance_amount
                from async_shadow_ad_state
                where ad_id = ?
                """,
                rs -> {
                    if (!rs.next()) {
                        return null;
                    }
                    return new ShadowAdState(
                            rs.getString("ad_id"),
                            rs.getLong("cost_per_click"),
                            rs.getLong("shadow_balance_amount"));
                },
                adId);
    }

    private AdSnapshot findAdSnapshot(String adId) {
        return jdbcTemplate.query("""
                select id, cost_per_click, charged_amount
                from ads
                where id = ?
                """,
                rs -> {
                    if (!rs.next()) {
                        return null;
                    }
                    return new AdSnapshot(
                            rs.getString("id"),
                            rs.getLong("cost_per_click"),
                            rs.getLong("charged_amount"));
                },
                adId);
    }

    private void debitShadowState(String adId, long amount, Instant updatedAt) {
        jdbcTemplate.update("""
                update async_shadow_ad_state
                set
                    shadow_spent_amount = shadow_spent_amount + ?,
                    shadow_balance_amount = shadow_balance_amount - ?,
                    updated_at = ?
                where
                    ad_id = ?
                    and shadow_balance_amount >= ?
                """,
                amount,
                amount,
                Timestamp.from(updatedAt),
                adId,
                amount);
    }

    private String actualClickStatus(String clickId) {
        return jdbcTemplate.query("""
                select status
                from ad_clicks
                where click_id = ?
                """,
                rs -> rs.next() ? rs.getString("status") : null,
                clickId);
    }

    private boolean matchesActual(AsyncShadowBillingStatus shadowStatus, String actualStatus) {
        if (shadowStatus == AsyncShadowBillingStatus.BILLED) {
            return "BILLED".equals(actualStatus);
        }
        if (shadowStatus == AsyncShadowBillingStatus.BUDGET_EXHAUSTED) {
            return "REJECTED_BUDGET_EXHAUSTED".equals(actualStatus);
        }
        return actualStatus == null;
    }

    private void insertResult(
            String messageId,
            String clickId,
            String adId,
            AsyncShadowBillingStatus shadowStatus,
            String actualStatus,
            boolean matchedActual,
            long amount,
            long balanceAfter,
            String reason,
            Instant processedAt
    ) {
        jdbcTemplate.update("""
                insert into async_shadow_billing_results (
                    message_id,
                    click_id,
                    ad_id,
                    shadow_status,
                    actual_status,
                    matched_actual,
                    amount,
                    shadow_balance_after,
                    reason,
                    processed_at
                ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                messageId,
                clickId,
                adId,
                shadowStatus.name(),
                actualStatus,
                matchedActual,
                amount,
                balanceAfter,
                reason,
                Timestamp.from(processedAt));
    }

    private AsyncShadowBillingResult findResult(String messageId) {
        return jdbcTemplate.query("""
                select
                    message_id,
                    click_id,
                    ad_id,
                    shadow_status,
                    actual_status,
                    matched_actual,
                    amount,
                    shadow_balance_after,
                    reason,
                    processed_at
                from async_shadow_billing_results
                where message_id = ?
                """,
                rs -> {
                    if (!rs.next()) {
                        return null;
                    }
                    return new AsyncShadowBillingResult(
                            rs.getString("message_id"),
                            rs.getString("click_id"),
                            rs.getString("ad_id"),
                            AsyncShadowBillingStatus.valueOf(rs.getString("shadow_status")),
                            rs.getString("actual_status"),
                            rs.getBoolean("matched_actual"),
                            rs.getLong("amount"),
                            rs.getLong("shadow_balance_after"),
                            rs.getString("reason"),
                            rs.getTimestamp("processed_at").toInstant());
                },
                messageId);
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

    private record ShadowAdState(String adId, long costPerClick, long shadowBalanceAmount) {
    }

    private record AdSnapshot(String adId, long costPerClick, long chargedAmount) {
    }
}
