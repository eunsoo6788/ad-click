package ensu.toy.clickhouse.billing;

import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import ensu.toy.clickhouse.outbox.OutboxEventRepository;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ClickBillingService {

    private final JdbcTemplate jdbcTemplate;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    @Autowired
    public ClickBillingService(
            JdbcTemplate jdbcTemplate,
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper
    ) {
        this(jdbcTemplate, outboxEventRepository, objectMapper, Clock.systemUTC());
    }

    ClickBillingService(
            JdbcTemplate jdbcTemplate,
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
        this.clock = clock;
    }

    @Transactional
    public ClickBillingResult billClick(String clickId, String adId) {
        Objects.requireNonNull(clickId, "clickId must not be null");
        Objects.requireNonNull(adId, "adId must not be null");

        AdForBilling ad = findAd(adId);
        if (ad == null) {
            return new ClickBillingResult(clickId, adId, ClickBillingStatus.AD_NOT_FOUND, "AD_NOT_FOUND", 0, 0);
        }

        Instant now = Instant.now(clock);
        int inserted;
        try {
            inserted = jdbcTemplate.update("""
                    insert into ad_clicks (
                        id,
                        click_id,
                        ad_id,
                        status,
                        decision_reason,
                        clicked_at,
                        created_at,
                        updated_at
                    )
                    select ?, ?, ?, 'PENDING', 'OK', ?, ?, ?
                    where not exists (
                        select 1
                        from ad_clicks
                        where click_id = ?
                    )
                    """,
                    UUID.randomUUID().toString(),
                    clickId,
                    adId,
                    Timestamp.from(now),
                    Timestamp.from(now),
                    Timestamp.from(now),
                    clickId);
        } catch (DuplicateKeyException ex) {
            inserted = 0;
        }

        if (inserted == 0) {
            return new ClickBillingResult(clickId, adId, ClickBillingStatus.DUPLICATE, "DUPLICATE_CLICK_ID", 0, ad.balanceAmount());
        }

        insertClickBillingRequestedOutboxEvent(clickId, adId, ad.costPerClick(), now);

        int debited = jdbcTemplate.update("""
                update ads
                set
                    balance_amount = balance_amount - cost_per_click,
                    spent_amount = spent_amount + cost_per_click,
                    status = case
                        when balance_amount - cost_per_click < cost_per_click
                        then 'PAUSED_BUDGET_EXHAUSTED'
                        else status
                    end,
                    updated_at = ?
                where
                    id = ?
                    and status = 'ACTIVE'
                    and balance_amount >= cost_per_click
                """,
                Timestamp.from(now),
                adId);

        if (debited == 0) {
            markClick(clickId, "REJECTED_BUDGET_EXHAUSTED", "BUDGET_EXHAUSTED", now);
            return new ClickBillingResult(clickId, adId, ClickBillingStatus.BUDGET_EXHAUSTED, "BUDGET_EXHAUSTED", 0, currentBalance(adId));
        }

        long balanceAfter = currentBalance(adId);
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
                ) values (?, ?, ?, 'CLICK_DEBIT', ?, ?, ?, ?)
                """,
                UUID.randomUUID().toString(),
                adId,
                clickId,
                ad.costPerClick(),
                balanceAfter,
                "click billing",
                Timestamp.from(now));

        insertClickBilledOutboxEvent(clickId, adId, ad.costPerClick(), balanceAfter, now);
        markClick(clickId, "BILLED", "OK", now);
        return new ClickBillingResult(clickId, adId, ClickBillingStatus.BILLED, "OK", ad.costPerClick(), balanceAfter);
    }

    private AdForBilling findAd(String adId) {
        return jdbcTemplate.query("""
                select id, cost_per_click, balance_amount, status
                from ads
                where id = ?
                """, rs -> {
                    if (!rs.next()) {
                        return null;
                    }
                    return new AdForBilling(
                            rs.getString("id"),
                            rs.getLong("cost_per_click"),
                            rs.getLong("balance_amount"),
                            rs.getString("status"));
                }, adId);
    }

    private long currentBalance(String adId) {
        Long balance = jdbcTemplate.query("""
                select balance_amount
                from ads
                where id = ?
                """, rs -> rs.next() ? rs.getLong("balance_amount") : null, adId);
        return balance == null ? 0 : balance;
    }

    private void markClick(String clickId, String status, String reason, Instant now) {
        jdbcTemplate.update("""
                update ad_clicks
                set
                    status = ?,
                    decision_reason = ?,
                    updated_at = ?
                where click_id = ?
                """,
                status,
                reason,
                Timestamp.from(now),
                clickId);
    }

    private void insertClickBilledOutboxEvent(
            String clickId,
            String adId,
            long amount,
            long balanceAfter,
            Instant billedAt
    ) {
        try {
            String payloadJson = objectMapper.writeValueAsString(Map.of(
                    "clickId", clickId,
                    "adId", adId,
                    "amount", amount,
                    "balanceAfter", balanceAfter,
                    "billedAt", billedAt.toString()));
            outboxEventRepository.insertPending(
                    "AD",
                    adId,
                    "CLICK_BILLED",
                    payloadJson,
                    billedAt);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize CLICK_BILLED outbox payload", ex);
        }
    }

    private void insertClickBillingRequestedOutboxEvent(
            String clickId,
            String adId,
            long costPerClick,
            Instant requestedAt
    ) {
        try {
            String payloadJson = objectMapper.writeValueAsString(Map.of(
                    "clickId", clickId,
                    "adId", adId,
                    "costPerClick", costPerClick,
                    "requestedAt", requestedAt.toString()));
            outboxEventRepository.insertPending(
                    "AD",
                    adId,
                    "CLICK_BILLING_REQUESTED",
                    payloadJson,
                    requestedAt);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize CLICK_BILLING_REQUESTED outbox payload", ex);
        }
    }

    private record AdForBilling(String id, long costPerClick, long balanceAmount, String status) {
    }
}
