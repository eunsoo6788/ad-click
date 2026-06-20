package ensu.toy.clickhouse.analytics;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class AdBillingSummaryRepository {

    private final JdbcTemplate jdbcTemplate;

    public AdBillingSummaryRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void addClickBilling(String adId, String clickId, long amount, Instant billedAt, Instant updatedAt) {
        int updated = jdbcTemplate.update("""
                update ad_billing_summary
                set
                    billed_click_count = billed_click_count + 1,
                    billed_amount = billed_amount + ?,
                    last_click_id = ?,
                    last_billed_at = ?,
                    updated_at = ?
                where ad_id = ?
                """,
                amount,
                clickId,
                Timestamp.from(billedAt),
                Timestamp.from(updatedAt),
                adId);

        if (updated == 0) {
            jdbcTemplate.update("""
                    insert into ad_billing_summary (
                        ad_id,
                        billed_click_count,
                        billed_amount,
                        last_click_id,
                        last_billed_at,
                        updated_at
                    ) values (?, 1, ?, ?, ?, ?)
                    """,
                    adId,
                    amount,
                    clickId,
                    Timestamp.from(billedAt),
                    Timestamp.from(updatedAt));
        }
    }

    public Optional<AdBillingSummary> findByAdId(String adId) {
        return jdbcTemplate.query("""
                select
                    ad_id,
                    billed_click_count,
                    billed_amount,
                    last_click_id,
                    last_billed_at,
                    updated_at
                from ad_billing_summary
                where ad_id = ?
                """,
                (rs, rowNum) -> new AdBillingSummary(
                        rs.getString("ad_id"),
                        rs.getLong("billed_click_count"),
                        rs.getLong("billed_amount"),
                        rs.getString("last_click_id"),
                        rs.getTimestamp("last_billed_at") == null ? null : rs.getTimestamp("last_billed_at").toInstant(),
                        rs.getTimestamp("updated_at").toInstant()),
                adId).stream().findFirst();
    }
}
