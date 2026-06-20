package ensu.toy.clickhouse.analytics;

import java.time.Instant;

public record AdBillingSummary(
        String adId,
        long billedClickCount,
        long billedAmount,
        String lastClickId,
        Instant lastBilledAt,
        Instant updatedAt
) {
}
