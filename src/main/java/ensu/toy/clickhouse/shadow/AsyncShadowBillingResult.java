package ensu.toy.clickhouse.shadow;

import java.time.Instant;

public record AsyncShadowBillingResult(
        String messageId,
        String clickId,
        String adId,
        AsyncShadowBillingStatus shadowStatus,
        String actualStatus,
        boolean matchedActual,
        long amount,
        long shadowBalanceAfter,
        String reason,
        Instant processedAt
) {
}
