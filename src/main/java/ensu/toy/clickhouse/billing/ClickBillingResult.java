package ensu.toy.clickhouse.billing;

public record ClickBillingResult(
        String clickId,
        String adId,
        ClickBillingStatus status,
        String reason,
        long chargedAmount,
        long balanceAfter
) {
    public boolean billed() {
        return status == ClickBillingStatus.BILLED;
    }
}
