package ensu.toy.clickhouse.billing;

public record BillingReconciliationMismatch(
        String adId,
        long storedBalance,
        long ledgerBalance
) {
}
