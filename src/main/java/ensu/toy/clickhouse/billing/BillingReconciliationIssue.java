package ensu.toy.clickhouse.billing;

public record BillingReconciliationIssue(
        BillingReconciliationIssueType type,
        String adId,
        String referenceId,
        long expectedAmount,
        long actualAmount,
        String message
) {
}
