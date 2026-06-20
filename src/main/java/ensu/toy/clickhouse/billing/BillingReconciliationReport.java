package ensu.toy.clickhouse.billing;

import java.time.Instant;
import java.util.List;

public record BillingReconciliationReport(
        Instant checkedAt,
        List<BillingReconciliationIssue> issues
) {
    public BillingReconciliationReport {
        issues = List.copyOf(issues);
    }

    public boolean healthy() {
        return issues.isEmpty();
    }

    public long count(BillingReconciliationIssueType type) {
        return issues.stream()
                .filter(issue -> issue.type() == type)
                .count();
    }

    public List<BillingReconciliationIssue> issuesOfType(BillingReconciliationIssueType type) {
        return issues.stream()
                .filter(issue -> issue.type() == type)
                .toList();
    }
}
