package ensu.toy.clickhouse.billing;

public enum BillingReconciliationIssueType {
    BALANCE_MISMATCH,
    SPENT_AMOUNT_MISMATCH,
    DUPLICATE_CLICK_DEBIT,
    BILLED_CLICK_WITHOUT_DEBIT,
    DEBIT_WITHOUT_BILLED_CLICK,
    NEGATIVE_AD_AMOUNT,
    UNKNOWN_LEDGER_TYPE
}
