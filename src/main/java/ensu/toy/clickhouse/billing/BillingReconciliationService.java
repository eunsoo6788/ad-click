package ensu.toy.clickhouse.billing;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

@Service
public class BillingReconciliationService {

    private final JdbcTemplate jdbcTemplate;

    public BillingReconciliationService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public BillingReconciliationReport validate() {
        List<BillingReconciliationIssue> issues = new ArrayList<>();
        issues.addAll(findBalanceMismatchIssues());
        issues.addAll(findSpentAmountMismatchIssues());
        issues.addAll(findDuplicateClickDebitIssues());
        issues.addAll(findBilledClickWithoutDebitIssues());
        issues.addAll(findDebitWithoutBilledClickIssues());
        issues.addAll(findNegativeAdAmountIssues());
        issues.addAll(findUnknownLedgerTypeIssues());
        return new BillingReconciliationReport(Instant.now(), issues);
    }

    public List<BillingReconciliationMismatch> findBalanceMismatches() {
        return jdbcTemplate.query("""
                select
                    a.id as ad_id,
                    a.balance_amount as stored_balance,
                    coalesce(sum(
                        case
                            when l.type = 'CHARGE' then l.amount
                            when l.type = 'CLICK_DEBIT' then -l.amount
                            when l.type = 'REFUND' then l.amount
                            when l.type = 'ADJUSTMENT' then l.amount
                            else 0
                        end
                    ), 0) as ledger_balance
                from ads a
                left join billing_ledger l on l.ad_id = a.id
                group by a.id, a.balance_amount
                having a.balance_amount <> coalesce(sum(
                    case
                        when l.type = 'CHARGE' then l.amount
                        when l.type = 'CLICK_DEBIT' then -l.amount
                        when l.type = 'REFUND' then l.amount
                        when l.type = 'ADJUSTMENT' then l.amount
                        else 0
                    end
                ), 0)
                """,
                (rs, rowNum) -> new BillingReconciliationMismatch(
                        rs.getString("ad_id"),
                        rs.getLong("stored_balance"),
                        rs.getLong("ledger_balance")));
    }

    private List<BillingReconciliationIssue> findBalanceMismatchIssues() {
        return findBalanceMismatches().stream()
                .map(mismatch -> new BillingReconciliationIssue(
                        BillingReconciliationIssueType.BALANCE_MISMATCH,
                        mismatch.adId(),
                        null,
                        mismatch.ledgerBalance(),
                        mismatch.storedBalance(),
                        "ads.balance_amount differs from ledger-derived balance"))
                .toList();
    }

    private List<BillingReconciliationIssue> findSpentAmountMismatchIssues() {
        return jdbcTemplate.query("""
                select
                    a.id as ad_id,
                    a.spent_amount as stored_spent,
                    coalesce(sum(
                        case
                            when l.type = 'CLICK_DEBIT' then l.amount
                            when l.type = 'REFUND' then -l.amount
                            else 0
                        end
                    ), 0) as ledger_spent
                from ads a
                left join billing_ledger l on l.ad_id = a.id
                group by a.id, a.spent_amount
                having a.spent_amount <> coalesce(sum(
                    case
                        when l.type = 'CLICK_DEBIT' then l.amount
                        when l.type = 'REFUND' then -l.amount
                        else 0
                    end
                ), 0)
                """,
                (rs, rowNum) -> new BillingReconciliationIssue(
                        BillingReconciliationIssueType.SPENT_AMOUNT_MISMATCH,
                        rs.getString("ad_id"),
                        null,
                        rs.getLong("ledger_spent"),
                        rs.getLong("stored_spent"),
                        "ads.spent_amount differs from debit/refund ledger total"));
    }

    private List<BillingReconciliationIssue> findDuplicateClickDebitIssues() {
        return jdbcTemplate.query("""
                select
                    ad_id,
                    click_id,
                    count(*) as debit_count
                from billing_ledger
                where type = 'CLICK_DEBIT'
                group by ad_id, click_id
                having count(*) > 1
                """,
                (rs, rowNum) -> new BillingReconciliationIssue(
                        BillingReconciliationIssueType.DUPLICATE_CLICK_DEBIT,
                        rs.getString("ad_id"),
                        rs.getString("click_id"),
                        1,
                        rs.getLong("debit_count"),
                        "more than one CLICK_DEBIT ledger exists for the same click_id"));
    }

    private List<BillingReconciliationIssue> findBilledClickWithoutDebitIssues() {
        return jdbcTemplate.query("""
                select
                    c.ad_id,
                    c.click_id
                from ad_clicks c
                left join billing_ledger l
                    on l.click_id = c.click_id
                    and l.type = 'CLICK_DEBIT'
                where
                    c.status = 'BILLED'
                    and l.id is null
                """,
                (rs, rowNum) -> new BillingReconciliationIssue(
                        BillingReconciliationIssueType.BILLED_CLICK_WITHOUT_DEBIT,
                        rs.getString("ad_id"),
                        rs.getString("click_id"),
                        1,
                        0,
                        "click is marked BILLED but no CLICK_DEBIT ledger exists"));
    }

    private List<BillingReconciliationIssue> findDebitWithoutBilledClickIssues() {
        return jdbcTemplate.query("""
                select
                    l.ad_id,
                    l.click_id,
                    count(c.id) as billed_click_count
                from billing_ledger l
                left join ad_clicks c
                    on c.click_id = l.click_id
                    and c.status = 'BILLED'
                where l.type = 'CLICK_DEBIT'
                group by l.ad_id, l.click_id
                having count(c.id) = 0
                """,
                (rs, rowNum) -> new BillingReconciliationIssue(
                        BillingReconciliationIssueType.DEBIT_WITHOUT_BILLED_CLICK,
                        rs.getString("ad_id"),
                        rs.getString("click_id"),
                        1,
                        rs.getLong("billed_click_count"),
                        "CLICK_DEBIT ledger exists but no BILLED click exists"));
    }

    private List<BillingReconciliationIssue> findNegativeAdAmountIssues() {
        return jdbcTemplate.query("""
                select id, charged_amount, spent_amount, balance_amount
                from ads
                where
                    charged_amount < 0
                    or spent_amount < 0
                    or balance_amount < 0
                """,
                (rs, rowNum) -> new BillingReconciliationIssue(
                        BillingReconciliationIssueType.NEGATIVE_AD_AMOUNT,
                        rs.getString("id"),
                        null,
                        0,
                        Math.min(rs.getLong("charged_amount"), Math.min(rs.getLong("spent_amount"), rs.getLong("balance_amount"))),
                        "ad monetary columns must never be negative"));
    }

    private List<BillingReconciliationIssue> findUnknownLedgerTypeIssues() {
        return jdbcTemplate.query("""
                select id, ad_id, type
                from billing_ledger
                where type not in ('CHARGE', 'CLICK_DEBIT', 'REFUND', 'ADJUSTMENT')
                """,
                (rs, rowNum) -> new BillingReconciliationIssue(
                        BillingReconciliationIssueType.UNKNOWN_LEDGER_TYPE,
                        rs.getString("ad_id"),
                        rs.getString("id"),
                        0,
                        1,
                        "unknown billing ledger type: " + rs.getString("type")));
    }
}
