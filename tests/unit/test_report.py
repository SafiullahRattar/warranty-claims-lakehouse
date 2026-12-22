from decimal import Decimal

from warranty_lakehouse.quality.report import render_markdown, render_reconciliation_text
from warranty_lakehouse.quality.results import (
    LoadRecord,
    QuarantineCount,
    Reconciliation,
    RuleResult,
    RunSummary,
)
from warranty_lakehouse.quality.rules import Severity


def _summary(*rules: RuleResult, checks: tuple[Reconciliation, ...] = ()) -> RunSummary:
    return RunSummary(
        run_id="20261103T020000Z",
        mode="incremental load",
        loads=(
            LoadRecord("bronze", "bronze.claims_claim", 64, 0, 0, 64, 0, "after x, up to y"),
            LoadRecord("silver", "silver.claim", 64, 2, 1, 19, 41),
        ),
        quarantine=(QuarantineCount("silver.claim", "closed_before_reported", 2),),
        rules=rules,
        reconciliations=checks,
    )


_WARNING = RuleResult(
    "silver", "denied claims have no payments", "business_rule", "silver.payment",
    Severity.WARNING, 2, '{"payment_id":7}',
)  # fmt: skip
_CRITICAL = RuleResult(
    "silver", "payments on a claim do not exceed the claim cap", "business_rule",
    "silver.payment", Severity.CRITICAL, 1, '{"claim_id":12}',
)  # fmt: skip
_BALANCED = Reconciliation(
    "silver", "source to silver", "silver.payment", "amount_total",
    Decimal("1234567.89"), Decimal("1234567.89"),
)  # fmt: skip
_OUT_OF_BALANCE = Reconciliation(
    "silver", "source to silver", "silver.claim", "row_count", Decimal(556), Decimal(555)
)


def test_warnings_do_not_fail_a_run():
    summary = _summary(_WARNING, checks=(_BALANCED,))
    assert summary.passed
    report = render_markdown(summary)
    assert "Result: **PASSED**" in report
    assert "| silver | denied claims have no payments | warning | 2 |" in report


def test_a_critical_rule_fails_the_run():
    summary = _summary(_WARNING, _CRITICAL)
    assert not summary.passed
    assert [rule.rule for rule in summary.blocking_rules] == [_CRITICAL.rule]
    assert "FAILED" in render_markdown(summary)


def test_a_reconciliation_difference_fails_the_run():
    summary = _summary(checks=(_BALANCED, _OUT_OF_BALANCE))
    assert not summary.passed
    assert summary.failed_reconciliations == (_OUT_OF_BALANCE,)


def test_report_lists_loads_quarantine_and_reconciliation():
    report = render_markdown(_summary(checks=(_BALANCED,)))
    assert "| silver.claim | 64 | 2 | 1 | 19 | 41 |" in report
    assert "| silver.claim | closed_before_reported | 2 |" in report
    assert "| 1,234,567.89 | 1,234,567.89 | pass |" in report
    assert "## Gold load\n\nNone." in report


def test_console_summary_aligns_columns():
    lines = render_reconciliation_text((_BALANCED, _OUT_OF_BALANCE)).splitlines()
    assert lines[0].split() == ["check", "subject", "metric", "expected", "actual", "result"]
    assert lines[2].endswith("1,234,567.89  1,234,567.89  pass")
    assert lines[3].endswith("FAIL")
    assert len({line.index("silver.") for line in lines[2:]}) == 1
