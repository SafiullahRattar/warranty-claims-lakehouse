"""The quality gate: evaluate rules and reconciliation at a checkpoint, stop the run on failure."""

from datetime import UTC, datetime

from pyspark.sql import functions as F

from warranty_lakehouse.bronze.claims_source import ClaimsSource
from warranty_lakehouse.bronze.sources import BRONZE_TABLES
from warranty_lakehouse.gold.model import GOLD_TABLES
from warranty_lakehouse.quality import reconciliation
from warranty_lakehouse.quality.catalog import RULES_BY_CHECKPOINT
from warranty_lakehouse.quality.results import QualityGateError, Reconciliation, RuleResult
from warranty_lakehouse.quality.rules import Rule
from warranty_lakehouse.run import RunContext
from warranty_lakehouse.silver.specs import SILVER_TABLES
from warranty_lakehouse.tables import QUALITY_RESULT, QUARANTINE, RECONCILIATION

SILVER_CHECKPOINT = "silver"
GOLD_CHECKPOINT = "gold"
_SAMPLE_ROWS = 3


def evaluate(ctx: RunContext, checkpoint: str, rules: tuple[Rule, ...]) -> list[RuleResult]:
    """Run each rule's query and count the rows that break it, keeping a small sample."""
    results = []
    for rule in rules:
        failing = ctx.spark.sql(rule.failing_rows_sql())
        failed_rows = failing.count()
        sample = ""
        if failed_rows:
            rows = failing.limit(_SAMPLE_ROWS).select(F.to_json(F.struct("*"))).collect()
            sample = "; ".join(row[0] for row in rows)
        results.append(
            RuleResult(
                checkpoint, rule.name, rule.kind, rule.table, rule.severity, failed_rows, sample
            )
        )
    return results


def _reconcile(
    ctx: RunContext, checkpoint: str, claims_source: ClaimsSource | None
) -> list[Reconciliation]:
    if checkpoint == GOLD_CHECKPOINT:
        return reconciliation.silver_to_gold(ctx)
    if claims_source is None:
        raise ValueError("The silver checkpoint reconciles against the claims source")
    return [
        *reconciliation.extract_to_bronze(ctx),
        *reconciliation.source_to_silver(ctx, claims_source),
    ]


def run_checkpoint(
    ctx: RunContext, checkpoint: str, claims_source: ClaimsSource | None = None
) -> None:
    """Check a layer, log every result, and raise QualityGateError if the run must stop.

    The silver checkpoint runs before Gold is built, so data that breaks a critical rule or
    does not reconcile with its source never reaches the tables Power BI reads.
    """
    ctx.lake.register_views(
        (*BRONZE_TABLES, *(table.name for table in SILVER_TABLES), *GOLD_TABLES, QUARANTINE)
    )
    rule_results = evaluate(ctx, checkpoint, RULES_BY_CHECKPOINT[checkpoint])
    checks = _reconcile(ctx, checkpoint, claims_source)

    now = datetime.now(UTC)
    for result in rule_results:
        ctx.record(
            QUALITY_RESULT,
            (
                ctx.run_id,
                checkpoint,
                result.rule,
                result.kind,
                result.table,
                result.severity.value,
                result.passed,
                result.failed_rows,
                result.sample,
                now,
            ),
        )
    for check in checks:
        ctx.record(
            RECONCILIATION,
            (
                ctx.run_id,
                checkpoint,
                check.check,
                check.subject,
                check.metric,
                check.expected,
                check.actual,
                check.passed,
                check.detail,
                now,
            ),
        )
    ctx.flush()

    failures = [
        f"{result.rule} ({result.failed_rows} rows)" for result in rule_results if result.blocks_run
    ]
    failures += [
        f"{check.check}: {check.subject} {check.metric} expected {check.expected}, "
        f"got {check.actual}"
        for check in checks
        if not check.passed
    ]
    if failures:
        raise QualityGateError(checkpoint, failures)
