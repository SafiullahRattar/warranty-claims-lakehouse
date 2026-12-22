"""Outcomes of rules and reconciliation checks, and the summary of one run."""

from dataclasses import dataclass
from decimal import Decimal

from warranty_lakehouse.quality.rules import Severity


@dataclass(frozen=True)
class RuleResult:
    checkpoint: str
    rule: str
    kind: str
    table: str
    severity: Severity
    failed_rows: int
    sample: str = ""

    @property
    def passed(self) -> bool:
        return self.failed_rows == 0

    @property
    def blocks_run(self) -> bool:
        return not self.passed and self.severity is Severity.CRITICAL


@dataclass(frozen=True)
class Reconciliation:
    """One control total compared between where data came from and where it landed."""

    checkpoint: str
    check: str
    subject: str
    metric: str
    expected: Decimal
    actual: Decimal
    detail: str = ""

    @property
    def passed(self) -> bool:
        return self.expected == self.actual


@dataclass(frozen=True)
class LoadRecord:
    """Row counts of one table load, as written to the run log."""

    layer: str
    table: str
    rows_read: int
    rows_rejected: int
    rows_deduplicated: int
    rows_inserted: int
    rows_updated: int
    detail: str = ""


@dataclass(frozen=True)
class QuarantineCount:
    table: str
    reasons: str
    rows: int


@dataclass(frozen=True)
class RunSummary:
    run_id: str
    mode: str
    loads: tuple[LoadRecord, ...]
    quarantine: tuple[QuarantineCount, ...]
    rules: tuple[RuleResult, ...]
    reconciliations: tuple[Reconciliation, ...]

    @property
    def blocking_rules(self) -> tuple[RuleResult, ...]:
        return tuple(rule for rule in self.rules if rule.blocks_run)

    @property
    def failed_reconciliations(self) -> tuple[Reconciliation, ...]:
        return tuple(check for check in self.reconciliations if not check.passed)

    @property
    def passed(self) -> bool:
        return not self.blocking_rules and not self.failed_reconciliations


class QualityGateError(RuntimeError):
    """A critical rule or a reconciliation check failed: the run must stop."""

    def __init__(self, checkpoint: str, failures: list[str]) -> None:
        self.checkpoint = checkpoint
        self.failures = failures
        super().__init__(
            f"Quality gate failed at the {checkpoint} checkpoint: " + "; ".join(failures)
        )
