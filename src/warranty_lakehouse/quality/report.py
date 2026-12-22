"""Render a run summary as Markdown for people and as plain text for the console."""

from decimal import Decimal
from pathlib import Path

from warranty_lakehouse.quality.results import Reconciliation, RunSummary

_SAMPLE_WIDTH = 160


def _table(header: tuple[str, ...], rows: list[tuple[object, ...]]) -> list[str]:
    if not rows:
        return ["None.", ""]
    lines = ["| " + " | ".join(header) + " |", "|" + " --- |" * len(header)]
    lines += ["| " + " | ".join(_cell(value) for value in row) + " |" for row in rows]
    return [*lines, ""]


def _cell(value: object) -> str:
    return _number(value).replace("|", "\\|").replace("\n", " ")


def _number(value: object) -> str:
    if isinstance(value, Decimal):
        return f"{value:,.2f}" if value != value.to_integral_value() else f"{value:,.0f}"
    if isinstance(value, int) and not isinstance(value, bool):
        return f"{value:,}"
    return str(value)


def _outcome(passed: bool) -> str:
    return "pass" if passed else "FAIL"


def _shorten(text: str) -> str:
    return text if len(text) <= _SAMPLE_WIDTH else text[: _SAMPLE_WIDTH - 3] + "..."


def render_markdown(summary: RunSummary) -> str:
    """The full report of one nightly run."""
    result = "PASSED" if summary.passed else "FAILED: the quality gate stopped this run"
    warnings = [r for r in summary.rules if not r.passed and not r.blocks_run]
    lines = [
        f"# Nightly load {summary.run_id}",
        "",
        f"- Result: **{result}**",
        f"- Mode: {summary.mode}",
        f"- Rules evaluated: {len(summary.rules)} "
        f"({len(summary.blocking_rules)} critical failures, {len(warnings)} warnings)",
        f"- Reconciliation checks: {len(summary.reconciliations)} "
        f"({len(summary.failed_reconciliations)} out of balance)",
        f"- Rows quarantined in this run: {sum(q.rows for q in summary.quarantine):,}",
        "",
    ]
    for layer, header in (
        ("bronze", ("Table", "Rows extracted", "Rows landed", "Source window")),
        (
            "silver",
            ("Table", "Rows read", "Quarantined", "Duplicates collapsed", "Inserted", "Updated"),
        ),
        ("gold", ("Table", "Rows built", "Inserted", "Updated")),
    ):
        lines += [f"## {layer.title()} load", ""]
        loads = [load for load in summary.loads if load.layer == layer]
        if layer == "bronze":
            rows = [(x.table, x.rows_read, x.rows_inserted, x.detail) for x in loads]
        elif layer == "silver":
            rows = [
                (
                    x.table,
                    x.rows_read,
                    x.rows_rejected,
                    x.rows_deduplicated,
                    x.rows_inserted,
                    x.rows_updated,
                )
                for x in loads
            ]
        else:
            rows = [(x.table, x.rows_read, x.rows_inserted, x.rows_updated) for x in loads]
        lines += _table(header, rows)

    lines += ["## Quarantined rows", ""]
    lines += _table(
        ("Table", "Reasons", "Rows"), [(q.table, q.reasons, q.rows) for q in summary.quarantine]
    )
    lines += ["## Quality rules", ""]
    failed = [r for r in summary.rules if not r.passed]
    lines += [f"{len(summary.rules) - len(failed)} rules passed. Rules that failed:", ""]
    lines += _table(
        ("Checkpoint", "Rule", "Severity", "Failing rows", "Sample"),
        [
            (r.checkpoint, r.rule, r.severity.value, r.failed_rows, _shorten(r.sample))
            for r in failed
        ],
    )
    lines += ["## Reconciliation", ""]
    lines += _table(
        ("Check", "Subject", "Metric", "Expected", "Actual", "Result", "Detail"),
        [
            (c.check, c.subject, c.metric, c.expected, c.actual, _outcome(c.passed), c.detail)
            for c in summary.reconciliations
        ],
    )
    return "\n".join(lines)


def render_reconciliation_text(checks: tuple[Reconciliation, ...]) -> str:
    """Fixed-width reconciliation summary for the console."""
    header = ("check", "subject", "metric", "expected", "actual", "result")
    rows = [
        (c.check, c.subject, c.metric, _number(c.expected), _number(c.actual), _outcome(c.passed))
        for c in checks
    ]
    widths = [max(len(row[i]) for row in (header, *rows)) for i in range(len(header))]
    numeric = (3, 4)
    lines = []
    for row in (header, *rows):
        cells = [
            cell.rjust(width) if i in numeric else cell.ljust(width)
            for i, (cell, width) in enumerate(zip(row, widths, strict=True))
        ]
        lines.append("  ".join(cells).rstrip())
    lines.insert(1, "  ".join("-" * width for width in widths))
    return "\n".join(lines)


def write_report(summary: RunSummary, report_dir: Path) -> Path:
    """Write the Markdown report of a run and return its path."""
    report_dir.mkdir(parents=True, exist_ok=True)
    report = report_dir / f"nightly_{summary.run_id}.md"
    report.write_text(render_markdown(summary), encoding="utf-8", newline="\n")
    return report
