"""Write a batch the way each source system delivers it.

CRM objects arrive as Salesforce style CSV exports and HR reports as Workday style JSON, each
dated folder with a manifest of control totals. The claims database arrives as a T-SQL script
for SQL Server, and as CSV snapshots of its tables for runs without a database.
"""

import csv
import json
import zlib
from collections.abc import Iterable
from datetime import date, datetime
from decimal import Decimal
from itertools import batched
from pathlib import Path

from warranty_lakehouse.generator.model import (
    CLAIMS_TABLES,
    CRM_COLUMNS,
    HR_COLUMNS,
    HR_KEYS,
    Batch,
    Row,
    Value,
)

SALESFORCE_TIME = "%Y-%m-%dT%H:%M:%S.000Z"
DATABASE_TIME = "%Y-%m-%d %H:%M:%S"
MANIFEST_NAME = "manifest.json"
_INSERT_ROWS = 500


def _text(value: Value, time_format: str) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.strftime(time_format)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    return str(value)


def key_checksum(keys: Iterable[str]) -> int:
    """Sum of the CRC32 of each key: the control total an extract ships with."""
    return sum(zlib.crc32(key.encode("utf-8")) for key in keys if key)


def _write_csv(path: Path, columns: tuple[str, ...], rows: list[Row], time_format: str) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows([_text(row[column], time_format) for column in columns] for row in rows)


def _write_json(path: Path, payload: object) -> None:
    path.write_text(json.dumps(payload, indent=1) + "\n", encoding="utf-8", newline="\n")


def _control_totals(rows: list[Row], key: str) -> dict[str, int]:
    return {"row_count": len(rows), "key_checksum": key_checksum(str(row[key]) for row in rows)}


def _write_crm(batch: Batch, landing: Path) -> None:
    folder = landing / "crm" / batch.extract_date.isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    files = {}
    for name, columns in CRM_COLUMNS.items():
        _write_csv(folder / f"{name}.csv", columns, batch.crm[name], SALESFORCE_TIME)
        files[f"{name}.csv"] = _control_totals(batch.crm[name], "Id")
    _write_manifest(folder, "crm", batch, files)


def _write_hr(batch: Batch, landing: Path) -> None:
    folder = landing / "hr" / batch.extract_date.isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    files = {}
    for name, columns in HR_COLUMNS.items():
        entries = [
            {column: _text(row[column], SALESFORCE_TIME) for column in columns}
            for row in batch.hr[name]
        ]
        _write_json(folder / f"{name}.json", {"Report_Entry": entries})
        files[f"{name}.json"] = _control_totals(batch.hr[name], HR_KEYS[name])
    _write_manifest(folder, "hr", batch, files)


def _write_manifest(folder: Path, system: str, batch: Batch, files: dict[str, object]) -> None:
    manifest = {"system": system, "extract_date": batch.extract_date.isoformat(), "files": files}
    _write_json(folder / MANIFEST_NAME, manifest)


def _write_claims_snapshot(batch: Batch, landing: Path) -> None:
    folder = landing / "claimsdb"
    folder.mkdir(parents=True, exist_ok=True)
    for name, (_, columns) in CLAIMS_TABLES.items():
        _write_csv(folder / f"{name}.csv", columns, batch.claims_snapshot[name], DATABASE_TIME)


def _literal(value: Value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, datetime):
        return f"'{value.isoformat(timespec='seconds')}'"
    if isinstance(value, date):
        return f"'{value.isoformat()}'"
    return "N'" + value.replace("'", "''") + "'"


def render_tsql(batch: Batch) -> str:
    """The batch's inserts and updates as one transaction for the claims database."""
    lines = ["SET NOCOUNT ON;", "SET XACT_ABORT ON;", "BEGIN TRANSACTION;"]
    for table, (_, columns) in CLAIMS_TABLES.items():
        inserts = [change.row for change in batch.claims_changes[table] if change.op == "insert"]
        for chunk in batched(inserts, _INSERT_ROWS):
            values = ",\n".join(
                "  (" + ", ".join(_literal(row[column]) for column in columns) + ")"
                for row in chunk
            )
            lines.append(f"INSERT INTO warranty.{table} ({', '.join(columns)}) VALUES\n{values};")
    for table, (key, columns) in CLAIMS_TABLES.items():
        for change in batch.claims_changes[table]:
            if change.op == "update":
                row = change.row
                assignments = ", ".join(f"{c} = {_literal(row[c])}" for c in columns if c != key)
                lines.append(
                    f"UPDATE warranty.{table} SET {assignments} WHERE {key} = {_literal(row[key])};"
                )
    lines.append("COMMIT TRANSACTION;")
    return "\n".join(lines) + "\n"


def write_batch(batch: Batch, out_dir: Path) -> None:
    """Write one batch under out_dir: `landing/` for extracts and `sqlserver/` for T-SQL."""
    landing = out_dir / "landing"
    _write_crm(batch, landing)
    _write_hr(batch, landing)
    _write_claims_snapshot(batch, landing)
    script = out_dir / "sqlserver" / f"batch_{batch.number}.sql"
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text(render_tsql(batch), encoding="utf-8", newline="\n")
