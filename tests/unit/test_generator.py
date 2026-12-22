import csv
import json
import zlib
from datetime import timedelta
from decimal import Decimal

import pytest

from warranty_lakehouse.generator import simulate, write_batch
from warranty_lakehouse.generator.ids import case_safe_suffix, salesforce_id
from warranty_lakehouse.generator.model import CLAIMS_TABLES, Batch, Change
from warranty_lakehouse.generator.writers import render_tsql


@pytest.fixture(scope="module")
def batches() -> list[Batch]:
    return simulate()


def _kinds(batch: Batch) -> dict[str, list[str]]:
    kinds: dict[str, list[str]] = {}
    for defect in batch.defects:
        kinds.setdefault(defect.kind, []).append(defect.key)
    return kinds


def test_case_safe_suffix_matches_the_published_algorithm():
    assert case_safe_suffix("001A0000006Vm9r") == "IAC"


def test_salesforce_ids_are_18_characters_with_the_object_prefix():
    record_id = salesforce_id("500", 12345)
    assert len(record_id) == 18
    assert record_id.startswith("500")
    assert record_id[15:] == case_safe_suffix(record_id[:15])


def test_same_seed_gives_identical_batches(batches):
    assert simulate() == batches


def test_another_seed_gives_other_data(batches):
    assert simulate(seed=7)[0].crm["Account"] != batches[0].crm["Account"]


def test_first_batch_is_a_full_load_and_later_batches_are_changes(batches):
    first, second, third = batches
    assert all(change.op == "insert" for table in first.claims_changes.values() for change in table)
    assert any(change.op == "update" for change in second.claims_changes["claim"])
    assert len(second.crm["Case"]) < len(first.crm["Case"])
    assert first.extract_date < second.extract_date < third.extract_date


def test_snapshot_is_the_previous_snapshot_with_the_changes_applied(batches):
    first, second, _ = batches
    for table, (key, _) in CLAIMS_TABLES.items():
        expected = {row[key]: row for row in first.claims_snapshot[table]}
        expected.update({change.row[key]: change.row for change in second.claims_changes[table]})
        assert {row[key]: row for row in second.claims_snapshot[table]} == expected


def test_claims_reference_existing_homes(batches):
    home_ids = {home["home_id"] for home in batches[-1].claims_snapshot["home"]}
    assert all(claim["home_id"] in home_ids for claim in batches[-1].claims_snapshot["claim"])


def test_every_kind_of_defect_is_planted(batches):
    first, second, third = (_kinds(batch) for batch in batches)
    assert set(first) == {
        "duplicate",
        "stale_version",
        "unparseable_date",
        "invalid_value",
        "orphan_key",
        "closed_before_reported",
        "negative_amount",
        "payment_on_denied_claim",
    }
    assert set(second) == {
        "duplicate",
        "stale_version",
        "unparseable_date",
        "orphan_key",
        "late_commit",
    }
    assert set(third) == {"cap_breach"}


def test_clean_payments_stay_within_the_claim_cap_until_the_breach(batches):
    def over_cap(batch: Batch) -> set[int]:
        caps = {c["claim_id"]: c["claim_cap_amount"] for c in batch.claims_snapshot["claim"]}
        paid: dict[int, Decimal] = {}
        for payment in batch.claims_snapshot["payment"]:
            if payment["amount"] > 0 and payment["claim_id"] in caps:
                paid[payment["claim_id"]] = paid.get(payment["claim_id"], 0) + payment["amount"]
        return {claim_id for claim_id, total in paid.items() if total > caps[claim_id]}

    assert over_cap(batches[0]) == set()
    assert over_cap(batches[1]) == set()
    assert len(over_cap(batches[2])) == 1


def test_late_commit_is_stamped_before_the_first_watermark(batches):
    first, second, _ = batches
    watermark = max(claim["modified_at"] for claim in first.claims_snapshot["claim"])
    (late_id,) = _kinds(second)["late_commit"]
    late = next(c.row for c in second.claims_changes["claim"] if str(c.row["claim_id"]) == late_id)
    assert late["modified_at"] == watermark - timedelta(minutes=10)
    assert late["status"] == "IN_ASSESSMENT"


def test_stale_case_version_is_older_than_the_version_already_exported(batches):
    first, second, _ = batches
    (stale_id,) = _kinds(second)["stale_version"]
    exported = max(row["SystemModstamp"] for row in first.crm["Case"] if row["Id"] == stale_id)
    stale = next(row for row in second.crm["Case"] if row["Id"] == stale_id)
    assert stale["SystemModstamp"] < exported
    assert stale["Status"] == "New"


def test_written_files_match_their_manifest(batches, tmp_path):
    write_batch(batches[0], tmp_path)
    folder = tmp_path / "landing" / "crm" / batches[0].extract_date.isoformat()
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    with (folder / "Case.csv").open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert manifest["files"]["Case.csv"] == {
        "row_count": len(rows),
        "key_checksum": sum(zlib.crc32(row["Id"].encode()) for row in rows),
    }
    assert rows[0]["SystemModstamp"].endswith(".000Z")


def test_workday_report_wraps_rows_in_report_entry(batches, tmp_path):
    write_batch(batches[0], tmp_path)
    folder = tmp_path / "landing" / "hr" / batches[0].extract_date.isoformat()
    report = json.loads((folder / "workers.json").read_text(encoding="utf-8"))
    assert len(report["Report_Entry"]) == len(batches[0].hr["workers"])
    assert all(isinstance(value, str) for value in report["Report_Entry"][0].values())


def test_tsql_escapes_quotes_and_renders_nulls_bits_and_updates(batches):
    item = {
        "claim_item_id": 1,
        "claim_id": 2,
        "defect_code": "PLB-01",
        "defect_category": "Plumbing",
        "description": "Owner's report",
        "severity": "MINOR",
        "assessed_amount": Decimal("150.5"),
        "is_warranted": True,
        "modified_at": batches[0].claims_snapshot["claim"][0]["modified_at"],
    }
    inspection = {
        "inspection_id": 9,
        "claim_id": 2,
        "inspector_worker_id": "20030",
        "scheduled_date": batches[0].extract_date,
        "completed_date": None,
        "outcome": None,
        "modified_at": item["modified_at"],
    }
    changes = {table: [] for table in CLAIMS_TABLES}
    changes["claim_item"] = [Change("insert", item)]
    changes["inspection"] = [Change("update", inspection)]
    batch = Batch(1, batches[0].extract_date, {}, {}, changes, {}, ())

    script = render_tsql(batch)

    assert "N'Owner''s report', N'MINOR', 150.50, 1, '" in script
    assert "UPDATE warranty.inspection SET claim_id = 2" in script
    assert "completed_date = NULL, outcome = NULL" in script
    assert script.strip().endswith("COMMIT TRANSACTION;")
