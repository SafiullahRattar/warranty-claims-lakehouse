from datetime import date, datetime
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

from warranty_lakehouse.silver.conform import REJECT_REASONS, conform, latest_versions
from warranty_lakehouse.silver.specs import SILVER_BY_NAME

CLAIM = SILVER_BY_NAME["silver.claim"]
_BRONZE_COLUMNS = [*(column.source for column in CLAIM.columns), "_run_id"]
_VALID = {
    "claim_id": "1",
    "claim_number": "WC-2026-000001",
    "home_id": "5",
    "case_id": "500Wr0000000001IAA",
    "coverage_type": "workmanship",
    "status": " closed ",
    "reported_date": "2026-01-10",
    "closed_date": "2026-02-01",
    "assigned_worker_id": "20010",
    "claim_cap_amount": "30000.00",
    "modified_at": "2026-02-01 10:00:00",
    "_run_id": "run-1",
}


def _conformed(spark, *overrides: dict[str, str | None]) -> list:
    rows = [
        tuple({**_VALID, **override}[name] for name in _BRONZE_COLUMNS) for override in overrides
    ]
    schema = ", ".join(f"{name} string" for name in _BRONZE_COLUMNS)
    return conform(spark.createDataFrame(rows, schema), CLAIM).orderBy("claim_number").collect()


def test_valid_row_is_typed_and_standardised(spark):
    (row,) = _conformed(spark, {})
    assert row[REJECT_REASONS] == ""
    assert row["claim_id"] == 1
    assert row["status"] == "CLOSED"
    assert row["coverage_type"] == "WORKMANSHIP"
    assert row["reported_date"] == date(2026, 1, 10)
    assert row["claim_cap_amount"] == Decimal("30000.00")
    assert row["modified_at"] == datetime(2026, 2, 1, 10)


def test_value_that_does_not_parse_is_a_reject_reason_not_a_silent_null(spark):
    (row,) = _conformed(spark, {"reported_date": "2026-02-30"})
    assert row["reported_date"] is None
    assert row[REJECT_REASONS] == "unparseable_reported_date"


def test_blank_required_value_is_missing(spark):
    (row,) = _conformed(spark, {"claim_number": "   "})
    assert row[REJECT_REASONS] == "missing_claim_number"


def test_failed_row_checks_are_all_listed(spark):
    (row,) = _conformed(spark, {"status": "MYSTERY", "closed_date": "2026-01-01"})
    assert row[REJECT_REASONS] == "status_not_accepted,closed_before_reported"


def test_check_on_a_missing_optional_value_passes(spark):
    (row,) = _conformed(spark, {"status": "OPEN", "closed_date": None})
    assert row["closed_date"] is None
    assert row[REJECT_REASONS] == ""


def test_latest_versions_keeps_the_newest_row_per_key(spark):
    conformed = conform(
        spark.createDataFrame(
            [
                tuple({**_VALID, **override}[name] for name in _BRONZE_COLUMNS)
                for override in (
                    {"status": "OPEN", "closed_date": None, "modified_at": "2026-01-10 09:00:00"},
                    {"status": "CLOSED", "modified_at": "2026-02-01 10:00:00"},
                    {"status": "CLOSED", "modified_at": "2026-02-01 10:00:00"},
                    {"claim_id": "2", "claim_number": "WC-2026-000002"},
                )
            ],
            ", ".join(f"{name} string" for name in _BRONZE_COLUMNS),
        ),
        CLAIM,
    )
    latest = {row["claim_id"]: row["status"] for row in latest_versions(conformed, CLAIM).collect()}
    assert latest == {1: "CLOSED", 2: "CLOSED"}
