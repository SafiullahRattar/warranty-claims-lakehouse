"""The nightly load over three business days, with the claims tables read from CSV snapshots.

The fixtures run one night each and build on the previous one, so the tests are in the order
the nights happen.
"""

from collections import Counter
from dataclasses import dataclass

import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

from warranty_lakehouse.bronze.claims_source import FileClaimsSource
from warranty_lakehouse.config import Settings
from warranty_lakehouse.generator import Batch, simulate, write_batch
from warranty_lakehouse.lakehouse import Lakehouse
from warranty_lakehouse.pipeline import run_nightly
from warranty_lakehouse.quality.results import RunSummary

CAP_RULE = "payments on a claim do not exceed the claim cap"


@dataclass
class Night:
    batch: Batch
    summary: RunSummary
    lake: Lakehouse
    builder_keys: dict[str, int]

    def keys_with(self, source: str, kind: str) -> list[str]:
        return [d.key for d in self.batch.defects if (d.source, d.kind) == (source, kind)]

    def load(self, table: str):
        return next(load for load in self.summary.loads if load.table == table)

    def failed_rows(self, rule_name: str) -> int:
        return next(rule.failed_rows for rule in self.summary.rules if rule.rule == rule_name)


@pytest.fixture(scope="module")
def run_night(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("three-nights")
    settings = Settings(str(root / "landing"), str(root / "Tables"))
    source = FileClaimsSource(spark, str(root / "landing" / "claimsdb"))
    lake = Lakehouse(spark, settings.tables_root)
    batches = simulate()

    def run(number: int) -> Night:
        batch = batches[number - 1]
        write_batch(batch, root)
        summary = run_nightly(spark, settings, source, run_id=f"2026110{number + 2}T020000Z")
        builders = lake.read("gold.dim_builder").select("account_id", "builder_key").collect()
        return Night(
            batch, summary, lake, {row["account_id"]: row["builder_key"] for row in builders}
        )

    return run


@pytest.fixture(scope="module")
def first_night(run_night) -> Night:
    return run_night(1)


@pytest.fixture(scope="module")
def second_night(run_night, first_night) -> Night:
    return run_night(2)


@pytest.fixture(scope="module")
def third_night(run_night, second_night) -> Night:
    return run_night(3)


def test_first_night_is_a_full_load_that_passes_and_reconciles(first_night):
    summary = first_night.summary
    assert summary.mode == "full load"
    assert summary.passed
    assert summary.failed_reconciliations == ()
    assert {check.check for check in summary.reconciliations} == {
        "extract to bronze",
        "source to silver",
        "silver to gold",
    }


def test_invalid_rows_are_quarantined_with_their_reason(first_night):
    quarantined = {(q.table, q.reasons): q.rows for q in first_night.summary.quarantine}
    assert quarantined == {
        ("silver.case", "unparseable_created_at"): 3,
        ("silver.case", "status_not_accepted"): 1,
        ("silver.employee", "unparseable_hire_date"): 1,
        ("silver.claim", "closed_before_reported"): 2,
        ("silver.payment", "non_positive_amount"): 2,
    }


def test_duplicates_and_stale_versions_collapse_to_one_row(first_night):
    planted = Counter(
        defect.source for defect in first_night.batch.defects
        if defect.kind in ("duplicate", "stale_version")
    )  # fmt: skip
    assert first_night.load("silver.builder").rows_deduplicated == planted["crm.Account"] == 3
    assert first_night.load("silver.homeowner").rows_deduplicated == planted["crm.Contact"] == 3
    assert first_night.load("silver.case").rows_deduplicated == planted["crm.Case"] == 4
    assert first_night.load("silver.employee").rows_deduplicated == planted["hr.workers"] == 1

    (stale_account,) = first_night.keys_with("crm.Account", "stale_version")
    builders = first_night.lake.read("silver.builder").where(f"account_id = '{stale_account}'")
    assert "(former name)" not in builders.first()["builder_name"]


def test_orphan_keys_are_reported_as_warnings(first_night):
    batch = first_night.batch
    backdated = set(first_night.keys_with("claims.claim", "closed_before_reported"))
    payments_of_quarantined_claims = [
        p for p in batch.claims_snapshot["payment"] if str(p["claim_id"]) in backdated
    ]
    expected = {
        "silver.claim.assigned_employee_id exists in silver.employee.employee_id": 3,
        "silver.claim.case_id exists in silver.case.case_id": 2,
        "silver.home.builder_account_id exists in silver.builder.account_id": 2,
        "silver.case.account_id exists in silver.builder.account_id": 2,
        "silver.homeowner.enrolment_number exists in silver.home.enrolment_number": 2,
        "silver.employee.supervisory_org_id exists in silver.supervisory_org.supervisory_org_id": 1,
        "silver.payment.claim_id exists in silver.claim.claim_id": (
            2 + len(payments_of_quarantined_claims)
        ),
        "denied claims have no payments": 2,
    }
    assert {rule: first_night.failed_rows(rule) for rule in expected} == expected
    assert first_night.summary.blocking_rules == ()


def test_fact_has_every_valid_claim_and_orphans_point_at_the_unknown_member(first_night):
    lake = first_night.lake
    fact = lake.read("gold.fact_claim")
    valid_claims = len(first_night.batch.claims_snapshot["claim"]) - 2
    assert fact.count() == lake.read("silver.claim").count() == valid_claims
    assert fact.where("employee_key = -1").count() == 3
    unknown = lake.read("gold.dim_builder").where("builder_key = -1").first()
    assert unknown["builder_name"] == "Unknown builder"


def test_relationship_keys_have_the_same_type_on_both_sides(first_night):
    lake = first_night.lake
    fact = dict(lake.read("gold.fact_claim").dtypes)
    relationships = {
        "builder_key": ("gold.dim_builder", "builder_key"),
        "home_key": ("gold.dim_home", "home_key"),
        "employee_key": ("gold.dim_employee", "employee_key"),
        "reported_date_key": ("gold.dim_date", "date_key"),
        "closed_date_key": ("gold.dim_date", "date_key"),
    }
    for column, (dimension, key) in relationships.items():
        assert fact[column] == dict(lake.read(dimension).dtypes)[key] == "int"


def test_second_night_is_incremental_and_merges_only_what_changed(second_night):
    summary = second_night.summary
    assert summary.mode == "incremental load"
    assert summary.passed
    assert summary.failed_reconciliations == ()

    changes = Counter(change.op for change in second_night.batch.claims_changes["claim"])
    claims = second_night.load("silver.claim")
    assert (claims.rows_inserted, claims.rows_updated) == (changes["insert"], changes["update"])
    facts = second_night.load("gold.fact_claim")
    assert (facts.rows_inserted, facts.rows_updated) == (changes["insert"], changes["update"])
    assert facts.rows_read == second_night.lake.read("gold.fact_claim").count()


def test_late_arriving_older_version_does_not_overwrite_silver(second_night):
    (stale_case,) = second_night.keys_with("crm.Case", "stale_version")
    case = second_night.lake.read("silver.case").where(f"case_id = '{stale_case}'").first()
    assert case["status"] == "Converted"


def test_lookback_window_picks_up_a_late_commit(second_night):
    (late_claim,) = second_night.keys_with("claims.claim", "late_commit")
    claim = second_night.lake.read("silver.claim").where(f"claim_id = {late_claim}").first()
    assert claim["status"] == "IN_ASSESSMENT"
    assert claim["_run_id"] == second_night.summary.run_id


def test_rejected_update_leaves_the_last_good_version_in_silver(second_night):
    (contact_id,) = second_night.keys_with("crm.Contact", "unparseable_date")
    quarantined = {(q.table, q.reasons): q.rows for q in second_night.summary.quarantine}
    assert quarantined[("silver.homeowner", "unparseable_created_at")] == 1
    owner = second_night.lake.read("silver.homeowner").where(f"contact_id = '{contact_id}'").first()
    assert not owner["email"].startswith("new.")


def test_surrogate_keys_are_stable_across_runs(first_night, second_night):
    assert first_night.builder_keys == second_night.builder_keys


def test_cap_breach_stops_the_third_night_before_gold(second_night, third_night):
    summary = third_night.summary
    assert not summary.passed
    assert [rule.rule for rule in summary.blocking_rules] == [CAP_RULE]
    assert third_night.failed_rows(CAP_RULE) == 1
    assert summary.failed_reconciliations == ()
    assert [load for load in summary.loads if load.layer == "gold"] == []

    (payment_id,) = third_night.keys_with("claims.payment", "cap_breach")
    breach = next(
        p
        for p in third_night.batch.claims_snapshot["payment"]
        if str(p["payment_id"]) == payment_id
    )
    lake = third_night.lake
    assert lake.read("silver.payment").where(f"payment_id = {payment_id}").count() == 1
    fact = lake.read("gold.fact_claim").where(f"claim_id = {breach['claim_id']}").first()
    assert fact["paid_amount"] <= fact["claim_cap_amount"]
    assert fact["_run_id"] != summary.run_id
