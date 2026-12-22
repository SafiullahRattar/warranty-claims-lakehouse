"""Deliberate data problems, so the quality rules have something to catch.

Every injected problem is recorded as a Defect. The tests use that ledger to check that each
one is quarantined, collapsed, warned about or blocked by the pipeline.
"""

from datetime import date, timedelta
from decimal import Decimal

from warranty_lakehouse.generator import vocabulary as words
from warranty_lakehouse.generator.ids import ACCOUNT_PREFIX, CASE_PREFIX, salesforce_id
from warranty_lakehouse.generator.model import Defect, Row
from warranty_lakehouse.generator.simulation import Simulation

BAD_TIMESTAMPS = ("2026-02-30T09:15:00.000Z", "31/12/2025 14:05", "not available")
UNKNOWN_WORKER_ID = "99999"


def _record(sim: Simulation, batch: int, source: str, row: Row, key: str, kind: str) -> None:
    sim.defects.append(Defect(batch, source, str(row[key]), kind))


def _duplicate(sim: Simulation, batch: int, crm_object: str, row: Row) -> None:
    """The export carries the same row twice."""
    sim.extra_rows[f"crm.{crm_object}"].append(dict(row))
    _record(sim, batch, f"crm.{crm_object}", row, "Id", "duplicate")


def _stale_version(sim: Simulation, batch: int, crm_object: str, row: Row, **old: str) -> None:
    """The export also carries an older version of a row that has since changed."""
    stale = {**row, **old, "SystemModstamp": row["SystemModstamp"] - timedelta(days=20)}
    sim.extra_rows[f"crm.{crm_object}"].append(stale)
    _record(sim, batch, f"crm.{crm_object}", row, "Id", "stale_version")


def inject_history_defects(sim: Simulation) -> None:
    """Problems present in the first, full load. No record gets more than one of them."""
    rng = sim.rng
    accounts = rng.sample(list(sim.crm["Account"].rows.values()), 3)
    contacts = rng.sample(list(sim.crm["Contact"].rows.values()), 5)
    cases = list(sim.crm["Case"].rows.values())
    with_claim = rng.sample([c for c in cases if c["Status"] in ("Converted", "Closed")], 6)
    without_claim = rng.sample(
        [c for c in cases if c["Status"] in ("New", "Closed - No Claim")], len(BAD_TIMESTAMPS) + 1
    )

    for account in accounts[:2]:
        _duplicate(sim, 1, "Account", account)
    _stale_version(sim, 1, "Account", accounts[2], Name=f"{accounts[2]['Name']} (former name)")
    for contact in contacts[:3]:
        _duplicate(sim, 1, "Contact", contact)
    for case in with_claim[:4]:
        _duplicate(sim, 1, "Case", case)

    for case, timestamp in zip(without_claim[1:], BAD_TIMESTAMPS, strict=True):
        case["CreatedDate"] = timestamp
        _record(sim, 1, "crm.Case", case, "Id", "unparseable_date")
    without_claim[0]["Status"] = "Pending??"
    _record(sim, 1, "crm.Case", without_claim[0], "Id", "invalid_value")

    for number, case in enumerate(with_claim[4:], start=1):
        case["AccountId"] = salesforce_id(ACCOUNT_PREFIX, 900_000 + number)
        _record(sim, 1, "crm.Case", case, "Id", "orphan_key")
    for number, contact in enumerate(contacts[3:], start=1):
        contact["Enrolment_Number__c"] = f"H99999{number:02d}"
        _record(sim, 1, "crm.Contact", contact, "Id", "orphan_key")

    _inject_hr_defects(sim)
    _inject_claims_defects(sim)


def _inject_hr_defects(sim: Simulation) -> None:
    rng = sim.rng
    workers = sim.hr["workers"].rows
    assessor = workers[rng.choice(sim.assessors)]
    sim.extra_rows["hr.workers"].append(
        {
            **assessor,
            "Business_Title": "Claims Intake Representative",
            "Last_Functionally_Updated": assessor["Last_Functionally_Updated"]
            - timedelta(days=200),
        }
    )
    _record(sim, 1, "hr.workers", assessor, "Employee_ID", "stale_version")

    def staff_of(organization: str) -> list[Row]:
        return [
            w
            for w in workers.values()
            if w["Supervisory_Organization"] == organization and w["Manager_Employee_ID"]
        ]

    analyst = rng.choice(staff_of(words.FINANCE_ORGANIZATION))
    analyst["Hire_Date"] = "2021-02-30"
    _record(sim, 1, "hr.workers", analyst, "Employee_ID", "unparseable_date")
    advisor = rng.choice(staff_of(words.BUILDER_RELATIONS_ORGANIZATION))
    advisor["Supervisory_Organization"] = "SUP-9999"
    _record(sim, 1, "hr.workers", advisor, "Employee_ID", "orphan_key")


def _inject_claims_defects(sim: Simulation) -> None:
    rng = sim.rng
    claims = sim.claims["claim"]
    payments = sim.claims["payment"]
    last_day = sim.moment(max(c["modified_at"] for c in claims.rows.values()).date())

    closed = rng.sample([c for c in claims.rows.values() if c["status"] == "CLOSED"], 4)
    backdated, unknown_case = closed[:2], closed[2:]
    unknown_worker = rng.sample([c for c in claims.rows.values() if c not in closed], 3)
    for claim in backdated:
        claim["closed_date"] = claim["reported_date"] - timedelta(days=5)
        _record(sim, 1, "claims.claim", claim, "claim_id", "closed_before_reported")
    backdated_ids = {claim["claim_id"] for claim in backdated}

    for number, claim in enumerate(unknown_case, start=1):
        claim["case_id"] = salesforce_id(CASE_PREFIX, 900_000 + number)
        _record(sim, 1, "claims.claim", claim, "claim_id", "orphan_key")
    for claim in unknown_worker:
        claim["assigned_worker_id"] = UNKNOWN_WORKER_ID
        _record(sim, 1, "claims.claim", claim, "claim_id", "orphan_key")
    for home in rng.sample(list(sim.claims["home"].rows.values()), 2):
        home["builder_account_id"] = salesforce_id(ACCOUNT_PREFIX, 900_100 + home["home_id"])
        _record(sim, 1, "claims.home", home, "home_id", "orphan_key")

    payable = [p for p in payments.rows.values() if p["claim_id"] not in backdated_ids]
    for payment in rng.sample(payable, 2):
        payment["amount"] = -payment["amount"]
        _record(sim, 1, "claims.payment", payment, "payment_id", "negative_amount")
    for missing_claim_id in (900_001, 900_002):
        payment = sim.add_payment(missing_claim_id, Decimal("1250.00"), last_day)
        _record(sim, 1, "claims.payment", payment, "payment_id", "orphan_key")
    denied = [c for c in claims.rows.values() if c["status"] == "DENIED"]
    for claim in rng.sample(denied, 2):
        payment = sim.add_payment(claim["claim_id"], Decimal("800.00"), last_day)
        _record(sim, 1, "claims.payment", payment, "payment_id", "payment_on_denied_claim")


def inject_second_day_defects(sim: Simulation, day: date) -> None:
    """Problems that arrive with the first incremental load."""
    rng = sim.rng
    cases = list(sim.crm["Case"].rows.values())
    clean = [c for c in cases if not isinstance(c["CreatedDate"], str)]
    changed_today = [c for c in clean if c["SystemModstamp"].date() == day]
    for case in rng.sample(changed_today, 2):
        _duplicate(sim, 2, "Case", case)
    settled = [c for c in clean if c["SystemModstamp"].date() < day and c["Status"] == "Converted"]
    _stale_version(sim, 2, "Case", rng.choice(settled), Status="New")

    contacts = sim.crm["Contact"].rows.values()
    updated_contact = rng.choice([c for c in contacts if c["SystemModstamp"].date() == day])
    updated_contact["CreatedDate"] = "0000-00-00T00:00:00.000Z"
    _record(sim, 2, "crm.Contact", updated_contact, "Id", "unparseable_date")

    claims = sim.claims["claim"]
    new_claim = rng.choice([c for c in claims.rows.values() if c["reported_date"] == day])
    new_claim["assigned_worker_id"] = UNKNOWN_WORKER_ID
    _record(sim, 2, "claims.claim", new_claim, "claim_id", "orphan_key")

    # A transaction that started before the first load read the table and committed after it:
    # the row carries a modified_at older than the watermark the first load stored.
    late_stamp = sim.first_claim_watermark - timedelta(minutes=10)
    waiting = [
        c
        for c in claims.rows.values()
        if c["status"] == "OPEN" and c["modified_at"] < late_stamp - timedelta(days=3)
    ]
    late = rng.choice(waiting)
    late["status"] = "IN_ASSESSMENT"
    late["modified_at"] = late_stamp
    claims.put(late)
    _record(sim, 2, "claims.claim", late, "claim_id", "late_commit")


def inject_cap_breach(sim: Simulation, day: date) -> None:
    """A payment that takes a claim past its cap: the load that carries it must be stopped."""
    defective = {d.key for d in sim.defects if d.source == "claims.claim"}
    closed = [
        c
        for c in sim.claims["claim"].rows.values()
        if c["status"] == "CLOSED" and str(c["claim_id"]) not in defective
    ]
    claim = sim.rng.choice(closed)
    remaining = claim["claim_cap_amount"] - sim.paid_total(claim["claim_id"])
    payment = sim.add_payment(claim["claim_id"], remaining + Decimal("5000.00"), sim.moment(day))
    _record(sim, 3, "claims.payment", payment, "payment_id", "cap_breach")
