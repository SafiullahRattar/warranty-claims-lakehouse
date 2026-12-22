"""Deterministic simulation of the CRM, the HR system and the claims database.

History runs from HISTORY_START to the first batch date; each later batch is one more business
day of new cases, claim progress and master data changes.
"""

import random
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta
from decimal import Decimal

from warranty_lakehouse.generator import vocabulary as words
from warranty_lakehouse.generator.ids import (
    ACCOUNT_PREFIX,
    CASE_PREFIX,
    CONTACT_PREFIX,
    claim_number,
    enrolment_number,
    salesforce_id,
)
from warranty_lakehouse.generator.model import (
    CLAIMS_TABLES,
    CRM_COLUMNS,
    HR_KEYS,
    Batch,
    Defect,
    Row,
    Table,
)

HISTORY_START = date(2024, 6, 1)
BATCH_DATES = (date(2026, 11, 2), date(2026, 11, 3), date(2026, 11, 4))
ACTIVE_STATUSES = ("OPEN", "IN_ASSESSMENT", "INSPECTION_SCHEDULED", "APPROVED")

# Days between one step of a claim and the next: assessment, inspection booked, inspection
# done, payment.
_STEP_GAPS = ((2, 6), (5, 15), (10, 30), (7, 25))


class Simulation:
    """State of the three source systems and the events that change it."""

    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.crm = {name: Table("Id") for name in CRM_COLUMNS}
        self.hr = {name: Table(key) for name, key in HR_KEYS.items()}
        self.claims = {name: Table(key) for name, (key, _) in CLAIMS_TABLES.items()}
        # Rows a defect adds to one export without changing state, by "crm.Case" style name.
        self.extra_rows: dict[str, list[Row]] = defaultdict(list)
        self.defects: list[Defect] = []
        self.assessors: list[str] = []
        self.inspectors: list[str] = []
        # Highest claim.modified_at at the end of the first batch: the first claims watermark.
        self.first_claim_watermark = datetime.min
        self._counters: Counter[str] = Counter()
        self._homes_by_enrolment: dict[str, Row] = {}
        self._owners: dict[int, Row] = {}
        self._items: dict[int, list[Row]] = defaultdict(list)
        self._inspections: dict[int, Row] = {}

    # Small helpers

    def next_id(self, name: str) -> int:
        self._counters[name] += 1
        return self._counters[name]

    def moment(self, day: date) -> datetime:
        """A time during business hours on the given day."""
        rng = self.rng
        return datetime.combine(
            day, time(rng.randint(8, 15), rng.randint(0, 59), rng.randint(0, 59))
        )

    def _day_between(self, start: date, end: date) -> date:
        return start + timedelta(days=self.rng.randint(0, (end - start).days))

    def _money(self, low: int, high: int) -> Decimal:
        return Decimal(self.rng.randrange(low * 100, high * 100)) / 100

    def _postal_code(self, first_letter: str) -> str:
        rng = self.rng
        letters = [rng.choice(words.POSTAL_LETTERS) for _ in range(2)]
        digits = [rng.randint(0, 9) for _ in range(3)]
        return f"{first_letter}{digits[0]}{letters[0]} {digits[1]}{letters[1]}{digits[2]}"

    def _phone(self) -> str:
        return f"613-555-01{self.rng.randint(0, 99):02d}"

    # Master data

    def _hire(self, title: str, organization: str, manager_id: str | None, hired: date) -> Row:
        rng = self.rng
        first, last = rng.choice(words.FIRST_NAMES), rng.choice(words.LAST_NAMES)
        employee_id = str(20000 + self.next_id("worker"))
        return self.hr["workers"].put(
            {
                "Employee_ID": employee_id,
                "Legal_Name": f"{first} {last}",
                "Business_Title": title,
                "Supervisory_Organization": organization,
                "Manager_Employee_ID": manager_id,
                "Location": rng.choice(words.CITIES)[0],
                "Work_Email": f"{first}.{last}.{employee_id}@homewarranty.example".lower(),
                "Hire_Date": hired,
                "Termination_Date": None,
                "Worker_Status": "Active",
                "Last_Functionally_Updated": datetime.combine(hired, time(9)),
            }
        )

    def _create_staff(self) -> None:
        director_id: str | None = None
        for org_id, org_name, manager_title, staff_title, head_count in words.ORGANIZATIONS:
            founded = self._day_between(date(2015, 1, 1), date(2018, 12, 31))
            manager = self._hire(manager_title, org_id, director_id, founded)
            director_id = director_id or str(manager["Employee_ID"])
            self.hr["supervisory_orgs"].put(
                {
                    "Organization_Reference_ID": org_id,
                    "Organization_Name": org_name,
                    "Superior_Organization_ID": (
                        None if org_id == words.TOP_ORGANIZATION else words.TOP_ORGANIZATION
                    ),
                    "Manager_Employee_ID": manager["Employee_ID"],
                    "Inactive": "0",
                    "Last_Functionally_Updated": datetime.combine(founded, time(9)),
                }
            )
            for _ in range(head_count):
                hired = self._day_between(founded, date(2024, 5, 1))
                worker = self._hire(staff_title, org_id, str(manager["Employee_ID"]), hired)
                self._join_team(worker)

    def _join_team(self, worker: Row) -> None:
        if worker["Supervisory_Organization"] == words.ASSESSMENT_ORGANIZATION:
            self.assessors.append(str(worker["Employee_ID"]))
        elif worker["Supervisory_Organization"] == words.INSPECTION_ORGANIZATION:
            self.inspectors.append(str(worker["Employee_ID"]))

    def _create_builders(self) -> None:
        rng = self.rng
        for stem in words.BUILDER_STEMS:
            number = self.next_id("account")
            city, province, letter = rng.choice(words.CITIES)
            created = self.moment(self._day_between(date(2018, 1, 1), date(2019, 12, 31)))
            self.crm["Account"].put(
                {
                    "Id": salesforce_id(ACCOUNT_PREFIX, number),
                    "Name": (
                        f"{stem} {rng.choice(words.BUILDER_KINDS)} "
                        f"{rng.choice(words.BUILDER_SUFFIXES)}"
                    ),
                    "Type": "Builder",
                    "Builder_Licence_Number__c": f"B{40000 + number}",
                    "Licence_Status__c": "Active" if rng.random() < 0.9 else "Expired",
                    "BillingCity": city,
                    "BillingState": province,
                    "BillingPostalCode": self._postal_code(letter),
                    "Phone": self._phone(),
                    "CreatedDate": created,
                    "SystemModstamp": created,
                    "IsDeleted": False,
                }
            )

    def _create_homes(self, count: int) -> None:
        rng = self.rng
        builder_ids = list(self.crm["Account"].rows)
        for _ in range(count):
            home_id = self.next_id("home")
            city, province, letter = rng.choice(words.CITIES)
            postal_code = self._postal_code(letter)
            possession = self._day_between(date(2022, 6, 1), date(2026, 6, 30))
            home = self.claims["home"].put(
                {
                    "home_id": home_id,
                    "enrolment_number": enrolment_number(home_id),
                    "builder_account_id": rng.choice(builder_ids),
                    "street_address": f"{rng.randint(1, 980)} {rng.choice(words.STREETS)}",
                    "city": city,
                    "province": province,
                    "postal_code": postal_code,
                    "home_type": rng.choice(words.HOME_TYPES),
                    "possession_date": possession,
                    "warranty_start_date": possession,
                    "sale_price": self._money(380_000, 1_450_000),
                    "modified_at": self.moment(possession),
                }
            )
            self._homes_by_enrolment[enrolment_number(home_id)] = home
            first, last = rng.choice(words.FIRST_NAMES), rng.choice(words.LAST_NAMES)
            registered = self.moment(possession - timedelta(days=rng.randint(20, 90)))
            self._owners[home_id] = self.crm["Contact"].put(
                {
                    "Id": salesforce_id(CONTACT_PREFIX, home_id),
                    "FirstName": first,
                    "LastName": last,
                    "Email": f"{first}.{last}{home_id}@mail.example".lower(),
                    "Phone": self._phone(),
                    "MailingCity": city,
                    "MailingState": province,
                    "MailingPostalCode": postal_code,
                    "Enrolment_Number__c": enrolment_number(home_id),
                    "CreatedDate": registered,
                    "SystemModstamp": registered,
                    "IsDeleted": False,
                }
            )

    # Cases and claims

    def open_case(self, created: datetime) -> Row:
        """A homeowner reports a defect; intake staff log it as a CRM case."""
        rng = self.rng
        cutoff = created.date() - timedelta(days=14)
        homes = [h for h in self.claims["home"].rows.values() if h["possession_date"] <= cutoff]
        home = rng.choice(homes)
        age_days = (created.date() - home["possession_date"]).days
        if age_days <= 365:
            coverage = "WORKMANSHIP"
        elif age_days <= 730:
            coverage = "ENVELOPE_AND_SYSTEMS"
        else:
            coverage = "MAJOR_STRUCTURAL"
        number = self.next_id("case")
        return self.crm["Case"].put(
            {
                "Id": salesforce_id(CASE_PREFIX, number),
                "CaseNumber": f"{number:08d}",
                "AccountId": home["builder_account_id"],
                "ContactId": self._owners[home["home_id"]]["Id"],
                "Enrolment_Number__c": home["enrolment_number"],
                "Subject": rng.choice(words.DEFECTS)[2],
                "Coverage_Type__c": coverage,
                "Origin": rng.choice(words.CASE_ORIGINS),
                "Priority": rng.choice(words.CASE_PRIORITIES),
                "Status": "New",
                "CreatedDate": created,
                "ClosedDate": None,
                "SystemModstamp": created,
                "IsDeleted": False,
            }
        )

    def convert_case(self, case: Row, when: datetime) -> Row:
        """Intake accepts the case and opens a claim with its defect items."""
        rng = self.rng
        claim_id = self.next_id("claim")
        coverage = str(case["Coverage_Type__c"])
        claim = self.claims["claim"].put(
            {
                "claim_id": claim_id,
                "claim_number": claim_number(when.year, claim_id),
                "home_id": self._homes_by_enrolment[str(case["Enrolment_Number__c"])]["home_id"],
                "case_id": case["Id"],
                "coverage_type": coverage,
                "status": "OPEN",
                "reported_date": when.date(),
                "closed_date": None,
                "assigned_worker_id": rng.choice(self.assessors),
                "claim_cap_amount": words.CLAIM_CAPS[coverage],
                "modified_at": when,
            }
        )
        for _ in range(rng.randint(1, 4)):
            prefix, category, description = rng.choice(words.DEFECTS)
            severity, low, high = rng.choice(words.SEVERITIES)
            item = self.claims["claim_item"].put(
                {
                    "claim_item_id": self.next_id("claim_item"),
                    "claim_id": claim_id,
                    "defect_code": f"{prefix}-{rng.randint(1, 12):02d}",
                    "defect_category": category,
                    "description": description,
                    "severity": severity,
                    "assessed_amount": self._money(low, high),
                    "is_warranted": rng.random() < 0.75,
                    "modified_at": when,
                }
            )
            self._items[claim_id].append(item)
        self._touch_case(case, "Converted", when, closed=False)
        return claim

    def _touch_case(self, case: Row, status: str, when: datetime, *, closed: bool) -> None:
        case["Status"] = status
        case["SystemModstamp"] = when
        if closed:
            case["ClosedDate"] = when
        self.crm["Case"].put(case)

    def advance(self, claim: Row, when: datetime) -> None:
        """Move an active claim one step through assessment, inspection and payment."""
        status = claim["status"]
        if status in ("OPEN", "IN_ASSESSMENT") and self.rng.random() < 0.03:
            self._close(claim, "WITHDRAWN", when)
        elif status == "OPEN":
            claim["status"] = "IN_ASSESSMENT"
        elif status == "IN_ASSESSMENT":
            self._schedule_inspection(claim, when)
        elif status == "INSPECTION_SCHEDULED":
            self._complete_inspection(claim, when)
        elif status == "APPROVED":
            self._pay(claim, when)
            self._close(claim, "CLOSED", when)
        else:
            return
        claim["modified_at"] = when
        self.claims["claim"].put(claim)

    def _close(self, claim: Row, status: str, when: datetime) -> None:
        claim["status"] = status
        claim["closed_date"] = when.date()
        case = self.crm["Case"].rows.get(claim["case_id"])
        if case is not None:
            self._touch_case(case, "Closed", when, closed=True)

    def _schedule_inspection(self, claim: Row, when: datetime) -> None:
        rng = self.rng
        claim["status"] = "INSPECTION_SCHEDULED"
        self._inspections[claim["claim_id"]] = self.claims["inspection"].put(
            {
                "inspection_id": self.next_id("inspection"),
                "claim_id": claim["claim_id"],
                "inspector_worker_id": rng.choice(self.inspectors),
                "scheduled_date": when.date() + timedelta(days=rng.randint(3, 14)),
                "completed_date": None,
                "outcome": None,
                "modified_at": when,
            }
        )

    def _complete_inspection(self, claim: Row, when: datetime) -> None:
        warranted = [bool(item["is_warranted"]) for item in self._items[claim["claim_id"]]]
        inspection = self._inspections[claim["claim_id"]]
        inspection["scheduled_date"] = min(inspection["scheduled_date"], when.date())
        inspection["completed_date"] = when.date()
        inspection["modified_at"] = when
        if all(warranted):
            inspection["outcome"] = "WARRANTED"
        elif any(warranted):
            inspection["outcome"] = "PARTIAL"
        else:
            inspection["outcome"] = "NOT_WARRANTED"
        self.claims["inspection"].put(inspection)
        if any(warranted):
            claim["status"] = "APPROVED"
        else:
            self._close(claim, "DENIED", when)

    def _pay(self, claim: Row, when: datetime) -> None:
        """Pay the warranted items, never more than the claim cap."""
        items = self._items[claim["claim_id"]]
        owed = sum((item["assessed_amount"] for item in items if item["is_warranted"]), Decimal(0))
        owed = min(owed, claim["claim_cap_amount"])
        first = (owed * Decimal("0.6")).quantize(Decimal("0.01")) if owed > 5000 else owed
        for amount in (first, owed - first):
            if amount > 0:
                self.add_payment(claim["claim_id"], amount, when)

    def add_payment(self, claim_id: int, amount: Decimal, when: datetime) -> Row:
        rng = self.rng
        return self.claims["payment"].put(
            {
                "payment_id": self.next_id("payment"),
                "claim_id": claim_id,
                "payment_date": when.date(),
                "amount": amount,
                "payee_type": rng.choice(("HOMEOWNER", "CONTRACTOR")),
                "method": rng.choice(("EFT", "CHEQUE")),
                "modified_at": when,
            }
        )

    def paid_total(self, claim_id: int) -> Decimal:
        payments = self.claims["payment"].rows.values()
        return sum((p["amount"] for p in payments if p["claim_id"] == claim_id), Decimal(0))

    # Timeline

    def build_history(self, as_of: date, homes: int = 450, cases: int = 620) -> None:
        """Everything that happened before the first nightly load."""
        rng = self.rng
        self._create_staff()
        self._create_builders()
        self._create_homes(homes)
        for day in sorted(self._day_between(HISTORY_START, as_of) for _ in range(cases)):
            created = self.moment(day)
            case = self.open_case(created)
            outcome = rng.random()
            when = created + timedelta(hours=rng.randint(1, 48))
            if when.date() > as_of or outcome >= 0.95:
                continue
            if outcome >= 0.85:
                self._touch_case(case, "Closed - No Claim", when, closed=True)
                continue
            claim = self.convert_case(case, when)
            for low, high in _STEP_GAPS:
                when += timedelta(days=rng.randint(low, high), minutes=rng.randint(0, 600))
                if when.date() > as_of or rng.random() > 0.93:
                    break
                self.advance(claim, when)

    def run_day(self, day: date, new_cases: int, advances: int) -> None:
        """One business day: new cases come in and some active claims move forward."""
        rng = self.rng
        claims = self.claims["claim"].rows.values()
        active = [
            c for c in claims if c["status"] in ACTIVE_STATUSES and c["modified_at"].date() < day
        ]
        for _ in range(new_cases):
            created = self.moment(day)
            case = self.open_case(created)
            if rng.random() < 0.8:
                self.convert_case(case, created + timedelta(minutes=rng.randint(5, 90)))
        for claim in rng.sample(active, min(advances, len(active))):
            self.advance(claim, self.moment(day))

    def drift(self, day: date) -> None:
        """Master data changes: licences, homeowner emails, hires, a leaver and a promotion."""
        rng = self.rng
        for account in rng.sample(list(self.crm["Account"].rows.values()), 3):
            account["Licence_Status__c"] = "Suspended"
            account["SystemModstamp"] = self.moment(day)
            self.crm["Account"].put(account)
        for contact in rng.sample(list(self.crm["Contact"].rows.values()), 5):
            contact["Email"] = f"new.{contact['Email']}"
            contact["SystemModstamp"] = self.moment(day)
            self.crm["Contact"].put(contact)

        workers = self.hr["workers"]
        managers = {
            org["Organization_Reference_ID"]: str(org["Manager_Employee_ID"])
            for org in self.hr["supervisory_orgs"].rows.values()
        }
        for org_id, title in (
            (words.ASSESSMENT_ORGANIZATION, "Warranty Services Representative"),
            (words.INSPECTION_ORGANIZATION, "Field Inspector"),
        ):
            hire = self._hire(title, org_id, managers[org_id], day)
            self._join_team(hire)
        leaver = workers.rows[rng.choice(self.inspectors[:-1])]
        leaver["Worker_Status"] = "Terminated"
        leaver["Termination_Date"] = day
        leaver["Last_Functionally_Updated"] = self.moment(day)
        self.inspectors.remove(str(leaver["Employee_ID"]))
        promoted = workers.rows[rng.choice(self.assessors[:-1])]
        promoted["Business_Title"] = "Senior Warranty Services Representative"
        promoted["Last_Functionally_Updated"] = self.moment(day)

    def close_batch(self, number: int, extract_date: date) -> Batch:
        """Hand over what each source system exports at the end of the day."""
        if number == 1:
            claims = self.claims["claim"].rows.values()
            self.first_claim_watermark = max(c["modified_at"] for c in claims)
        return Batch(
            number=number,
            extract_date=extract_date,
            crm={
                name: [change.row for change in table.drain()]
                + self.extra_rows.pop(f"crm.{name}", [])
                for name, table in self.crm.items()
            },
            hr={
                name: table.snapshot() + self.extra_rows.pop(f"hr.{name}", [])
                for name, table in self.hr.items()
            },
            claims_changes={name: table.drain() for name, table in self.claims.items()},
            claims_snapshot={name: table.snapshot() for name, table in self.claims.items()},
            defects=tuple(defect for defect in self.defects if defect.batch == number),
        )
