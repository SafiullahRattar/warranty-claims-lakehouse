"""Values the conformed model accepts. Anything else is quarantined in Silver."""

CLAIM_STATUSES = (
    "OPEN", "IN_ASSESSMENT", "INSPECTION_SCHEDULED", "APPROVED", "CLOSED", "DENIED", "WITHDRAWN",
)  # fmt: skip
FINAL_CLAIM_STATUSES = ("CLOSED", "DENIED", "WITHDRAWN")
COVERAGE_TYPES = ("WORKMANSHIP", "ENVELOPE_AND_SYSTEMS", "MAJOR_STRUCTURAL")
CASE_STATUSES = ("New", "Converted", "Closed", "Closed - No Claim")
LICENCE_STATUSES = ("Active", "Suspended", "Expired")
WORKER_STATUSES = ("Active", "Terminated", "On Leave")
ITEM_SEVERITIES = ("MINOR", "MODERATE", "MAJOR")
INSPECTION_OUTCOMES = ("WARRANTED", "PARTIAL", "NOT_WARRANTED")
PAYEE_TYPES = ("HOMEOWNER", "CONTRACTOR")
PAYMENT_METHODS = ("EFT", "CHEQUE")


def sql_list(values: tuple[str, ...]) -> str:
    """Render values as a SQL IN list: ('A', 'B')."""
    return "(" + ", ".join("'" + value.replace("'", "''") + "'" for value in values) + ")"
