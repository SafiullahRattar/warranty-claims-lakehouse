"""Identifiers in the shape each source system uses."""

import string

_BASE62 = string.digits + string.ascii_uppercase + string.ascii_lowercase
_CHECKSUM_ALPHABET = string.ascii_uppercase + "012345"

ACCOUNT_PREFIX = "001"
CONTACT_PREFIX = "003"
CASE_PREFIX = "500"


def _base62(number: int) -> str:
    digits = ""
    while number:
        number, remainder = divmod(number, 62)
        digits = _BASE62[remainder] + digits
    return digits or "0"


def case_safe_suffix(body: str) -> str:
    """The three character checksum that turns a 15 character Id into the 18 character form.

    Each character encodes which of five Id characters are upper case, so the Id survives
    tools that ignore case.
    """
    suffix = ""
    for start in (0, 5, 10):
        chunk = body[start : start + 5]
        bits = sum(1 << position for position, char in enumerate(chunk) if char.isupper())
        suffix += _CHECKSUM_ALPHABET[bits]
    return suffix


def salesforce_id(prefix: str, number: int) -> str:
    """Build an 18 character Salesforce style Id: key prefix, instance, record number, checksum."""
    body = f"{prefix}Wr0{_base62(number).rjust(9, '0')}"
    return body + case_safe_suffix(body)


def enrolment_number(home_id: int) -> str:
    """Enrolment number printed on the warranty certificate of a home."""
    return f"H{home_id:07d}"


def claim_number(year: int, claim_id: int) -> str:
    return f"WC-{year}-{claim_id:06d}"
