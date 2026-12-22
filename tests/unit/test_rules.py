"""Rules compile to plain SQL, so SQLite can check what each one catches."""

import sqlite3

import pytest

from warranty_lakehouse.quality.catalog import GOLD_RULES, SILVER_RULES
from warranty_lakehouse.quality.rules import (
    AcceptedValues,
    NotNull,
    Query,
    Relationship,
    RowCondition,
    Rule,
    Severity,
    Unique,
)


@pytest.fixture
def database():
    connection = sqlite3.connect(":memory:")
    connection.executescript(
        """
        CREATE TABLE silver_claim (claim_id, claim_number, status, claim_cap_amount, home_id);
        CREATE TABLE silver_payment (payment_id, claim_id, amount);
        CREATE TABLE silver_home (home_id);
        INSERT INTO silver_home VALUES (10), (11);
        INSERT INTO silver_claim VALUES
            (1, 'WC-1', 'CLOSED', 1000, 10),
            (2, 'WC-2', 'DENIED', 1000, 11),
            (3, 'WC-3', 'MYSTERY', 1000, 99),
            (4, 'WC-3', 'OPEN', 1000, NULL),
            (NULL, 'WC-5', 'OPEN', 1000, 10);
        INSERT INTO silver_payment VALUES
            (1, 1, 600), (2, 1, 400), (3, 2, 700), (4, 2, 301), (5, 3, -5);
        """
    )
    yield connection
    connection.close()


def _failing(database: sqlite3.Connection, rule: Rule) -> list[tuple]:
    return database.execute(rule.failing_rows_sql()).fetchall()


def test_not_null_finds_missing_values(database):
    assert len(_failing(database, NotNull("silver.claim", "claim_id"))) == 1
    assert _failing(database, NotNull("silver.claim", "status")) == []


def test_unique_reports_each_repeated_value_once(database):
    assert _failing(database, Unique("silver.claim", "claim_number")) == [("WC-3", 2)]


def test_accepted_values_ignores_nulls_and_flags_the_rest(database):
    rule = AcceptedValues("silver.claim", "status", ("OPEN", "CLOSED", "DENIED"))
    assert [row[0] for row in _failing(database, rule)] == [3]


def test_relationship_flags_orphans_but_not_missing_keys(database):
    rule = Relationship("silver.claim", "home_id", "silver.home", "home_id")
    assert [row[0] for row in _failing(database, rule)] == [3]


def test_row_condition_flags_rows_where_the_condition_is_false(database):
    rule = RowCondition("silver.payment", "payment amounts are positive", "amount > 0")
    assert [row[0] for row in _failing(database, rule)] == [5]


def test_claim_cap_rule_flags_claims_paid_over_their_cap(database):
    cap_rule = next(rule for rule in SILVER_RULES if "claim cap" in rule.name)
    assert isinstance(cap_rule, Query)
    assert cap_rule.severity is Severity.CRITICAL
    # Claim 1 is paid exactly its cap, which is allowed. Claim 2 is one dollar over.
    assert _failing(database, cap_rule) == [(2, "WC-2", 1000, 1001)]


def test_denied_claim_rule_is_a_warning(database):
    rule = next(rule for rule in SILVER_RULES if rule.name == "denied claims have no payments")
    assert rule.severity is Severity.WARNING
    assert {row[0] for row in _failing(database, rule)} == {3, 4}


def test_rule_names_are_unique_within_each_checkpoint():
    for rules in (SILVER_RULES, GOLD_RULES):
        names = [rule.name for rule in rules]
        assert len(names) == len(set(names))


def test_orphan_rules_warn_in_silver_and_block_in_gold():
    silver = [rule for rule in SILVER_RULES if isinstance(rule, Relationship)]
    gold = [rule for rule in GOLD_RULES if isinstance(rule, Relationship)]
    assert silver
    assert gold
    assert all(rule.severity is Severity.WARNING for rule in silver)
    assert all(rule.severity is Severity.CRITICAL for rule in gold)
