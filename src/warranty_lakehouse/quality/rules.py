"""Declarative data quality rules.

A rule compiles to one SQL query that returns the rows breaking it, so a rule passes when its
query returns nothing. The SQL is plain ANSI: the unit tests run it on SQLite and the pipeline
runs it on Spark against temporary views of the Delta tables.
"""

from dataclasses import dataclass, field
from enum import StrEnum
from typing import ClassVar

from warranty_lakehouse.domain import sql_list
from warranty_lakehouse.tables import view_name


class Severity(StrEnum):
    CRITICAL = "critical"  # a failure stops the run
    WARNING = "warning"  # a failure is logged and reported


@dataclass(frozen=True)
class Rule:
    """Base rule: the table it is about and how serious a failure is."""

    kind: ClassVar[str]
    table: str
    severity: Severity = field(default=Severity.CRITICAL, kw_only=True)

    @property
    def name(self) -> str:
        raise NotImplementedError

    def failing_rows_sql(self) -> str:
        raise NotImplementedError


@dataclass(frozen=True)
class NotNull(Rule):
    kind: ClassVar[str] = "not_null"
    column: str

    @property
    def name(self) -> str:
        return f"{self.table}.{self.column} is not null"

    def failing_rows_sql(self) -> str:
        return f"SELECT * FROM {view_name(self.table)} WHERE {self.column} IS NULL"


@dataclass(frozen=True)
class Unique(Rule):
    kind: ClassVar[str] = "unique"
    column: str

    @property
    def name(self) -> str:
        return f"{self.table}.{self.column} is unique"

    def failing_rows_sql(self) -> str:
        return (
            f"SELECT {self.column}, count(*) AS occurrences FROM {view_name(self.table)} "
            f"GROUP BY {self.column} HAVING count(*) > 1"
        )


@dataclass(frozen=True)
class AcceptedValues(Rule):
    kind: ClassVar[str] = "accepted_values"
    column: str
    values: tuple[str, ...]

    @property
    def name(self) -> str:
        return f"{self.table}.{self.column} has an accepted value"

    def failing_rows_sql(self) -> str:
        return (
            f"SELECT * FROM {view_name(self.table)} "
            f"WHERE {self.column} IS NOT NULL AND {self.column} NOT IN {sql_list(self.values)}"
        )


@dataclass(frozen=True)
class Relationship(Rule):
    """Referential integrity: every non-null value of `column` exists in the parent table."""

    kind: ClassVar[str] = "relationship"
    column: str
    parent: str
    parent_column: str

    @property
    def name(self) -> str:
        return f"{self.table}.{self.column} exists in {self.parent}.{self.parent_column}"

    def failing_rows_sql(self) -> str:
        return (
            f"SELECT child.* FROM {view_name(self.table)} AS child "
            f"WHERE child.{self.column} IS NOT NULL AND NOT EXISTS ("
            f"SELECT 1 FROM {view_name(self.parent)} AS parent "
            f"WHERE parent.{self.parent_column} = child.{self.column})"
        )


@dataclass(frozen=True)
class RowCondition(Rule):
    """A business rule every row of one table must satisfy."""

    kind: ClassVar[str] = "business_rule"
    title: str
    condition: str

    @property
    def name(self) -> str:
        return self.title

    def failing_rows_sql(self) -> str:
        return f"SELECT * FROM {view_name(self.table)} WHERE NOT ({self.condition})"


@dataclass(frozen=True)
class Query(Rule):
    """A business rule across tables, written as the query that finds its violations."""

    kind: ClassVar[str] = "business_rule"
    title: str
    sql: str

    @property
    def name(self) -> str:
        return self.title

    def failing_rows_sql(self) -> str:
        return self.sql
