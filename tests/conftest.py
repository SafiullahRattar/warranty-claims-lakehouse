"""Shared test setup.

Spark tests need Java, PySpark and Delta Lake. Without them they are skipped, unless
REQUIRE_SPARK=1 (set in CI) says a missing dependency is an error, not a reason to skip.
"""

import importlib.util
import os
import shutil

import pytest


def _missing_spark_dependency() -> str | None:
    for module in ("pyspark", "delta"):
        if importlib.util.find_spec(module) is None:
            return f"the {module} package is not installed (uv sync --extra spark)"
    if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
        return "Java is not installed"
    return None


def pytest_configure(config: pytest.Config) -> None:
    missing = _missing_spark_dependency()
    if missing and os.environ.get("REQUIRE_SPARK") == "1":
        raise pytest.UsageError(f"REQUIRE_SPARK=1 but {missing}")


@pytest.fixture(scope="session")
def spark():
    """One local Spark session with Delta Lake for the whole test run."""
    missing = _missing_spark_dependency()
    if missing:
        pytest.skip(missing)
    from warranty_lakehouse.session import local_session

    session = local_session("warranty-claims-lakehouse-tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
