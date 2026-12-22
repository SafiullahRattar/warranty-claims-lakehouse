"""The nightly load, end to end."""

import logging

from pyspark.sql import SparkSession

from warranty_lakehouse.bronze.claims_source import ClaimsSource
from warranty_lakehouse.bronze.ingest import ingest_all
from warranty_lakehouse.config import Settings
from warranty_lakehouse.gold.build import build_all
from warranty_lakehouse.quality.gate import GOLD_CHECKPOINT, SILVER_CHECKPOINT, run_checkpoint
from warranty_lakehouse.quality.results import QualityGateError, RunSummary
from warranty_lakehouse.quality.summary import load_summary
from warranty_lakehouse.run import open_run
from warranty_lakehouse.silver.load import load_all

logger = logging.getLogger(__name__)


def run_nightly(
    spark: SparkSession,
    settings: Settings,
    claims_source: ClaimsSource,
    run_id: str | None = None,
) -> RunSummary:
    """Bronze, Silver, quality gate, Gold, quality gate.

    The first run finds no watermarks and loads everything; later runs load what changed. If a
    gate fails the layers after it are skipped and the returned summary says what failed.
    """
    with open_run(spark, settings, run_id) as ctx:
        try:
            ingest_all(ctx, claims_source)
            load_all(ctx)
            run_checkpoint(ctx, SILVER_CHECKPOINT, claims_source)
            build_all(ctx)
            run_checkpoint(ctx, GOLD_CHECKPOINT)
        except QualityGateError as error:
            logger.error("%s", error)
        return load_summary(ctx)
