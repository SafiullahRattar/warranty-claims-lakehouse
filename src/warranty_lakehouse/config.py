"""Where a run reads from and writes to."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Locations and tuning for one environment.

    landing_root holds the source extracts (`Files/landing` in a Fabric Lakehouse) and
    tables_root the Delta tables (`Tables`). Both can be local paths, relative Lakehouse paths
    or full `abfss://` OneLake paths.
    """

    landing_root: str
    tables_root: str
    # Minutes re-read behind the stored database watermark, to pick up transactions that
    # committed late with an older modified_at.
    lookback_minutes: int = 30
