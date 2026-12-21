"""Environment driven configuration for the lakehouse layers."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class LakeConfig:
    """Storage locations. In Azure these are abfss:// paths on ADLS Gen2."""

    storage_account: str
    root_container: str = "lakehouse"
    catalog: str = "fraud"

    @property
    def root(self) -> str:
        if self.storage_account in ("local", ""):
            return os.environ.get("LAKE_LOCAL_ROOT", "/tmp/fraud_lake")
        return f"abfss://{self.root_container}@{self.storage_account}.dfs.core.windows.net"

    def path(self, layer: str, table: str) -> str:
        return f"{self.root}/{layer}/{table}"

    @property
    def landing(self) -> str:
        return f"{self.root}/landing"


def load_config() -> LakeConfig:
    return LakeConfig(
        storage_account=os.environ.get("LAKE_STORAGE_ACCOUNT", "local"),
        root_container=os.environ.get("LAKE_CONTAINER", "lakehouse"),
        catalog=os.environ.get("LAKE_CATALOG", "fraud"),
    )


# Tunable business thresholds, kept in one place so they are easy to review.
HIGH_AMOUNT_THRESHOLD = 2500.0
VELOCITY_WINDOW_SECONDS = 3600
VELOCITY_LIMIT = 5
MAX_PLAUSIBLE_SPEED_KMH = 900.0
AMOUNT_OUTLIER_ZSCORE = 3.0
NIGHT_START_HOUR = 0
NIGHT_END_HOUR = 5
RISK_ALERT_THRESHOLD = 60
RISK_MEDIUM_THRESHOLD = 30
RISK_CRITICAL_THRESHOLD = 80

# Data quality limits used by the silver notebook and the local runner.
QUARANTINE_RATIO_LIMIT = 0.05
MAX_NULL_RATE = 0.01
