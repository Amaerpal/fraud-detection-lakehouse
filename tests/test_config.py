from fraud_pipeline.config import LakeConfig, load_config


def test_local_root_uses_env_override(monkeypatch):
    monkeypatch.setenv("LAKE_LOCAL_ROOT", "/tmp/custom_lake")
    cfg = LakeConfig(storage_account="local")
    assert cfg.root == "/tmp/custom_lake"
    assert cfg.path("silver", "transactions") == "/tmp/custom_lake/silver/transactions"


def test_azure_root_is_abfss():
    cfg = LakeConfig(storage_account="fraudlake", root_container="lh")
    assert cfg.root == "abfss://lh@fraudlake.dfs.core.windows.net"
    assert cfg.landing.endswith("/landing")


def test_load_config_defaults(monkeypatch):
    for name in ("LAKE_STORAGE_ACCOUNT", "LAKE_CONTAINER", "LAKE_CATALOG"):
        monkeypatch.delenv(name, raising=False)
    cfg = load_config()
    assert (cfg.storage_account, cfg.root_container, cfg.catalog) == ("local", "lakehouse", "fraud")


def test_thresholds_are_ordered_and_inside_their_ranges():
    from fraud_pipeline import config

    assert 0 < config.RISK_MEDIUM_THRESHOLD < config.RISK_ALERT_THRESHOLD
    assert config.RISK_ALERT_THRESHOLD < config.RISK_CRITICAL_THRESHOLD <= 100
    assert 0 <= config.NIGHT_START_HOUR < config.NIGHT_END_HOUR <= 24
    assert 0 < config.QUARANTINE_RATIO_LIMIT < 1
    assert 0 <= config.MAX_NULL_RATE < 1
    assert config.VELOCITY_LIMIT > 0 and config.VELOCITY_WINDOW_SECONDS > 0
    assert config.HIGH_AMOUNT_THRESHOLD > 0 and config.MAX_PLAUSIBLE_SPEED_KMH > 0
    assert config.AMOUNT_OUTLIER_ZSCORE > 0


def test_one_rule_never_alerts_but_three_together_can():
    """A single weak signal should not page an analyst; a stack of them should."""
    from fraud_pipeline.config import RISK_ALERT_THRESHOLD
    from fraud_pipeline.scoring import RULE_WEIGHTS

    weights = sorted(RULE_WEIGHTS.values(), reverse=True)
    assert all(weight > 0 for weight in weights)
    assert weights[0] < RISK_ALERT_THRESHOLD
    assert sum(weights[:3]) >= RISK_ALERT_THRESHOLD
