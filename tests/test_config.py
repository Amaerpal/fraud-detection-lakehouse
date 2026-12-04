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
