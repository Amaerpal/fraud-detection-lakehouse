"""The bundle is deployed infrastructure, so guard the settings an operator relies on."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def job():
    bundle = yaml.safe_load((ROOT / "jobs" / "medallion_workflow.yml").read_text())
    return bundle["resources"]["jobs"]["fraud_medallion"]


def task(key):
    return next(t for t in job()["tasks"] if t["task_key"] == key)


def test_bronze_task_reads_only_its_own_day():
    params = task("bronze_ingest")["notebook_task"]["base_parameters"]
    assert params["run_date"] == "{{start_date}}"


def test_every_task_has_a_timeout():
    for t in job()["tasks"]:
        assert t.get("timeout_seconds"), f"{t['task_key']} has no timeout"


def test_failure_alerts_go_to_the_configured_address():
    assert job()["email_notifications"]["on_failure"] == ["${var.alert_email}"]


def test_tasks_run_in_order():
    assert "depends_on" not in task("bronze_ingest")
    for key, upstream in [
        ("silver_transform", "bronze_ingest"),
        ("gold_build", "silver_transform"),
        ("optimize", "gold_build"),
    ]:
        assert task(key)["depends_on"] == [{"task_key": upstream}]
