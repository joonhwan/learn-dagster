"""8장부터: sensor, schedule, job, declarative automation."""
from datetime import date

import dagster as dg
from datagen import generate_files
from helpers import GOLD_KEYS, SILVER_KEYS, load_defs

START = date(2026, 12, 1)


def test_sensor_requests_partition_per_new_day(lab_env):
    from fablab.defs.resources import DropZone

    generate_files(lab_env["drop"], START, days=2)
    defs = load_defs()
    sensor = defs.resolve_sensor_def("measurement_files_sensor")
    resources = {"drop_zone": DropZone(root=str(lab_env["drop"]))}

    def tick(cursor=None):
        return sensor.evaluate_tick(dg.build_sensor_context(cursor=cursor, resources=resources, definitions=defs))

    first = tick()
    assert sorted(r.partition_key for r in first.run_requests) == ["2026-12-01", "2026-12-02"]
    second = tick(first.cursor)
    assert second.run_requests == []

    more = lab_env["tmp"] / "more"
    generate_files(more, date(2026, 12, 3), days=1)
    for p in more.rglob("*.csv"):
        dst = lab_env["drop"] / p.relative_to(more)
        dst.parent.mkdir(parents=True, exist_ok=True)
        p.replace(dst)
    third = tick(second.cursor)
    assert [r.partition_key for r in third.run_requests] == ["2026-12-03"]


def test_job_and_schedule(lab_env):
    defs = load_defs()
    job = defs.resolve_job_def("daily_measurement_job")
    assert job.partitions_def is not None
    schedule = defs.resolve_schedule_def("mes_daily_schedule")
    assert schedule.cron_schedule == "0 6 * * *"
    assert schedule.execution_timezone == "Asia/Seoul"


def test_silver_and_gold_follow_upstream(lab_env):
    defs = load_defs()
    specs = {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}
    for k in SILVER_KEYS + GOLD_KEYS:
        condition = specs[k].automation_condition
        assert condition is not None, f"{k}에 automation_condition이 없습니다"
        assert "eager" in repr(condition).lower() or "eager" in (condition.get_label() or "").lower() \
            or "any_deps_updated" in repr(condition), k
