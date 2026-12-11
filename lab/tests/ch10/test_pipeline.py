"""10장(최종) 파이프라인 채점: Bronze → Silver → Gold, 계보, 파티션, 자동화, 품질, Component."""
from datetime import date

import dagster as dg
from datagen import generate_files
from helpers import (DAILY_KEYS, GOLD_KEYS, MES_KEYS, SILVER_KEYS, key, load_defs, materialized, metadata_of,
                     run, table)

START = date(2026, 12, 1)
ROWS_PER_DAY = 3 * 5 * 9  # 로트 3개 × 웨이퍼 5장 × 사이트 9곳


def test_full_chain_materializes(lab_env):
    generate_files(lab_env["drop"], START, days=2)
    defs = load_defs()
    assert run(defs, MES_KEYS).success
    result = run(defs, DAILY_KEYS, "2026-12-01")
    assert result.success
    assert materialized(result) == set(DAILY_KEYS)
    lot_yield = table(lab_env["catalog"], "gold.lot_yield")
    assert len(lot_yield) == 3
    assert lot_yield["yield_pct"].between(0, 100).all()
    spc = table(lab_env["catalog"], "gold.cd_spc")
    assert {"tool", "recipe", "cpk"} <= set(spc.columns)


def test_empty_partition_writes_empty_frame(lab_env):
    generate_files(lab_env["drop"], START, days=1)
    defs = load_defs()
    assert run(defs, MES_KEYS).success
    result = run(defs, DAILY_KEYS, "2026-12-03")  # 파일이 없는 날
    assert result.success
    bronze = table(lab_env["catalog"], "bronze.cd_measurements")
    assert len(bronze) == 0 and "cd_nm" in bronze.columns


def test_rerun_partition_is_idempotent(lab_env):
    generate_files(lab_env["drop"], START, days=1)
    defs = load_defs()
    assert run(defs, MES_KEYS).success
    for _ in range(2):
        assert run(defs, DAILY_KEYS, "2026-12-01").success
    assert len(table(lab_env["catalog"], "bronze.cd_measurements")) == ROWS_PER_DAY
    assert len(table(lab_env["catalog"], "silver.cd_measurements")) == ROWS_PER_DAY


def test_blocking_check_stops_silver(lab_env):
    generate_files(lab_env["drop"], START, days=1, anomalies=True)
    defs = load_defs()
    assert run(defs, MES_KEYS).success
    result = run(defs, DAILY_KEYS, "2026-12-01")
    done = materialized(result)
    assert "bronze/cd_measurements" in done
    assert "silver/cd_measurements" not in done
    failed = [e for e in result.get_asset_check_evaluations() if not e.passed]
    assert any(e.check_name == "cd_values_present" for e in failed)


def test_silver_removes_rescan_duplicates_and_missing(lab_env):
    generate_files(lab_env["drop"], START, days=1, anomalies=True)
    (lab_env["drop"] / "unknown").mkdir()  # 모르는 폴더가 있어도 무시해야 한다
    defs = load_defs()
    assert run(defs, MES_KEYS).success
    run(defs, ["bronze/cd_measurements", "bronze/defects"], "2026-12-01")
    bronze = table(lab_env["catalog"], "bronze.cd_measurements")
    assert len(bronze) == ROWS_PER_DAY + 9  # _rescan 중복 파일 1개(9행)만큼 많다
    # blocking check는 같은 run 안의 하류만 막으므로, silver를 따로 실행해 정제 규칙을 확인한다
    assert run(defs, ["silver/cd_measurements"], "2026-12-01").success
    silver = table(lab_env["catalog"], "silver.cd_measurements")
    assert len(silver) == ROWS_PER_DAY - 1  # 중복 9행 제거, 결측 1행 제거
    assert silver["in_spec"].dtype == bool and (~silver["in_spec"]).sum() >= 2


def test_lineage_metadata(lab_env):
    generate_files(lab_env["drop"], START, days=1)
    defs = load_defs()
    run(defs, MES_KEYS)
    result = run(defs, DAILY_KEYS, "2026-12-01")
    bronze_md = metadata_of(result, "bronze/cd_measurements")
    assert bronze_md["dagster/row_count"].value == ROWS_PER_DAY
    assert "dagster/column_schema" in bronze_md
    assert "dagster/column_lineage" in metadata_of(result, "silver/cd_measurements")
    specs = {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}
    assert "source/cdsem_files" in specs and "source/mes/spec_limits" in specs
    assert key("source/cdsem_files") in {d.asset_key for d in specs["bronze/cd_measurements"].deps}


def test_sensor_requests_partition_per_new_day(lab_env):
    generate_files(lab_env["drop"], START, days=2)
    defs = load_defs()
    sensor = defs.resolve_sensor_def("measurement_files_sensor")
    from fablab.defs.resources import DropZone

    resources = {"drop_zone": DropZone(root=str(lab_env["drop"]))}
    first = sensor.evaluate_tick(dg.build_sensor_context(resources=resources, definitions=defs))
    assert sorted(r.partition_key for r in first.run_requests) == ["2026-12-01", "2026-12-02"]
    second = sensor.evaluate_tick(dg.build_sensor_context(cursor=first.cursor, resources=resources, definitions=defs))
    assert second.run_requests == []
    generate_files(lab_env["tmp"] / "more", date(2026, 12, 3), days=1)
    for p in (lab_env["tmp"] / "more").rglob("*.csv"):
        dst = lab_env["drop"] / p.relative_to(lab_env["tmp"] / "more")
        dst.parent.mkdir(parents=True, exist_ok=True)
        p.replace(dst)
    third = sensor.evaluate_tick(dg.build_sensor_context(cursor=second.cursor, resources=resources, definitions=defs))
    assert [r.partition_key for r in third.run_requests] == ["2026-12-03"]


def test_automation_and_freshness(lab_env):
    defs = load_defs()
    assert defs.resolve_schedule_def("mes_daily_schedule").cron_schedule == "0 6 * * *"
    assert defs.resolve_job_def("daily_measurement_job") is not None
    specs = {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}
    for k in SILVER_KEYS + GOLD_KEYS:
        assert specs[k].automation_condition is not None, k
    for k in GOLD_KEYS:
        assert specs[k].freshness_policy is not None, k


def test_bronze_file_assets_come_from_component(lab_env):
    from fablab.components.measurement_ingest import MeasurementFileIngest

    assert issubclass(MeasurementFileIngest, dg.Component)
    defs = load_defs()
    for k in ("bronze/cd_measurements", "bronze/defects"):
        assets_def = defs.resolve_assets_def(key(k))
        assert any(c.name for c in assets_def.check_specs), k
