"""5장부터: Bronze → Silver → Gold 메달리온 파이프라인."""
from datetime import date

from datagen import generate_files
from helpers import (BRONZE_FILE_KEYS, DAILY_KEYS, GOLD_KEYS, SILVER_KEYS, key, load_defs, materialized,
                     mes_keys, partition_for, run, table)

START = date(2026, 12, 1)
ROWS_PER_DAY = 3 * 5 * 9


def test_mes_tables_are_one_multi_asset(lab_env):
    defs = load_defs()
    keys = mes_keys(defs)
    assert keys == ["bronze/mes_lots", "bronze/mes_recipes", "bronze/mes_spec_limits", "bronze/mes_tools",
                    "bronze/mes_wafers"]
    assets_defs = {id(defs.resolve_assets_def(key(k))) for k in keys}
    assert len(assets_defs) == 1, "MES 테이블 5개는 multi_asset 하나로 만들어야 합니다"


def test_layers_are_grouped(lab_env):
    defs = load_defs()
    specs = {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}
    for k in BRONZE_FILE_KEYS:
        assert specs[k].group_name == "bronze", k
    for k in SILVER_KEYS:
        assert specs[k].group_name == "silver", k
    for k in GOLD_KEYS:
        assert specs[k].group_name == "gold", k


def test_full_chain_materializes(lab_env):
    generate_files(lab_env["drop"], START, days=1)
    defs = load_defs()
    assert run(defs, mes_keys(defs)).success
    result = run(defs, DAILY_KEYS, partition_for(defs))
    assert result.success
    assert set(DAILY_KEYS) <= materialized(result)
    lot_yield = table(lab_env["catalog"], "gold.lot_yield")
    assert len(lot_yield) == 3
    assert lot_yield["yield_pct"].between(0, 100).all()
    assert {"tool", "recipe", "cpk"} <= set(table(lab_env["catalog"], "gold.cd_spc").columns)
    wafers = table(lab_env["catalog"], "gold.wafer_quality")
    assert len(wafers) == 15 and "defect_density_cm2" in wafers.columns


def test_silver_removes_rescan_duplicates_and_missing(lab_env):
    generate_files(lab_env["drop"], START, days=1, anomalies=True)
    defs = load_defs()
    partition = partition_for(defs)
    assert run(defs, mes_keys(defs)).success
    run(defs, BRONZE_FILE_KEYS, partition)
    bronze = table(lab_env["catalog"], "bronze.cd_measurements")
    assert len(bronze) == ROWS_PER_DAY + 9  # _rescan 중복 파일 1개(9행)만큼 많다
    # silver를 따로 실행해서(9장의 blocking check와 상관없이) 정제 규칙을 확인한다
    assert run(defs, ["silver/cd_measurements"], partition).success
    silver = table(lab_env["catalog"], "silver.cd_measurements")
    assert len(silver) == ROWS_PER_DAY - 1  # 중복 9행 제거, 결측 1행 제거
    assert silver["in_spec"].dtype == bool and (~silver["in_spec"]).sum() >= 2
