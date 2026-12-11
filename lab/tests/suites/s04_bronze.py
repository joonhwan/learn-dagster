"""4장부터: Iceberg IO manager로 Bronze 테이블 적재."""
from datetime import date

from datagen import generate_files
from helpers import load_defs, materialized, mes_keys, partition_for, run, table

START = date(2026, 12, 1)
ROWS_PER_DAY = 3 * 5 * 9  # 로트 3개 × 웨이퍼 5장 × 사이트 9곳


def test_bronze_measurements_land_in_iceberg(lab_env):
    generate_files(lab_env["drop"], START, days=1)
    defs = load_defs()
    result = run(defs, ["bronze/cd_measurements", "bronze/defects"], partition_for(defs))
    assert result.success
    assert {"bronze/cd_measurements", "bronze/defects"} <= materialized(result)
    bronze = table(lab_env["catalog"], "bronze.cd_measurements")
    assert len(bronze) == ROWS_PER_DAY
    assert {"cd_nm", "lot_id", "wafer_id", "drop_date", "source_file"} <= set(bronze.columns)
    defects = table(lab_env["catalog"], "bronze.defects")
    assert len(defects) > 0 and "defect_class" in defects.columns


def test_bronze_mes_lots_copied_from_mes(lab_env):
    defs = load_defs()
    keys = mes_keys(defs)
    assert "bronze/mes_lots" in keys
    assert run(defs, keys).success
    lots = table(lab_env["catalog"], "bronze.mes_lots")
    assert len(lots) == 3 * 3  # mes_test DB: 3일 × 로트 3개
    assert {"lot_id", "product", "recipe_id"} <= set(lots.columns)
