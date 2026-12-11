"""9장: 내가 직접 쓰는 단위 테스트.

Dagster asset은 결국 파이썬 함수다. 인프라(Postgres, Iceberg) 없이
  - 입력 DataFrame을 직접 넘기거나
  - resource를 가짜(mock)로 바꿔서
함수 하나의 로직만 빠르게 검사할 수 있다.

실행: 컨테이너 안 /lab/workspace 에서  pytest tests -q
"""
from datetime import date
from unittest.mock import patch

import dagster as dg
import pandas as pd
from datagen.files import generate_files

from fablab.defs.bronze.measurements import bronze_cd_measurements
from fablab.defs.bronze.mes import bronze_mes_tables
from fablab.defs.resources import DropZone, MesDatabase
from fablab.defs.silver import silver_cd_measurements


def cd_row(site: int, cd: float | None, measured_at: str = "2026-12-01 08:00:00") -> dict:
    return {
        "drop_date": pd.Timestamp("2026-12-01"), "tool": "CDSEM-01", "recipe": "CD_M1_45NM",
        "lot_id": "L1", "wafer_id": "L1-W01", "measured_at": pd.Timestamp(measured_at), "site": site,
        "x_mm": 0.0, "y_mm": 0.0, "cd_nm": cd, "source_file": "a.csv",
    }


def test_silver_drops_missing_and_duplicates_and_flags_spec():
    bronze = pd.DataFrame([
        cd_row(1, 45.0),
        cd_row(1, 45.0),          # 재측정 파일에서 온 중복
        cd_row(2, None),          # 결측
        cd_row(3, 49.5),          # 스펙(42~48) 이탈
    ])
    limits = pd.DataFrame([{"recipe_id": "CD_M1_45NM", "lsl_nm": 42.0, "usl_nm": 48.0}])

    out = silver_cd_measurements(dg.build_asset_context(partition_key="2026-12-01"), bronze, limits)

    assert out["site"].tolist() == [1, 3]
    assert out["in_spec"].tolist() == [True, False]


def test_bronze_mes_reads_every_table_with_fake_db():
    # 진짜 DB에 붙지 않도록 MesDatabase.query()만 가짜로 바꾼다(patch).
    # with 블록 안에서는 어떤 SQL이 와도 한 줄짜리 표를 돌려준다.
    mes = MesDatabase(host="unused", port=5432, dbname="unused", user="unused", password="unused")
    with patch.object(MesDatabase, "query", return_value=pd.DataFrame({"id": [1]})) as fake_query:
        outputs = list(bronze_mes_tables(context=dg.build_asset_context(), mes=mes))

    assert {o.output_name for o in outputs} == {"mes_tools", "mes_recipes", "mes_spec_limits", "mes_lots", "mes_wafers"}
    assert fake_query.call_count == 5


def test_bronze_cd_reads_only_its_partition(tmp_path):
    generate_files(tmp_path, start=date(2026, 12, 1), days=2, seed=1)
    drop_zone = DropZone(root=str(tmp_path))

    results = list(bronze_cd_measurements(dg.build_asset_context(partition_key="2026-12-02"), drop_zone))
    output = next(r for r in results if isinstance(r, dg.Output))
    check = next(r for r in results if isinstance(r, dg.AssetCheckResult))

    assert set(output.value["drop_date"].dt.strftime("%Y-%m-%d")) == {"2026-12-02"}
    assert check.passed  # 이상 데이터를 섞지 않았으므로 결측이 없다
