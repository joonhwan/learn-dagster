"""6장부터: 데이터 계보(external asset, 메타데이터, 컬럼 계보, owner/tag)."""
from datetime import date

from datagen import generate_files
from helpers import DAILY_KEYS, GOLD_KEYS, key, load_defs, mes_keys, metadata_of, partition_for, run

START = date(2026, 12, 1)
ROWS_PER_DAY = 3 * 5 * 9


def test_sources_are_external_assets(lab_env):
    defs = load_defs()
    specs = {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}
    for k in ["source/cdsem_files", "source/inspection_files", "source/mes/lots", "source/mes/spec_limits"]:
        assert k in specs, k
    assert key("source/cdsem_files") in {d.asset_key for d in specs["bronze/cd_measurements"].deps}
    assert key("source/inspection_files") in {d.asset_key for d in specs["bronze/defects"].deps}
    assert key("source/mes/lots") in {d.asset_key for d in specs["bronze/mes_lots"].deps}


def test_owners_and_layer_tags(lab_env):
    defs = load_defs()
    specs = {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}
    for k in DAILY_KEYS:
        assert specs[k].owners, f"{k}에 owners가 없습니다"
        assert specs[k].tags.get("layer") == k.split("/")[0], f"{k}의 layer 태그"


def test_table_and_column_lineage_metadata(lab_env):
    generate_files(lab_env["drop"], START, days=1)
    defs = load_defs()
    run(defs, mes_keys(defs))
    result = run(defs, DAILY_KEYS, partition_for(defs))
    bronze_md = metadata_of(result, "bronze/cd_measurements")
    assert bronze_md["dagster/row_count"].value == ROWS_PER_DAY
    assert "dagster/column_schema" in bronze_md
    lineage = metadata_of(result, "silver/cd_measurements")["dagster/column_lineage"].value
    in_spec_deps = {(d.asset_key.to_user_string(), d.column_name) for d in lineage.deps_by_column["in_spec"]}
    assert ("bronze/cd_measurements", "cd_nm") in in_spec_deps
    assert ("bronze/mes_spec_limits", "usl_nm") in in_spec_deps
    for k in GOLD_KEYS:
        assert "dagster/column_lineage" in metadata_of(result, k), k
