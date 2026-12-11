"""2~3장: 첫 asset들과 의존성 (아직 Iceberg를 쓰지 않는 단계)."""
from datetime import date

from datagen import generate_files
from helpers import key, load_defs, run

START = date(2026, 12, 1)
CHAIN = ["cd_files", "cd_measurements", "defects", "wafer_overview"]


def test_asset_graph_has_fan_in(lab_env):
    defs = load_defs()
    specs = {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}
    for k in CHAIN:
        assert k in specs, f"asset {k}가 없습니다"
    assert key("cd_files") in {d.asset_key for d in specs["cd_measurements"].deps}
    overview_deps = {d.asset_key for d in specs["wafer_overview"].deps}
    assert {key("cd_measurements"), key("defects")} <= overview_deps


def test_chain_produces_one_row_per_wafer(lab_env):
    generate_files(lab_env["drop"], START, days=1)
    defs = load_defs()
    selection = CHAIN + (["mes_lots"] if "mes_lots" in {k.to_user_string() for k in defs.resolve_all_asset_keys()}
                         else [])
    result = run(defs, selection)
    assert result.success
    files = result.asset_value("cd_files")
    assert len(files) == 15
    overview = result.asset_value("wafer_overview")
    assert len(overview) == 15
    assert {"lot_id", "wafer_id", "cd_mean", "defect_count"} <= set(overview.columns)
