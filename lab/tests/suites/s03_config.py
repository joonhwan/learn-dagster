"""3장: run config로 장비/날짜 고르기."""
from datetime import date

from datagen import generate_files
from helpers import load_defs, run


def test_config_filters_tool_and_day(lab_env):
    generate_files(lab_env["drop"], date(2026, 12, 1), days=2)
    defs = load_defs()
    config = {"ops": {"cd_files": {"config": {"tool": "CDSEM-01", "day": "2026-12-02"}}}}
    result = run(defs, ["cd_files"], run_config=config)
    assert result.success
    files = result.asset_value("cd_files")
    assert files and all("/CDSEM-01/2026-12-02/" in f for f in files)


def test_wafer_overview_has_product_from_mes(lab_env):
    generate_files(lab_env["drop"], date(2026, 12, 1), days=1)
    defs = load_defs()
    result = run(defs, ["cd_files", "cd_measurements", "defects", "mes_lots", "wafer_overview"])
    assert result.success
    overview = result.asset_value("wafer_overview")
    assert overview["product"].notna().all()
