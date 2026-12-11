"""9장부터: asset check(blocking), freshness, 체크 정의."""
from datetime import date

from datagen import generate_files
from helpers import DAILY_KEYS, GOLD_KEYS, key, load_defs, materialized, mes_keys, run

START = date(2026, 12, 1)


def test_blocking_check_stops_silver(lab_env):
    generate_files(lab_env["drop"], START, days=1, anomalies=True)
    defs = load_defs()
    assert run(defs, mes_keys(defs)).success
    result = run(defs, DAILY_KEYS, "2026-12-01")
    done = materialized(result)
    assert "bronze/cd_measurements" in done
    assert "silver/cd_measurements" not in done
    failed = [e for e in result.get_asset_check_evaluations() if not e.passed]
    assert any(e.check_name == "cd_values_present" for e in failed)


def test_clean_data_passes_all_checks(lab_env):
    generate_files(lab_env["drop"], START, days=1)
    defs = load_defs()
    assert run(defs, mes_keys(defs)).success
    result = run(defs, DAILY_KEYS, "2026-12-01")
    assert result.success
    evaluations = result.get_asset_check_evaluations()
    assert evaluations and all(e.passed for e in evaluations)


def test_check_definitions(lab_env):
    defs = load_defs()
    check_keys = {f"{c.asset_key.to_user_string()}:{c.name}" for c in defs.resolve_asset_graph().asset_check_keys}
    assert "bronze/cd_measurements:cd_values_present" in check_keys
    assert "bronze/mes_spec_limits:spec_limits_are_ordered" in check_keys
    assert "gold/lot_yield:yield_in_range" in check_keys
    blocking = [s for s in defs.resolve_assets_def(key("bronze/cd_measurements")).check_specs if s.blocking]
    assert blocking, "cd_values_present는 blocking check여야 합니다"


def test_gold_has_freshness_policy(lab_env):
    defs = load_defs()
    specs = {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}
    for k in GOLD_KEYS:
        assert specs[k].freshness_policy is not None, k
