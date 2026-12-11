"""7장부터: 날짜 파티션, 빈 파티션, 재실행(멱등성), 테이블별 pool."""
from datetime import date

from datagen import generate_files
from helpers import DAILY_KEYS, key, load_defs, mes_keys, run, table

START = date(2026, 12, 1)
ROWS_PER_DAY = 3 * 5 * 9


def test_daily_partitions_on_every_layer(lab_env):
    defs = load_defs()
    for k in DAILY_KEYS:
        pd_ = defs.resolve_assets_def(key(k)).partitions_def
        assert pd_ is not None, f"{k}에 파티션이 없습니다"
        assert pd_.get_first_partition_key() == "2026-12-01"


def test_only_requested_day_is_loaded(lab_env):
    generate_files(lab_env["drop"], START, days=2)
    defs = load_defs()
    assert run(defs, ["bronze/cd_measurements"], "2026-12-02").success
    bronze = table(lab_env["catalog"], "bronze.cd_measurements")
    assert len(bronze) == ROWS_PER_DAY
    assert set(bronze["drop_date"].dt.strftime("%Y-%m-%d")) == {"2026-12-02"}


def test_empty_partition_writes_empty_frame(lab_env):
    generate_files(lab_env["drop"], START, days=1)
    defs = load_defs()
    assert run(defs, mes_keys(defs)).success
    result = run(defs, DAILY_KEYS, "2026-12-03")  # 파일이 없는 날
    assert result.success
    bronze = table(lab_env["catalog"], "bronze.cd_measurements")
    assert len(bronze) == 0 and "cd_nm" in bronze.columns


def test_rerun_partition_is_idempotent(lab_env):
    generate_files(lab_env["drop"], START, days=1)
    defs = load_defs()
    assert run(defs, mes_keys(defs)).success
    for _ in range(2):
        assert run(defs, DAILY_KEYS, "2026-12-01").success
    assert len(table(lab_env["catalog"], "bronze.cd_measurements")) == ROWS_PER_DAY
    assert len(table(lab_env["catalog"], "silver.cd_measurements")) == ROWS_PER_DAY


def test_each_table_has_its_own_pool(lab_env):
    defs = load_defs()
    pools = {}
    for k in DAILY_KEYS:
        assets_def = defs.resolve_assets_def(key(k))
        node = assets_def.node_def
        pools[k] = getattr(node, "pool", None)
    assert all(pools.values()), f"pool이 없는 asset: {[k for k, v in pools.items() if not v]}"
    assert len(set(pools.values())) == len(DAILY_KEYS), "테이블마다 서로 다른 pool이어야 합니다"
