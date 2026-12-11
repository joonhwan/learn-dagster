"""챕터 테스트가 함께 쓰는 도우미 함수."""
from __future__ import annotations

import dagster as dg

MES_KEYS = ["bronze/mes_tools", "bronze/mes_recipes", "bronze/mes_spec_limits", "bronze/mes_lots", "bronze/mes_wafers"]
BRONZE_FILE_KEYS = ["bronze/cd_measurements", "bronze/defects"]
SILVER_KEYS = ["silver/cd_measurements", "silver/defects"]
GOLD_KEYS = ["gold/wafer_quality", "gold/lot_yield", "gold/cd_spc"]
DAILY_KEYS = BRONZE_FILE_KEYS + SILVER_KEYS + GOLD_KEYS


def load_defs() -> dg.Definitions:
    """학생 프로젝트(또는 정답 스냅샷)의 Definitions를 불러온다. 환경 변수를 바꾼 뒤에 불러야 한다."""
    import importlib

    import fablab.definitions as module

    importlib.reload(module)
    defs = module.defs
    return defs if isinstance(defs, dg.Definitions) else defs()


def key(s: str) -> dg.AssetKey:
    return dg.AssetKey.from_user_string(s)


def run(defs: dg.Definitions, selection: list[str], partition: str | None = None,
        run_config: dict | None = None) -> dg.ExecuteInProcessResult:
    job = defs.resolve_implicit_global_asset_job_def()
    return job.execute_in_process(
        asset_selection=[key(s) for s in selection],
        partition_key=partition,
        run_config=run_config,
        instance=dg.DagsterInstance.ephemeral(),
        raise_on_error=False,
    )


def materialized(result: dg.ExecuteInProcessResult) -> set[str]:
    return {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()}


def metadata_of(result: dg.ExecuteInProcessResult, asset: str) -> dict:
    for e in result.get_asset_materialization_events():
        if e.asset_key == key(asset):
            return dict(e.materialization.metadata)
    raise KeyError(asset)


def partition_for(defs: dg.Definitions, day: str = "2026-12-01") -> str | None:
    """Bronze가 파티션돼 있으면(7장 이후) 날짜 파티션 키를, 아니면 None을 돌려준다."""
    assets_def = defs.resolve_assets_def(key("bronze/cd_measurements"))
    return day if assets_def.partitions_def is not None else None


def mes_keys(defs: dg.Definitions) -> list[str]:
    return sorted(k.to_user_string() for k in defs.resolve_all_asset_keys()
                  if k.to_user_string().startswith("bronze/mes_"))


def table(catalog, name: str):
    return catalog.load_table(name).scan().to_pandas()
