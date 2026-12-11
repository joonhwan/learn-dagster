"""Gold: 현장에서 바로 보는 지표. 웨이퍼 품질, 로트 수율, 장비/레시피별 SPC."""
import math
from datetime import timedelta

import dagster as dg
import pandas as pd

from fablab.defs.silver import FOLLOW_UPSTREAM
from fablab.lib.lake import lake_pool
from fablab.lib.metadata import column_lineage, table_metadata
from fablab.partitions import daily_partitions

WAFER_AREA_CM2 = math.pi * 15.0**2  # 300mm 웨이퍼
MAX_KILLER_DEFECTS = 2

GOLD = dict(
    group_name="gold",
    partitions_def=daily_partitions,
    metadata={"partition_expr": "drop_date"},
    kinds={"iceberg", "pandas"},
    owners=["team:fab-data"],
    tags={"layer": "gold"},
    automation_condition=FOLLOW_UPSTREAM,
    # 하루에 한 번은 갱신돼야 한다. 24시간이 지나면 경고, 26시간이 지나면 실패로 본다.
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(hours=26),
                                                    warn_window=timedelta(hours=24)),
)

WAFER_QUALITY_TYPES = {"drop_date": "datetime64[us]", "lot_id": "string", "wafer_id": "string",
                       "recipe": "string", "cd_mean": "float64", "cd_std": "float64",
                       "sites_out_of_spec": "int64", "defect_count": "int64", "killer_defects": "int64",
                       "defect_density_cm2": "float64", "passed": "bool"}
LOT_YIELD_TYPES = {"drop_date": "datetime64[us]", "lot_id": "string", "product": "string",
                   "wafers_measured": "int64", "wafers_passed": "int64", "yield_pct": "float64"}
CD_SPC_TYPES = {"drop_date": "datetime64[us]", "tool": "string", "recipe": "string", "n": "int64",
                "cd_mean": "float64", "cd_std": "float64", "lsl_nm": "float64", "usl_nm": "float64",
                "cpk": "float64"}


def _typed(df: pd.DataFrame, types: dict[str, str]) -> pd.DataFrame:
    """행이 없는 날에도 스키마가 흔들리지 않도록 컬럼 순서와 타입을 고정한다."""
    if df.empty:
        return pd.DataFrame({c: pd.Series(dtype=t) for c, t in types.items()})
    return df[list(types)].astype(types).reset_index(drop=True)


@dg.asset(
    key=["gold", "wafer_quality"],
    ins={"cd": dg.AssetIn(key=["silver", "cd_measurements"]), "defects": dg.AssetIn(key=["silver", "defects"])},
    pool=lake_pool("gold", "wafer_quality"),
    description="웨이퍼별 CD 평균/산포, 스펙 이탈 사이트 수, 결함 수/밀도, 합격 여부",
    **GOLD,
)
def gold_wafer_quality(context: dg.AssetExecutionContext, cd: pd.DataFrame, defects: pd.DataFrame) -> pd.DataFrame:
    keys = ["drop_date", "lot_id", "wafer_id"]
    cd_stats = cd.groupby(keys + ["recipe"], as_index=False).agg(
        cd_mean=("cd_nm", "mean"),
        cd_std=("cd_nm", "std"),
        sites_out_of_spec=("in_spec", lambda s: int((~s.astype(bool)).sum())),
    )
    defect_stats = defects.groupby(["lot_id", "wafer_id"], as_index=False).agg(
        defect_count=("defect_id", "count"),
        killer_defects=("is_killer", "sum"),
    )
    df = cd_stats.merge(defect_stats, on=["lot_id", "wafer_id"], how="left")
    df[["defect_count", "killer_defects"]] = df[["defect_count", "killer_defects"]].fillna(0)
    df["defect_density_cm2"] = df["defect_count"] / WAFER_AREA_CM2
    df["passed"] = (df["sites_out_of_spec"] == 0) & (df["killer_defects"] <= MAX_KILLER_DEFECTS)
    out = _typed(df, WAFER_QUALITY_TYPES)
    context.add_output_metadata({
        **table_metadata(out),
        **column_lineage({
            "cd_mean": [("silver/cd_measurements", "cd_nm")],
            "sites_out_of_spec": [("silver/cd_measurements", "in_spec")],
            "killer_defects": [("silver/defects", "is_killer")],
            "passed": [("silver/cd_measurements", "in_spec"), ("silver/defects", "is_killer")],
        }),
    })
    return out


@dg.asset(
    key=["gold", "lot_yield"],
    ins={"wafers": dg.AssetIn(key=["gold", "wafer_quality"]), "lots": dg.AssetIn(key=["bronze", "mes_lots"])},
    pool=lake_pool("gold", "lot_yield"),
    description="로트별 측정 웨이퍼 수, 합격 웨이퍼 수, 인라인 수율(%)",
    check_specs=[dg.AssetCheckSpec("yield_in_range", asset=["gold", "lot_yield"],
                                   description="수율은 0~100% 사이여야 한다")],
    **GOLD,
)
def gold_lot_yield(context: dg.AssetExecutionContext, wafers: pd.DataFrame, lots: pd.DataFrame):
    df = wafers.groupby(["drop_date", "lot_id"], as_index=False).agg(
        wafers_measured=("wafer_id", "count"),
        wafers_passed=("passed", "sum"),
    )
    df["yield_pct"] = 100.0 * df["wafers_passed"] / df["wafers_measured"]
    df = df.merge(lots[["lot_id", "product"]], on="lot_id", how="left")
    out = _typed(df, LOT_YIELD_TYPES)
    yield dg.Output(out, metadata={
        **table_metadata(out),
        **column_lineage({"yield_pct": [("gold/wafer_quality", "passed")],
                          "product": [("bronze/mes_lots", "product")]}),
    })
    yield dg.AssetCheckResult(check_name="yield_in_range", passed=bool(out["yield_pct"].between(0, 100).all()))


@dg.asset(
    key=["gold", "cd_spc"],
    ins={"cd": dg.AssetIn(key=["silver", "cd_measurements"])},
    pool=lake_pool("gold", "cd_spc"),
    description="장비/레시피별 CD 공정 능력(SPC): 평균, 표준편차, Cpk",
    **GOLD,
)
def gold_cd_spc(context: dg.AssetExecutionContext, cd: pd.DataFrame) -> pd.DataFrame:
    df = cd.groupby(["drop_date", "tool", "recipe"], as_index=False).agg(
        n=("cd_nm", "count"),
        cd_mean=("cd_nm", "mean"),
        cd_std=("cd_nm", "std"),
        lsl_nm=("lsl_nm", "first"),
        usl_nm=("usl_nm", "first"),
    )
    # Cpk: 평균이 가까운 쪽 스펙 한계까지 표준편차 3개가 몇 번 들어가는지
    df["cpk"] = (pd.concat([df["usl_nm"] - df["cd_mean"], df["cd_mean"] - df["lsl_nm"]], axis=1).min(axis=1)
                 / (3 * df["cd_std"]))
    out = _typed(df, CD_SPC_TYPES)
    context.add_output_metadata({
        **table_metadata(out),
        **column_lineage({"cpk": [("silver/cd_measurements", "cd_nm"), ("silver/cd_measurements", "lsl_nm"),
                                  ("silver/cd_measurements", "usl_nm")]}),
    })
    return out
