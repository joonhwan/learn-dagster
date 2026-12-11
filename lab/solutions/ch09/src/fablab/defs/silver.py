"""Silver: Bronze를 정제하고(타입, 중복, 결측) 기준 정보(스펙 한계)를 붙인다."""
import dagster as dg
import pandas as pd

from fablab.lib.lake import lake_pool
from fablab.lib.metadata import column_lineage, table_metadata
from fablab.partitions import daily_partitions

# 상류가 갱신되면 따라서 갱신하되, 상류의 blocking check가 실패했으면 기다린다.
FOLLOW_UPSTREAM = dg.AutomationCondition.eager() & dg.AutomationCondition.all_deps_blocking_checks_passed()

SILVER = dict(
    group_name="silver",
    partitions_def=daily_partitions,
    metadata={"partition_expr": "drop_date"},
    kinds={"iceberg", "pandas"},
    owners=["team:fab-data"],
    tags={"layer": "silver"},
    automation_condition=FOLLOW_UPSTREAM,
)

CD_COLUMNS = ["drop_date", "tool", "recipe", "lot_id", "wafer_id", "measured_at", "site",
              "x_mm", "y_mm", "cd_nm", "lsl_nm", "usl_nm", "in_spec", "source_file"]
DEFECT_COLUMNS = ["drop_date", "tool", "lot_id", "wafer_id", "inspected_at", "defect_id",
                  "x_um", "y_um", "size_um", "defect_class", "is_killer", "source_file"]
KILLER_SIZE_UM = 0.3


@dg.asset(
    key=["silver", "cd_measurements"],
    ins={
        "bronze_cd": dg.AssetIn(key=["bronze", "cd_measurements"]),
        "spec_limits": dg.AssetIn(key=["bronze", "mes_spec_limits"]),
    },
    pool=lake_pool("silver", "cd_measurements"),
    description="CD 측정값 정제: 결측 제거, 재측정(_rescan) 중복 제거, 스펙 한계와 합격 여부 추가",
    **SILVER,
)
def silver_cd_measurements(context: dg.AssetExecutionContext, bronze_cd: pd.DataFrame,
                           spec_limits: pd.DataFrame) -> pd.DataFrame:
    before = len(bronze_cd)
    df = bronze_cd.dropna(subset=["cd_nm"])
    dropped_missing = before - len(df)
    df = df.drop_duplicates(subset=["lot_id", "wafer_id", "site", "measured_at"])
    dropped_duplicates = before - dropped_missing - len(df)

    limits = spec_limits.rename(columns={"recipe_id": "recipe"})[["recipe", "lsl_nm", "usl_nm"]]
    df = df.merge(limits, on="recipe", how="left")
    df["in_spec"] = df["cd_nm"].between(df["lsl_nm"], df["usl_nm"]).astype(bool)
    out = df[CD_COLUMNS].reset_index(drop=True)

    context.add_output_metadata({
        **table_metadata(out),
        **column_lineage({
            "cd_nm": [("bronze/cd_measurements", "cd_nm")],
            "lsl_nm": [("bronze/mes_spec_limits", "lsl_nm")],
            "usl_nm": [("bronze/mes_spec_limits", "usl_nm")],
            "in_spec": [("bronze/cd_measurements", "cd_nm"), ("bronze/mes_spec_limits", "lsl_nm"),
                        ("bronze/mes_spec_limits", "usl_nm")],
        }),
        "dropped_missing": dropped_missing,
        "dropped_duplicates": dropped_duplicates,
    })
    return out


@dg.asset(
    key=["silver", "defects"],
    ins={"bronze_defects": dg.AssetIn(key=["bronze", "defects"])},
    pool=lake_pool("silver", "defects"),
    description="결함 정제: 중복 제거, 분류 표준화, 치명 결함(killer) 표시",
    **SILVER,
)
def silver_defects(context: dg.AssetExecutionContext, bronze_defects: pd.DataFrame) -> pd.DataFrame:
    df = bronze_defects.drop_duplicates(subset=["lot_id", "wafer_id", "defect_id"]).copy()
    df["defect_class"] = df["defect_class"].str.upper().str.strip()
    df["is_killer"] = (df["size_um"] >= KILLER_SIZE_UM).astype(bool)
    out = df[DEFECT_COLUMNS].reset_index(drop=True)
    context.add_output_metadata({
        **table_metadata(out),
        **column_lineage({"is_killer": [("bronze/defects", "size_um")]}),
    })
    return out
