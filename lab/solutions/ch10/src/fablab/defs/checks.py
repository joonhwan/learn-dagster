"""asset과 따로 정의하는 데이터 품질 체크."""
import dagster as dg
import pandas as pd


@dg.asset_check(asset=dg.AssetKey(["bronze", "mes_spec_limits"]),
                description="모든 레시피의 하한(LSL)이 상한(USL)보다 작아야 한다")
def spec_limits_are_ordered(mes_spec_limits: pd.DataFrame) -> dg.AssetCheckResult:
    bad = mes_spec_limits[mes_spec_limits["lsl_nm"] >= mes_spec_limits["usl_nm"]]
    return dg.AssetCheckResult(passed=bad.empty, metadata={"bad_recipes": bad["recipe_id"].tolist()})


# 이전 실행과 비교해 컬럼이 사라지거나 타입이 바뀌면 알려 주는 체크
schema_change_checks = dg.build_column_schema_change_checks(
    assets=[dg.AssetKey(["silver", "cd_measurements"]), dg.AssetKey(["silver", "defects"])]
)
