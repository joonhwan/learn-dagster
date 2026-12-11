"""MES의 lots 테이블을 원본 그대로 Bronze로 복사한다."""
import dagster as dg
import pandas as pd

from fablab.defs.resources import MesDatabase


@dg.asset(
    key=["bronze", "mes_lots"],
    description="MES lots 테이블의 Bronze 사본",
    kinds={"iceberg", "pandas"},
)
def bronze_mes_lots(context: dg.AssetExecutionContext, mes: MesDatabase) -> pd.DataFrame:
    df = mes.query("SELECT * FROM lots")
    context.log.info(f"lots: {len(df)}행")
    return df
