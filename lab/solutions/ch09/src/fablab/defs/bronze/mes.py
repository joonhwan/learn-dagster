"""MES 테이블을 원본 그대로 Bronze로 복사한다. 테이블 5개를 asset 하나(multi_asset)로 처리한다."""
import dagster as dg

from fablab.defs.resources import MesDatabase
from fablab.defs.sources import MES_TABLES
from fablab.lib.lake import lake_pool
from fablab.lib.metadata import table_metadata


def _bronze_out(table: str) -> dg.AssetOut:
    return dg.AssetOut(
        key=["bronze", f"mes_{table}"],
        description=f"MES {table} 테이블의 Bronze 사본",
        group_name="bronze",
        kinds={"iceberg", "pandas"},
        owners=["team:fab-data"],
        tags={"layer": "bronze"},
    )


# outs: 이 함수 하나가 만들어 내는 asset 5개
# internal_asset_deps: 각 asset이 어느 원천 테이블에서 왔는지(계보) 알려 준다
@dg.multi_asset(
    outs={f"mes_{t}": _bronze_out(t) for t in MES_TABLES},
    deps=[["source", "mes", t] for t in MES_TABLES],
    internal_asset_deps={f"mes_{t}": {dg.AssetKey(["source", "mes", t])} for t in MES_TABLES},
    pool=lake_pool("bronze", "mes"),
)
def bronze_mes_tables(context: dg.AssetExecutionContext, mes: MesDatabase):
    for table in MES_TABLES:
        df = mes.query(f"SELECT * FROM {table}")
        context.log.info(f"{table}: {len(df)}행")
        yield dg.Output(df, output_name=f"mes_{table}", metadata=table_metadata(df))
