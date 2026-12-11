"""Iceberg 스모크 테스트: REST 카탈로그 + MinIO + dagster-iceberg + DuckDB 조합이 도는지 확인한다.

    docker compose exec dagster python /lab/scripts/smoke_iceberg.py
"""
import os

import dagster as dg
import pandas as pd
from dagster_iceberg.config import IcebergCatalogConfig
from dagster_iceberg.io_manager.pandas import PandasIcebergIOManager

PROPS = {
    "type": "rest",
    "uri": os.environ["FABLAB_CATALOG_URI"],
    "warehouse": os.environ["FABLAB_WAREHOUSE"],
    "s3.endpoint": os.environ["FABLAB_S3_ENDPOINT"],
    "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
    "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
    "s3.region": os.environ["AWS_REGION"],
    "s3.path-style-access": "true",
}
daily = dg.DailyPartitionsDefinition(start_date="2026-12-01")


@dg.asset(key_prefix="smoke", partitions_def=daily, metadata={"partition_expr": "day"})
def readings(context: dg.AssetExecutionContext) -> pd.DataFrame:
    day = context.partition_key
    return pd.DataFrame({"day": pd.to_datetime([day] * 3), "value": [1.0, 2.0, 3.0]})


@dg.asset(key_prefix="smoke", partitions_def=daily, metadata={"partition_expr": "day"}, ins={"readings": dg.AssetIn(key=["smoke", "readings"])})
def total(readings: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({"day": readings["day"].iloc[:1], "total": [readings["value"].sum()]})


def main() -> None:
    from pyiceberg.catalog import load_catalog

    # dagster-iceberg는 namespace를 만들어 주지 않으므로 먼저 만든다.
    load_catalog("lake", **PROPS).create_namespace_if_not_exists("smoke")
    io = PandasIcebergIOManager(name="lake", config=IcebergCatalogConfig(properties=PROPS), namespace="smoke")
    for day in ["2026-12-01", "2026-12-02", "2026-12-01"]:  # 마지막은 재실행
        res = dg.materialize([readings, total], resources={"io_manager": io}, partition_key=day)
        assert res.success

    cat = load_catalog("lake", **PROPS)
    df = cat.load_table("smoke.readings").scan().to_pandas()
    assert len(df) == 6, f"재실행 후 행 수가 6이어야 하는데 {len(df)}"
    print("pyiceberg rows:", len(df), "snapshots:", len(cat.load_table("smoke.readings").history()))

    import duckdb

    con = duckdb.connect()
    con.sql("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
    con.sql(f"""
        CREATE SECRET minio (TYPE s3, KEY_ID '{PROPS["s3.access-key-id"]}', SECRET '{PROPS["s3.secret-access-key"]}',
                             ENDPOINT '{PROPS["s3.endpoint"].removeprefix("http://")}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')
    """)
    con.sql(f"ATTACH '{PROPS['warehouse']}' AS lake (TYPE iceberg, ENDPOINT '{PROPS['uri']}', AUTHORIZATION_TYPE 'none')")
    n = con.execute("SELECT count(*) FROM lake.smoke.readings").fetchone()[0]
    print("duckdb rows:", n)
    assert n == 6

    for table in cat.list_tables("smoke"):  # 뒷정리
        cat.purge_table(table)
    cat.drop_namespace("smoke")
    print("SMOKE OK")


if __name__ == "__main__":
    main()
