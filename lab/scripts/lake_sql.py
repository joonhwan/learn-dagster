"""DuckDB로 레이크하우스(Iceberg)를 SQL로 조회한다.

    docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT * FROM lake.gold.lot_yield LIMIT 5"
    docker compose exec dagster python /lab/scripts/lake_sql.py          ← 인자 없이 실행하면 테이블 목록
"""
import os
import sys

import duckdb

con = duckdb.connect()
con.sql("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
con.sql(f"""
    CREATE SECRET lake_s3 (
        TYPE s3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}', SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
        ENDPOINT '{os.environ["FABLAB_S3_ENDPOINT"].removeprefix("http://")}',
        URL_STYLE 'path', USE_SSL false, REGION '{os.environ.get("AWS_REGION", "us-east-1")}'
    )
""")
con.sql(f"""
    ATTACH '{os.environ["FABLAB_WAREHOUSE"]}' AS lake
    (TYPE iceberg, ENDPOINT '{os.environ["FABLAB_CATALOG_URI"]}', AUTHORIZATION_TYPE 'none')
""")
query = sys.argv[1] if len(sys.argv) > 1 else (
    "SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = 'lake' ORDER BY 1, 2"
)
con.sql(query).show(max_rows=50, max_width=200)
