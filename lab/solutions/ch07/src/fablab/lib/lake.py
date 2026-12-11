"""레이크하우스(Iceberg) 연결 설정."""
from __future__ import annotations

import os

from dagster_iceberg.config import IcebergCatalogConfig
from dagster_iceberg.io_manager.pandas import PandasIcebergIOManager


def catalog_properties_from_env() -> dict[str, str]:
    """환경 변수로 Iceberg 카탈로그 접속 정보를 만든다.

    - FABLAB_CATALOG_URI가 http로 시작하면 REST 카탈로그(실습 환경)
    - 그 밖에는 SQL 카탈로그(테스트에서 쓰는 임시 SQLite)
    """
    uri = os.environ["FABLAB_CATALOG_URI"]
    if uri.startswith("http"):
        return {
            "type": "rest",
            "uri": uri,
            "warehouse": os.environ["FABLAB_WAREHOUSE"],
            "s3.endpoint": os.environ["FABLAB_S3_ENDPOINT"],
            "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
            "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "s3.region": os.environ.get("AWS_REGION", "us-east-1"),
            "s3.path-style-access": "true",
        }
    return {"type": "sql", "uri": uri, "warehouse": os.environ["FABLAB_WAREHOUSE"]}


def lake_pool(*key: str) -> str:
    """Iceberg 테이블 하나에 해당하는 concurrency pool 이름.

    Iceberg는 같은 테이블에 두 작업이 동시에 커밋하면 한쪽이 충돌(409)로 실패한다.
    테이블마다 pool을 하나씩 두고 dagster.yaml에서 pool당 동시 실행을 1로 묶으면,
    backfill처럼 여러 파티션을 한꺼번에 돌려도 같은 테이블 쓰기는 차례대로 진행된다.
    """
    return "lake__" + "__".join(key)


def make_iceberg_io_manager(properties: dict[str, str]) -> PandasIcebergIOManager:
    """asset이 돌려준 DataFrame을 Iceberg 테이블로 저장하는 IO manager.

    asset key가 ["bronze", "cd_measurements"]면 bronze namespace의 cd_measurements 테이블이 된다.
    namespace를 여기서 지정하면 key prefix보다 우선하므로 일부러 비워 둔다.
    """
    return PandasIcebergIOManager(
        name="lake",
        config=IcebergCatalogConfig(properties=properties),
    )
