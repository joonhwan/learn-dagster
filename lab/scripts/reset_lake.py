"""레이크하우스를 비운다: bronze, silver, gold namespace의 테이블을 모두 지우고 namespace만 남긴다.

    docker compose exec dagster python /lab/scripts/reset_lake.py

실습 중 테이블 스키마가 꼬였거나, 처음부터 다시 적재해 보고 싶을 때 쓴다.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from init_lake import catalog  # noqa: E402  (init_lake가 namespace도 다시 만든다)

for ns in ("bronze", "silver", "gold"):
    for table in catalog.list_tables(ns):
        catalog.purge_table(table)
        print("삭제:", ".".join(table))
print("레이크하우스를 비웠습니다.")
