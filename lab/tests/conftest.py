"""공통 테스트 설정.

- 테스트는 컨테이너 안에서 돈다: `bash /lab/scripts/test.sh chNN [--solution]`
- Iceberg는 임시 폴더의 SQLite 카탈로그를, MES는 별도 DB(mes_test)를 써서
  학생이 실습 중인 레이크하우스와 MES 데이터를 건드리지 않는다.
"""
from __future__ import annotations

import os
from datetime import date

import psycopg
import pytest

START = date(2026, 12, 1)
TEST_MES_DB = "mes_test"


def _dsn(db: str) -> str:
    e = os.environ
    return f"host={e['MES_HOST']} port={e['MES_PORT']} dbname={db} user={e['MES_USER']} password={e['MES_PASSWORD']}"


@pytest.fixture(scope="session")
def mes_test_db() -> str:
    """mes_test DB를 만들고 2026-12-01부터 3일치 MES 데이터를 채운다."""
    from datagen import seed_mes

    with psycopg.connect(_dsn("postgres"), autocommit=True) as conn:
        exists = conn.execute("select 1 from pg_database where datname = %s", (TEST_MES_DB,)).fetchone()
        if not exists:
            conn.execute(f"create database {TEST_MES_DB}")
    seed_mes(_dsn(TEST_MES_DB), START, days=3)
    return TEST_MES_DB


@pytest.fixture
def lab_env(tmp_path, monkeypatch, mes_test_db):
    """테스트용 환경 변수: 임시 drop 폴더, 임시 Iceberg 카탈로그, mes_test DB."""
    from pyiceberg.catalog import load_catalog

    drop = tmp_path / "drop"
    drop.mkdir()
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    monkeypatch.setenv("FABLAB_DROP_DIR", str(drop))
    monkeypatch.setenv("FABLAB_CATALOG_URI", f"sqlite:///{tmp_path}/catalog.db")
    monkeypatch.setenv("FABLAB_WAREHOUSE", f"file://{warehouse}")
    monkeypatch.setenv("MES_DB", mes_test_db)
    catalog = load_catalog("lake", type="sql", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{warehouse}")
    for ns in ("bronze", "silver", "gold"):
        catalog.create_namespace_if_not_exists(ns)
    return {"drop": drop, "catalog": catalog, "tmp": tmp_path}
