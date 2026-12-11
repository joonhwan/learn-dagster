"""외부 시스템 연결(resource) 정의."""
from __future__ import annotations

from pathlib import Path

import dagster as dg
import pandas as pd
import psycopg

from fablab.lib.lake import catalog_properties_from_env, make_iceberg_io_manager


class MesDatabase(dg.ConfigurableResource):
    """가상 MES/측정 DB(Postgres)."""

    host: str
    port: int = 5432
    dbname: str
    user: str
    password: str

    def query(self, sql: str) -> pd.DataFrame:
        with psycopg.connect(host=self.host, port=self.port, dbname=self.dbname,
                             user=self.user, password=self.password) as conn:
            cur = conn.execute(sql)
            columns = [d.name for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=columns)


class DropZone(dg.ConfigurableResource):
    """장비가 측정 파일을 떨어뜨리는 폴더. 구조: <root>/<종류>/<장비>/<YYYY-MM-DD>/<파일>"""

    root: str

    def files(self, kind: str, day: str) -> list[Path]:
        return sorted(p for p in Path(self.root, kind).glob(f"*/{day}/*") if p.is_file())

    def all_files(self, kind: str = "*") -> list[Path]:
        return sorted(p for p in Path(self.root).glob(f"{kind}/*/*/*") if p.is_file())


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(
        resources={
            "mes": MesDatabase(
                host=dg.EnvVar("MES_HOST"),
                port=dg.EnvVar.int("MES_PORT"),
                dbname=dg.EnvVar("MES_DB"),
                user=dg.EnvVar("MES_USER"),
                password=dg.EnvVar("MES_PASSWORD"),
            ),
            "drop_zone": DropZone(root=dg.EnvVar("FABLAB_DROP_DIR")),
            "io_manager": make_iceberg_io_manager(catalog_properties_from_env()),
        }
    )
