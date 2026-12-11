"""가상 MES/측정 DB(Postgres)를 만든다."""
from __future__ import annotations

from datetime import date

import psycopg

from .model import CD_TOOLS, INSP_TOOLS, RECIPES, WAFERS_PER_LOT, plan_lots

DDL = """
DROP TABLE IF EXISTS {s}.wafers, {s}.lots, {s}.spec_limits, {s}.recipes, {s}.tools;
CREATE TABLE {s}.tools (tool_id text PRIMARY KEY, tool_type text NOT NULL, bay text NOT NULL);
CREATE TABLE {s}.recipes (recipe_id text PRIMARY KEY, layer text NOT NULL, target_cd_nm double precision NOT NULL);
CREATE TABLE {s}.spec_limits (recipe_id text PRIMARY KEY REFERENCES {s}.recipes,
                              lsl_nm double precision NOT NULL, usl_nm double precision NOT NULL);
CREATE TABLE {s}.lots (lot_id text PRIMARY KEY, product text NOT NULL, recipe_id text NOT NULL REFERENCES {s}.recipes,
                       start_at timestamp NOT NULL);
CREATE TABLE {s}.wafers (lot_id text NOT NULL REFERENCES {s}.lots, wafer_id text NOT NULL,
                         slot int NOT NULL, PRIMARY KEY (lot_id, wafer_id));
"""


def seed_mes(conn_str: str, start: date, days: int, seed: int = 42, schema: str = "public") -> None:
    """MES 테이블(tools, recipes, spec_limits, lots, wafers)을 지우고 다시 채운다."""
    plans = plan_lots(start, days, seed)
    with psycopg.connect(conn_str) as conn:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        conn.execute(DDL.format(s=schema))
        with conn.cursor() as cur:
            cur.executemany(f"INSERT INTO {schema}.tools VALUES (%s, %s, %s)",
                            [(t, "CDSEM", "BAY-A") for t in CD_TOOLS] + [(t, "INSPECTION", "BAY-B") for t in INSP_TOOLS])
            cur.executemany(f"INSERT INTO {schema}.recipes VALUES (%s, %s, %s)",
                            [(r.recipe_id, r.layer, r.target_cd_nm) for r in RECIPES])
            cur.executemany(f"INSERT INTO {schema}.spec_limits VALUES (%s, %s, %s)",
                            [(r.recipe_id, r.lsl_nm, r.usl_nm) for r in RECIPES])
            cur.executemany(f"INSERT INTO {schema}.lots VALUES (%s, %s, %s, %s)",
                            [(p.lot_id, p.product, p.recipe.recipe_id, p.start_at) for p in plans])
            cur.executemany(f"INSERT INTO {schema}.wafers VALUES (%s, %s, %s)",
                            [(p.lot_id, f"{w:02d}", w) for p in plans for w in range(1, WAFERS_PER_LOT + 1)])
