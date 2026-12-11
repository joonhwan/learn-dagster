import os
from datetime import date
from pathlib import Path

import psycopg
import pytest

from datagen import generate_files, seed_mes

START = date(2026, 12, 1)


def _cd_files(paths):
    return [p for p in paths if p.suffix == ".csv"]


def _cd_values(path: Path) -> list[str]:
    lines = [l for l in path.read_text().splitlines() if l and not l.startswith("#")]
    return [l.split(",")[3] for l in lines[1:]]


def test_file_count_is_days_x_lots_x_wafers_x_kinds(tmp_path):
    paths = generate_files(tmp_path, START, days=2)
    assert len(paths) == 2 * 3 * 5 * 2
    assert len(_cd_files(paths)) == 30


def test_same_seed_gives_same_content(tmp_path):
    a = generate_files(tmp_path / "a", START, days=1, seed=7)
    b = generate_files(tmp_path / "b", START, days=1, seed=7)
    assert [p.relative_to(tmp_path / "a") for p in a] == [p.relative_to(tmp_path / "b") for p in b]
    assert all(x.read_text() == y.read_text() for x, y in zip(a, b))


def test_layout_and_cd_header(tmp_path):
    paths = generate_files(tmp_path, START, days=1)
    cd = _cd_files(paths)[0]
    rel = cd.relative_to(tmp_path).parts
    assert rel[0] == "cdsem" and rel[1] in {"CDSEM-01", "CDSEM-02"} and rel[2] == "2026-12-01"
    header = {l[2:].split("=")[0] for l in cd.read_text().splitlines() if l.startswith("# ")}
    assert {"TOOL", "RECIPE", "LOT", "WAFER", "MEASURED_AT"} <= header
    assert "SITE,X_MM,Y_MM,CD_NM" in cd.read_text()
    klarf = [p for p in paths if p.suffix == ".klarf"][0]
    text = klarf.read_text()
    assert "DefectList" in text and text.rstrip().endswith("EndOfFile;")


def test_no_missing_values_without_anomalies(tmp_path):
    paths = generate_files(tmp_path, START, days=3)
    assert all(v != "" for p in _cd_files(paths) for v in _cd_values(p))


def test_anomalies_inject_missing_out_of_spec_and_duplicate(tmp_path):
    paths = generate_files(tmp_path, START, days=1, anomalies=True)
    values = [v for p in _cd_files(paths) for v in _cd_values(p)]
    assert "" in values
    assert any(v and float(v) > 60 for v in values)  # 45nm 레시피 스펙(48) 크게 이탈
    assert any("_rescan" in p.name for p in paths)


@pytest.mark.skipif("MES_HOST" not in os.environ, reason="Postgres가 필요함(컨테이너 안에서 실행)")
def test_seed_mes_creates_tables():
    dsn = (f"host={os.environ['MES_HOST']} port={os.environ['MES_PORT']} dbname={os.environ['MES_DB']} "
           f"user={os.environ['MES_USER']} password={os.environ['MES_PASSWORD']}")
    seed_mes(dsn, START, days=2, schema="datagen_test")
    with psycopg.connect(dsn) as conn:
        n_lots = conn.execute("select count(*) from datagen_test.lots").fetchone()[0]
        n_wafers = conn.execute("select count(*) from datagen_test.wafers").fetchone()[0]
        n_spec = conn.execute("select count(*) from datagen_test.spec_limits").fetchone()[0]
        conn.execute("drop schema datagen_test cascade")
    assert n_lots == 2 * 3
    assert n_wafers == 2 * 3 * 25
    assert n_spec >= 2
