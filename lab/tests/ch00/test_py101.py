"""0장 Python 연습문제 채점. 작업 공간의 py101 폴더(또는 정답)를 검사한다."""
import time
from pathlib import Path

import pytest

from py101 import ex01_basics, ex02_header, ex03_decorator, ex04_with, ex05_yield, ex06_dataclass, ex07_kwargs


# ── ex01: 리스트, f-string, 컴프리헨션 ─────────────────────────────
def test_mean_cd_ignores_missing():
    assert ex01_basics.mean_cd([45.0, None, 47.0]) == pytest.approx(46.0)


def test_wafer_label_pads_wafer_number():
    assert ex01_basics.wafer_label("L2026120101", 3) == "L2026120101-W03"


def test_in_spec_flags():
    assert ex01_basics.in_spec_flags([41.9, 45.0, 48.0, 48.1], 42.0, 48.0) == [False, True, True, False]


# ── ex02: 문자열 다루기와 dict ───────────────────────────────────
def test_parse_header():
    lines = ["# TOOL=CDSEM-01", "# LOT = L1 ", "SITE,X_MM,Y_MM,CD_NM", "1,0,0,45.1"]
    assert ex02_header.parse_header(lines) == {"TOOL": "CDSEM-01", "LOT": "L1"}


# ── ex03: 데코레이터 ─────────────────────────────────────────────
def test_timed_keeps_result_and_name():
    @ex03_decorator.timed
    def slow_add(a, b):
        """두 수를 더한다."""
        time.sleep(0.01)
        return a + b

    assert slow_add(2, 3) == 5
    assert slow_add.__name__ == "slow_add"
    assert slow_add.__doc__ == "두 수를 더한다."
    assert slow_add.last_elapsed >= 0.01


def test_tagged_decorator_factory():
    @ex03_decorator.tagged(layer="silver", owner="team:fab-data")
    def build():
        return "ok"

    assert build() == "ok"
    assert build.tags == {"layer": "silver", "owner": "team:fab-data"}


# ── ex04: with 문(컨텍스트 매니저) ────────────────────────────────
def test_stopwatch_measures_block():
    with ex04_with.Stopwatch() as sw:
        time.sleep(0.01)
    assert sw.elapsed >= 0.01


def test_stopwatch_records_even_on_error():
    sw = ex04_with.Stopwatch()
    with pytest.raises(ValueError):
        with sw:
            raise ValueError("boom")
    assert sw.elapsed is not None


def test_count_data_lines(tmp_path: Path):
    p = tmp_path / "a.csv"
    p.write_text("# TOOL=X\nSITE,CD_NM\n1,45\n2,46\n\n", encoding="utf-8")
    assert ex04_with.count_data_lines(p) == 2


# ── ex05: yield(제너레이터) ───────────────────────────────────────
KLARF = ["ToolId INSP-01;", "DefectList", "1 10.0 -5.0 0.12 PARTICLE", "2 3.5 7.0 0.40 SCRATCH", ";", "EndOfFile;"]


def test_iter_defects_yields_tuples():
    rows = list(ex05_yield.iter_defects(KLARF))
    assert rows == [(1, 10.0, -5.0, 0.12, "PARTICLE"), (2, 3.5, 7.0, 0.40, "SCRATCH")]


def test_iter_defects_is_lazy():
    gen = ex05_yield.iter_defects(KLARF)
    assert next(gen) == (1, 10.0, -5.0, 0.12, "PARTICLE")


# ── ex06: dataclass ──────────────────────────────────────────────
def test_measurement_dataclass():
    m = ex06_dataclass.Measurement.from_row({"LOT": "L1", "WAFER": "03", "SITE": "5", "CD_NM": "45.2"})
    assert m == ex06_dataclass.Measurement(lot_id="L1", wafer=3, site=5, cd_nm=45.2)
    assert m.is_in_spec(42.0, 48.0)
    with pytest.raises(Exception):
        m.cd_nm = 1.0  # frozen=True라서 바꿀 수 없어야 한다


# ── ex07: 키워드 인자와 **kwargs ─────────────────────────────────
def test_asset_options_merges_defaults():
    opts = ex07_kwargs.asset_options("silver", owners=["team:fab-data"], description="정제")
    assert opts == {"group_name": "silver", "kinds": {"iceberg"}, "owners": ["team:fab-data"], "description": "정제"}


def test_asset_options_keyword_only():
    with pytest.raises(TypeError):
        ex07_kwargs.asset_options("silver", ["team:fab-data"])  # owners는 키워드로만 받아야 한다
