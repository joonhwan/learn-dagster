"""측정 파일 파서 테스트 (starter부터 들어 있는 fablab.lib.parsers)."""
from datetime import date

import pandas as pd
from datagen import generate_files

from fablab.lib.parsers import CD_COLUMNS, KLARF_COLUMNS, empty_cd_frame, parse_cd_file, parse_klarf_file


def test_parse_cd_file_returns_one_row_per_site(tmp_path):
    paths = generate_files(tmp_path, date(2026, 12, 1), days=1)
    cd = next(p for p in paths if p.suffix == ".csv")
    df = parse_cd_file(cd)
    assert list(df.columns) == CD_COLUMNS
    assert len(df) == 9
    assert df["wafer_id"].iloc[0] == cd.stem.split("_W")[1]
    assert df["cd_nm"].between(20, 60).all()
    assert pd.api.types.is_datetime64_any_dtype(df["measured_at"])


def test_parse_cd_file_keeps_missing_value_as_nan(tmp_path):
    paths = generate_files(tmp_path, date(2026, 12, 1), days=1, anomalies=True)
    frames = [parse_cd_file(p) for p in paths if p.suffix == ".csv"]
    assert sum(int(f["cd_nm"].isna().sum()) for f in frames) == 1


def test_parse_klarf_file(tmp_path):
    paths = generate_files(tmp_path, date(2026, 12, 1), days=1)
    klarf = next(p for p in paths if p.suffix == ".klarf")
    df = parse_klarf_file(klarf)
    assert list(df.columns) == KLARF_COLUMNS
    n_lines = klarf.read_text().split("DefectList")[1].strip().splitlines()
    assert len(df) == len(n_lines) - 2  # ";" 와 "EndOfFile;" 줄 제외
    assert set(df["defect_class"]) <= {"PARTICLE", "SCRATCH", "PATTERN", "RESIDUE"}


def test_empty_cd_frame_has_schema():
    df = empty_cd_frame()
    assert list(df.columns) == CD_COLUMNS and len(df) == 0
    assert pd.api.types.is_float_dtype(df["cd_nm"])
