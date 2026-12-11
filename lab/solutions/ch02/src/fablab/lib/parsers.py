"""장비 측정 파일 파서.

장비가 떨어뜨리는 파일은 "그냥 CSV"가 아닌 경우가 많다. 여기서는 두 가지 형식을 읽어
pandas DataFrame(표)으로 바꾼다. Dagster와 상관없는 순수 Python 코드라서 따로 테스트하기 쉽다.
"""
from __future__ import annotations

import io
from pathlib import Path

import pandas as pd

CD_COLUMNS = ["tool", "recipe", "lot_id", "wafer_id", "measured_at",
              "site", "x_mm", "y_mm", "cd_nm", "source_file"]
KLARF_COLUMNS = ["tool", "lot_id", "wafer_id", "inspected_at", "defect_id",
                 "x_um", "y_um", "size_um", "defect_class", "source_file"]

_CD_DTYPES = {"tool": "string", "recipe": "string", "lot_id": "string", "wafer_id": "string",
              "measured_at": "datetime64[us]", "site": "int64", "x_mm": "float64", "y_mm": "float64",
              "cd_nm": "float64", "source_file": "string"}
_KLARF_DTYPES = {"tool": "string", "lot_id": "string", "wafer_id": "string",
                 "inspected_at": "datetime64[us]", "defect_id": "int64", "x_um": "float64",
                 "y_um": "float64", "size_um": "float64", "defect_class": "string", "source_file": "string"}


def empty_cd_frame() -> pd.DataFrame:
    """행은 없지만 컬럼과 타입은 갖춘 CD 표. 파일이 없는 날에도 같은 스키마를 쓰려고 둔다."""
    return pd.DataFrame({c: pd.Series(dtype=t) for c, t in _CD_DTYPES.items()})


def empty_klarf_frame() -> pd.DataFrame:
    return pd.DataFrame({c: pd.Series(dtype=t) for c, t in _KLARF_DTYPES.items()})


def parse_cd_file(path: str | Path) -> pd.DataFrame:
    """CD-SEM 계측 파일 하나를 읽는다.

    파일 모양:
        # TOOL=CDSEM-01        ← 헤더: "# 키=값"
        # LOT=L2026120101
        ...
        SITE,X_MM,Y_MM,CD_NM  ← 여기부터 CSV 표
        1,0.0,0.0,45.12
    """
    path = Path(path)
    text = path.read_text(encoding="utf-8")
    header: dict[str, str] = {}
    table_lines: list[str] = []
    for line in text.splitlines():
        if line.startswith("# "):
            key, value = line[2:].split("=", 1)
            header[key.strip()] = value.strip()
        elif line.strip():
            table_lines.append(line)

    table = pd.read_csv(io.StringIO("\n".join(table_lines)))
    df = pd.DataFrame({
        "tool": header["TOOL"],
        "recipe": header["RECIPE"],
        "lot_id": header["LOT"],
        "wafer_id": header["WAFER"],
        "measured_at": pd.Timestamp(header["MEASURED_AT"]),
        "site": table["SITE"],
        "x_mm": table["X_MM"],
        "y_mm": table["Y_MM"],
        "cd_nm": table["CD_NM"],
        "source_file": str(path),
    })
    return df.astype(_CD_DTYPES)[CD_COLUMNS]


def parse_klarf_file(path: str | Path) -> pd.DataFrame:
    """KLARF를 단순화한 결함 검사 파일 하나를 읽는다.

    파일 모양:
        ToolId INSP-01;
        LotId L2026120101;
        WaferId 03;
        ResultTimestamp 2026-12-01 07:30:00;
        DefectList
        1 1234.5 -2345.6 0.12 PARTICLE   ← DEFECTID XREL YREL SIZE_UM CLASS
        ;
        EndOfFile;
    """
    path = Path(path)
    info: dict[str, str] = {}
    rows: list[list[str]] = []
    in_list = False
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line == "DefectList":
            in_list = True
        elif in_list:
            if line.startswith(";") or line.startswith("EndOfFile"):
                in_list = False
            elif line:
                rows.append(line.split())
        elif line.endswith(";") and " " in line:
            key, value = line[:-1].split(" ", 1)
            info[key] = value.strip()

    if not rows:
        return empty_klarf_frame()
    df = pd.DataFrame(rows, columns=["defect_id", "x_um", "y_um", "size_um", "defect_class"])
    df["tool"] = info["ToolId"]
    df["lot_id"] = info["LotId"]
    df["wafer_id"] = info["WaferId"]
    df["inspected_at"] = pd.Timestamp(info["ResultTimestamp"])
    df["source_file"] = str(path)
    return df.astype(_KLARF_DTYPES)[KLARF_COLUMNS]
