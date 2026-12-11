"""첫 asset들: 측정 파일을 찾고, 읽고, 웨이퍼별로 요약한다.

    cd_files ──▶ cd_measurements ──┐
                                   ├──▶ wafer_overview
    defects ───────────────────────┘
"""
import os
from pathlib import Path

import dagster as dg
import pandas as pd

from fablab.lib.parsers import parse_cd_file, parse_klarf_file


def drop_dir() -> Path:
    # 3장에서 resource로 바꾸기 전까지는 환경 변수를 직접 읽는다.
    return Path(os.environ.get("FABLAB_DROP_DIR", "/lab/drop"))


@dg.asset(description="drop 폴더에 떨어진 CD-SEM 측정 파일 경로 목록")
def cd_files() -> list[str]:
    return sorted(str(p) for p in drop_dir().glob("cdsem/*/*/*.csv"))


@dg.asset(description="CD 측정 파일을 모두 읽어 합친 표")
def cd_measurements(cd_files: list[str]) -> pd.DataFrame:
    return pd.concat([parse_cd_file(p) for p in cd_files], ignore_index=True)


@dg.asset(description="결함 검사 파일을 모두 읽어 합친 표")
def defects() -> pd.DataFrame:
    files = sorted(drop_dir().glob("inspection/*/*/*.klarf"))
    return pd.concat([parse_klarf_file(p) for p in files], ignore_index=True)


@dg.asset(description="웨이퍼별 CD 평균과 결함 수")
def wafer_overview(cd_measurements: pd.DataFrame, defects: pd.DataFrame) -> pd.DataFrame:
    cd = cd_measurements.groupby(["lot_id", "wafer_id"], as_index=False).agg(cd_mean=("cd_nm", "mean"))
    counts = defects.groupby(["lot_id", "wafer_id"], as_index=False).agg(defect_count=("defect_id", "count"))
    return cd.merge(counts, on=["lot_id", "wafer_id"], how="left").fillna({"defect_count": 0})
