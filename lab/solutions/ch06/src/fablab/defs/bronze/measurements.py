"""측정 파일을 원본 그대로 Bronze 테이블에 적재한다."""
from collections.abc import Callable
from pathlib import Path

import dagster as dg
import pandas as pd

from fablab.defs.resources import DropZone
from fablab.lib.metadata import table_metadata
from fablab.lib.parsers import empty_cd_frame, empty_klarf_frame, parse_cd_file, parse_klarf_file

BRONZE = dict(
    group_name="bronze",
    kinds={"iceberg", "pandas"},
    owners=["team:fab-data"],
    tags={"layer": "bronze"},
)


def load_drop_files(files: list[Path], parse: Callable[[Path], pd.DataFrame],
                    empty: Callable[[], pd.DataFrame]) -> pd.DataFrame:
    """파일들을 읽어 표 하나로 합치고, 적재 정보(drop_date, ingested_at) 컬럼을 붙인다.

    drop_date는 파일이 떨어진 폴더의 날짜(<종류>/<장비>/<YYYY-MM-DD>/<파일>)다.
    """
    frames = []
    for path in files:
        df = parse(path)
        df["drop_date"] = pd.Timestamp(path.parent.name)
        frames.append(df)
    df = pd.concat(frames, ignore_index=True) if frames else empty()
    df["drop_date"] = df.get("drop_date", pd.Series(index=df.index, dtype="datetime64[us]")).astype("datetime64[us]")
    df["ingested_at"] = pd.Series(pd.Timestamp.now().floor("s"), index=df.index, dtype="datetime64[us]")
    return df


@dg.asset(
    key=["bronze", "cd_measurements"],
    deps=[["source", "cdsem_files"]],
    description="CD-SEM 계측 파일을 원본 그대로 적재한 Bronze 테이블",
    **BRONZE,
)
def bronze_cd_measurements(context: dg.AssetExecutionContext, drop_zone: DropZone) -> pd.DataFrame:
    files = drop_zone.all_files("cdsem")
    df = load_drop_files(files, parse_cd_file, empty_cd_frame)
    context.log.info(f"파일 {len(files)}개, {len(df)}행")
    context.add_output_metadata({**table_metadata(df), "files": len(files)})
    return df


@dg.asset(
    key=["bronze", "defects"],
    deps=[["source", "inspection_files"]],
    description="결함 검사 파일을 원본 그대로 적재한 Bronze 테이블",
    **BRONZE,
)
def bronze_defects(context: dg.AssetExecutionContext, drop_zone: DropZone) -> pd.DataFrame:
    files = drop_zone.all_files("inspection")
    df = load_drop_files(files, parse_klarf_file, empty_klarf_frame)
    context.add_output_metadata({**table_metadata(df), "files": len(files)})
    return df
