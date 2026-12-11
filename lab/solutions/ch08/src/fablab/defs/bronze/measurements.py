"""측정 파일을 원본 그대로 Bronze 테이블에 적재한다 (drop 날짜별 파티션)."""
from collections.abc import Callable
from pathlib import Path

import dagster as dg
import pandas as pd

from fablab.defs.resources import DropZone
from fablab.lib.lake import lake_pool
from fablab.lib.metadata import table_metadata
from fablab.lib.parsers import empty_cd_frame, empty_klarf_frame, parse_cd_file, parse_klarf_file
from fablab.partitions import daily_partitions

BRONZE = dict(
    group_name="bronze",
    partitions_def=daily_partitions,
    metadata={"partition_expr": "drop_date"},
    kinds={"iceberg", "pandas"},
    owners=["team:fab-data"],
    tags={"layer": "bronze"},
)


def load_drop_files(files: list[Path], parse: Callable[[Path], pd.DataFrame],
                    empty: Callable[[], pd.DataFrame], day: str) -> pd.DataFrame:
    """파일들을 읽어 표 하나로 합치고, 적재 정보(drop_date, ingested_at) 컬럼을 붙인다."""
    frames = [parse(p) for p in files]
    df = pd.concat(frames, ignore_index=True) if frames else empty()
    df["drop_date"] = pd.Series(pd.Timestamp(day), index=df.index, dtype="datetime64[us]")
    df["ingested_at"] = pd.Series(pd.Timestamp.now().floor("s"), index=df.index, dtype="datetime64[us]")
    return df


@dg.asset(
    key=["bronze", "cd_measurements"],
    deps=[["source", "cdsem_files"]],
    description="CD-SEM 계측 파일을 원본 그대로 적재한 Bronze 테이블",
    pool=lake_pool("bronze", "cd_measurements"),
    **BRONZE,
)
def bronze_cd_measurements(context: dg.AssetExecutionContext, drop_zone: DropZone) -> pd.DataFrame:
    day = context.partition_key
    files = drop_zone.files("cdsem", day)
    df = load_drop_files(files, parse_cd_file, empty_cd_frame, day)
    context.log.info(f"{day}: 파일 {len(files)}개, {len(df)}행")
    context.add_output_metadata({**table_metadata(df), "files": len(files)})
    return df


@dg.asset(
    key=["bronze", "defects"],
    deps=[["source", "inspection_files"]],
    description="결함 검사 파일을 원본 그대로 적재한 Bronze 테이블",
    pool=lake_pool("bronze", "defects"),
    **BRONZE,
)
def bronze_defects(context: dg.AssetExecutionContext, drop_zone: DropZone) -> pd.DataFrame:
    day = context.partition_key
    files = drop_zone.files("inspection", day)
    df = load_drop_files(files, parse_klarf_file, empty_klarf_frame, day)
    context.add_output_metadata({**table_metadata(df), "files": len(files)})
    return df
