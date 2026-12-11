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
    check_specs=[dg.AssetCheckSpec("cd_values_present", asset=["bronze", "cd_measurements"], blocking=True,
                                   description="cd_nm 컬럼에 빈 값이 없어야 한다")],
    **BRONZE,
)
def bronze_cd_measurements(context: dg.AssetExecutionContext, drop_zone: DropZone):
    day = context.partition_key
    files = drop_zone.files("cdsem", day)
    df = load_drop_files(files, parse_cd_file, empty_cd_frame, day)
    missing = int(df["cd_nm"].isna().sum())
    context.log.info(f"{day}: 파일 {len(files)}개, {len(df)}행, CD 결측 {missing}행")
    yield dg.Output(df, metadata={**table_metadata(df), "files": len(files)})
    yield dg.AssetCheckResult(check_name="cd_values_present", passed=missing == 0,
                              metadata={"missing_rows": missing})


@dg.asset(
    key=["bronze", "defects"],
    deps=[["source", "inspection_files"]],
    description="결함 검사 파일을 원본 그대로 적재한 Bronze 테이블",
    pool=lake_pool("bronze", "defects"),
    check_specs=[dg.AssetCheckSpec("defect_class_present", asset=["bronze", "defects"], blocking=True,
                                   description="defect_class 컬럼에 빈 값이 없어야 한다")],
    **BRONZE,
)
def bronze_defects(context: dg.AssetExecutionContext, drop_zone: DropZone):
    day = context.partition_key
    files = drop_zone.files("inspection", day)
    df = load_drop_files(files, parse_klarf_file, empty_klarf_frame, day)
    missing = int(df["defect_class"].isna().sum())
    yield dg.Output(df, metadata={**table_metadata(df), "files": len(files)})
    yield dg.AssetCheckResult(check_name="defect_class_present", passed=missing == 0,
                              metadata={"missing_rows": missing})
