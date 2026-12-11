"""측정 파일 수집기 Component.

장비 종류가 늘어날 때마다 Python으로 asset을 새로 짜는 대신, defs.yaml 한 장으로
"이 폴더의 파일을 이 파서로 읽어서 이 Bronze 테이블에 적재하라"고 선언하게 만든다.

    # defs/bronze/cdsem/defs.yaml
    type: fablab.components.measurement_ingest.MeasurementFileIngest
    attributes:
      asset_key: bronze/cd_measurements
      folder: cdsem
      parser: cdsem
      source_key: source/cdsem_files
      required_column: cd_nm
      check_name: cd_values_present
"""

from typing import Literal

import dagster as dg
import pandas as pd

from fablab.defs.resources import DropZone
from fablab.lib.lake import lake_pool
from fablab.lib.metadata import table_metadata
from fablab.lib.parsers import empty_cd_frame, empty_klarf_frame, parse_cd_file, parse_klarf_file
from fablab.partitions import daily_partitions

PARSERS = {
    "cdsem": (parse_cd_file, empty_cd_frame),
    "klarf": (parse_klarf_file, empty_klarf_frame),
}


class MeasurementFileIngest(dg.Component, dg.Model, dg.Resolvable):
    """drop 폴더의 측정 파일을 날짜 파티션 단위로 읽어 Bronze Iceberg 테이블에 적재한다."""

    asset_key: str
    folder: str
    parser: Literal["cdsem", "klarf"]
    source_key: str
    required_column: str
    check_name: str
    description: str = ""

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        parse, empty = PARSERS[self.parser]
        key = dg.AssetKey.from_user_string(self.asset_key)
        folder, column, check_name = self.folder, self.required_column, self.check_name

        @dg.asset(
            key=key,
            deps=[dg.AssetKey.from_user_string(self.source_key)],
            description=self.description or f"drop/{folder}의 측정 파일을 원본 그대로 적재한 Bronze 테이블",
            group_name="bronze",
            partitions_def=daily_partitions,
            metadata={"partition_expr": "drop_date"},
            kinds={"iceberg", "pandas"},
            owners=["team:fab-data"],
            tags={"layer": "bronze"},
            pool=lake_pool(*key.path),
            check_specs=[dg.AssetCheckSpec(check_name, asset=key, blocking=True,
                                           description=f"{column} 컬럼에 빈 값이 없어야 한다")],
        )
        def _ingest(context: dg.AssetExecutionContext, drop_zone: DropZone):
            day = context.partition_key
            files = drop_zone.files(folder, day)
            frames = [parse(p) for p in files]
            df = pd.concat(frames, ignore_index=True) if frames else empty()
            df["drop_date"] = pd.Series(pd.Timestamp(day), index=df.index, dtype="datetime64[us]")
            df["ingested_at"] = pd.Series(pd.Timestamp.now().floor("s"), index=df.index, dtype="datetime64[us]")
            missing = int(df[column].isna().sum())
            context.log.info(f"{day}: 파일 {len(files)}개, {len(df)}행, {column} 결측 {missing}행")
            yield dg.Output(df, metadata={**table_metadata(df), "files": len(files)})
            yield dg.AssetCheckResult(check_name=check_name, passed=missing == 0,
                                      metadata={"missing_rows": missing})

        return dg.Definitions(assets=[_ingest])
