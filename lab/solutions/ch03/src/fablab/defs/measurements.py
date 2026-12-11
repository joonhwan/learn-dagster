"""측정 파일과 MES 데이터를 읽는 asset들 (resource와 config 사용)."""
import dagster as dg
import pandas as pd

from fablab.defs.resources import DropZone, MesDatabase
from fablab.lib.parsers import parse_cd_file, parse_klarf_file


class MeasurementFilter(dg.Config):
    """실행할 때 고를 수 있는 값. 비워 두면 전체 파일을 읽는다."""

    tool: str | None = None  # 예: "CDSEM-01"
    day: str | None = None  # 예: "2026-12-01"


@dg.asset(description="drop 폴더에 떨어진 CD-SEM 측정 파일 경로 목록")
def cd_files(config: MeasurementFilter, drop_zone: DropZone) -> list[str]:
    files = drop_zone.all_files("cdsem")
    if config.tool:
        files = [p for p in files if p.parent.parent.name == config.tool]
    if config.day:
        files = [p for p in files if p.parent.name == config.day]
    return [str(p) for p in files]


@dg.asset(description="CD 측정 파일을 모두 읽어 합친 표")
def cd_measurements(cd_files: list[str]) -> pd.DataFrame:
    return pd.concat([parse_cd_file(p) for p in cd_files], ignore_index=True)


@dg.asset(description="결함 검사 파일을 모두 읽어 합친 표")
def defects(drop_zone: DropZone) -> pd.DataFrame:
    return pd.concat([parse_klarf_file(p) for p in drop_zone.all_files("inspection")], ignore_index=True)


@dg.asset(description="MES DB의 로트 정보")
def mes_lots(mes: MesDatabase) -> pd.DataFrame:
    return mes.query("SELECT lot_id, product, recipe_id FROM lots")


@dg.asset(description="웨이퍼별 CD 평균과 결함 수, 제품명")
def wafer_overview(cd_measurements: pd.DataFrame, defects: pd.DataFrame, mes_lots: pd.DataFrame) -> pd.DataFrame:
    cd = cd_measurements.groupby(["lot_id", "wafer_id"], as_index=False).agg(cd_mean=("cd_nm", "mean"))
    counts = defects.groupby(["lot_id", "wafer_id"], as_index=False).agg(defect_count=("defect_id", "count"))
    overview = cd.merge(counts, on=["lot_id", "wafer_id"], how="left").fillna({"defect_count": 0})
    return overview.merge(mes_lots[["lot_id", "product"]], on="lot_id", how="left")
