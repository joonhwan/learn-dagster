"""계보(lineage)와 카탈로그에 보여 줄 메타데이터 도우미."""
from __future__ import annotations

import dagster as dg
import pandas as pd


def table_metadata(df: pd.DataFrame) -> dict:
    """표의 스키마와 행 수. Dagster UI의 asset 페이지에 그대로 보인다."""
    return {
        "dagster/column_schema": dg.TableSchema(
            columns=[dg.TableColumn(name=str(c), type=str(t)) for c, t in df.dtypes.items()]
        ),
        "dagster/row_count": len(df),
    }


def column_lineage(deps: dict[str, list[tuple[str, str]]]) -> dict:
    """컬럼 단위 계보. {"내 컬럼": [("상류 asset key", "상류 컬럼"), ...]} 모양으로 적는다."""
    return {
        "dagster/column_lineage": dg.TableColumnLineage(
            deps_by_column={
                column: [dg.TableColumnDep(asset_key=dg.AssetKey.from_user_string(a), column_name=c) for a, c in ups]
                for column, ups in deps.items()
            }
        )
    }
