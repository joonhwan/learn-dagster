"""Dagster 바깥에 있는 원천 데이터를 external asset으로 등록한다.

Dagster가 직접 만들지 않는 데이터지만, 계보 그래프의 출발점으로 보이게 해서
"이 Gold 테이블은 어느 장비 파일, 어느 MES 테이블에서 왔나"를 끝까지 추적할 수 있게 한다.
"""
import dagster as dg

MES_TABLES = ["tools", "recipes", "spec_limits", "lots", "wafers"]

cdsem_files = dg.AssetSpec(
    key=["source", "cdsem_files"],
    description="CD-SEM 계측 장비가 drop/cdsem/<장비>/<날짜>/ 에 떨어뜨리는 CSV 파일",
    group_name="sources",
    kinds={"file"},
    owners=["team:equipment"],
    metadata={"path": "lab/drop/cdsem", "format": "# KEY=VALUE 헤더 + CSV 표"},
)

inspection_files = dg.AssetSpec(
    key=["source", "inspection_files"],
    description="결함 검사 장비가 drop/inspection/<장비>/<날짜>/ 에 떨어뜨리는 KLARF 비슷한 파일",
    group_name="sources",
    kinds={"file"},
    owners=["team:equipment"],
    metadata={"path": "lab/drop/inspection", "format": "KLARF(단순화)"},
)

mes_tables = [
    dg.AssetSpec(
        key=["source", "mes", table],
        description=f"MES DB의 {table} 테이블",
        group_name="sources",
        kinds={"postgres"},
        owners=["team:mes"],
    )
    for table in MES_TABLES
]
