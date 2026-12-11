-- mes: 가상 MES/측정 DB (원천 데이터)
-- dagster: Dagster 실행 기록 저장소
-- dagster_prod: 11장 운영형 배포용 Dagster 저장소
-- lakekeeper: Iceberg REST 카탈로그(Lakekeeper)의 저장소
CREATE DATABASE mes;
CREATE DATABASE dagster;
CREATE DATABASE lakekeeper;
CREATE DATABASE dagster_prod;
