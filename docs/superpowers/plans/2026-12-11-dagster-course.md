# Dagster 학습 코스 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
> 이 계획은 사용자 지시에 따라 **native(이 세션에서 직접) 실행**하고, 중간 확인 없이 끝까지 진행한다. 설계 문서 6.7의 "0~2장 파일럿 검토" 단계는 사용자가 "한 번에 완성"을 요청해서 생략한다.

**Goal:** 반도체 측정 데이터 → Iceberg 메달리온 레이크하우스를 소재로, 책(마크다운)·HTML 슬라이드·Docker Lab을 갖춘 12챕터(0~11) Dagster 학습 코스를 만든다.

**Architecture:** `lab/`의 Docker Compose(MinIO + Iceberg REST 카탈로그 + Postgres + Dagster)가 실습 환경이다. 최종 파이프라인(`lab/solutions/ch10`)을 먼저 완성한 뒤 거꾸로 잘라 챕터별 스냅샷을 만들고, 그 스냅샷을 기준으로 책·슬라이드·실습 지시서를 쓴다.

**Tech Stack:** Dagster 1.13.33, dg CLI, Python 3.13, dagster-iceberg(pandas IO manager), pyiceberg, pandas, psycopg, DuckDB, MinIO, apache/iceberg-rest-fixture, Postgres 17, reveal.js 5, mermaid 11, MkDocs Material.

**Spec:** `docs/superpowers/specs/2026-12-11-dagster-course-design.md`

## Global Constraints

- Dagster `1.13.33` 고정(`create-dagster`가 만든 값). 컨테이너 Python 3.13.
- 패키지명 `fablab`, 구조는 `src/fablab/definitions.py` + `src/fablab/defs/` (`load_from_defs_folder`), 커스텀 Component는 `fablab.components.*`.
- 책·슬라이드·지시서 본문은 자연스러운 기술 한국어(전역 CLAUDE.md 규칙). 코드·식별자·CLI는 원문.
- 오래된 API 금지: `dagster dev` 대신 `dg dev`, 레거시 `FreshnessPolicy`/`@op` 중심 설명 금지.
- 컨테이너 가상환경은 `/opt/venv`(`UV_PROJECT_ENVIRONMENT`, `VIRTUAL_ENV`). 호스트 `.venv`는 학생이 직접 만든다(스크립트 자동 생성 금지).
- 모든 셸 스크립트와 컨테이너가 읽는 파일은 LF. `.gitattributes`로 강제.
- open-platform 코드는 복사 금지(링크만). Spark는 실습 없음, 11장 책에 "규모가 커지면: Spark, Pipes로 확장하기" 절만.
- `lab/workspace/`는 git 제외.

## Review Focus

1. **Windows CRLF**: `core.autocrlf=true` 환경에서 clone해도 `*.sh`, `Dockerfile`, `*.yaml`이 LF여야 컨테이너가 뜬다 → Task 1의 `.gitattributes` + Task 2에서 `file` 검사.
2. **빈 파티션**: 측정 파일이 없는 날짜 파티션을 materialize하면 실패 대신 빈 테이블(스키마 유지)이 써져야 한다 → Task 4 `test_empty_partition_writes_empty_frame`.
3. **workspace가 비어 있을 때**: `docker compose up` 시 `dagster` 서비스가 죽지 않고 "먼저 `scripts/start.sh` 실행" 안내를 출력해야 한다 → Task 2 엔트리포인트 검증.
4. **같은 날짜를 다시 실행(재적재)**: 파티션 재실행 시 행이 중복되지 않아야 한다(overwrite) → Task 4 `test_rerun_partition_is_idempotent`.
5. **이상 데이터**: 스펙 이탈·CD 결측이 섞이면 blocking check가 Silver 진입을 막아야 한다 → Task 4 `test_blocking_check_stops_silver`.

---

### Task 1: 저장소 골격

**Files:**
- Create: `.gitattributes`, `.gitignore`, `README.md`(코스 안내, 시작 방법 — 내용은 Task 9에서 채움), `mkdocs.yml`, `requirements-docs.txt`

- [ ] `.gitattributes`: `* text=auto eol=lf`, `*.png binary`, `*.svg text eol=lf`.
- [ ] `.gitignore`: `lab/workspace/`, `lab/drop/*` (`.gitkeep` 제외), `lab/.backup/`, `site/`, `.venv/`, `__pycache__/`, `.pytest_cache/`.
- [ ] `mkdocs.yml`: `docs_dir: book`, Material 테마, `pymdownx.superfences` mermaid custom fence, 한국어 검색.
- [ ] Commit.

### Task 2: 실습 환경 + Iceberg 스모크 테스트

**Files:**
- Create: `lab/compose.yaml`, `lab/.env`, `lab/docker/dagster/Dockerfile`, `lab/docker/dagster/entrypoint.sh`, `lab/docker/dagster/dagster.yaml`, `lab/docker/postgres/init/00-databases.sql`, `lab/scripts/start.sh`, `lab/scripts/smoke_iceberg.py`, `lab/drop/.gitkeep`

**Interfaces:**
- Produces: 서비스명 `minio`(9000/9001), `iceberg-rest`(8181), `postgres`(5432, DB `mes`·`dagster`), `dagster`(3000). 환경 변수 `FABLAB_CATALOG_URI=http://iceberg-rest:8181`, `FABLAB_WAREHOUSE=s3://warehouse/`, `FABLAB_S3_ENDPOINT=http://minio:9000`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION=us-east-1`, `MES_HOST/MES_PORT/MES_DB/MES_USER/MES_PASSWORD`, `FABLAB_DROP_DIR=/lab/drop`, `DAGSTER_HOME=/opt/dagster/home`.
- 마운트: `./` → `/lab`. 작업 디렉터리 `/lab/workspace`.

- [ ] Dockerfile: `python:3.13-slim` + uv, `/opt/venv`에 코스 의존성 전부 설치(dagster==1.13.33, dagster-webserver, dagster-dg-cli, dagster-postgres, dagster-iceberg[pandas], pyiceberg[s3fs,pyarrow], pandas, psycopg[binary], duckdb, pytest, debugpy).
- [ ] entrypoint: `/lab/workspace/pyproject.toml` 없으면 안내 출력 후 `sleep infinity`; 있으면 `uv pip install -e /lab/workspace --no-deps` 후 `dg dev --host 0.0.0.0 --port 3000`.
- [ ] iceberg-rest: S3FileIO + MinIO path-style, 카탈로그 DB는 볼륨의 sqlite 파일(재시작해도 유지). minio 버킷 `warehouse` 자동 생성(`minio/mc` 1회성 서비스).
- [ ] `smoke_iceberg.py`: PandasIcebergIOManager로 daily 파티션 테이블 2개 파티션 쓰기 → 읽기 → 같은 파티션 재실행 후 행 수 불변 → DuckDB로 REST 카탈로그 ATTACH 조회. 
- [ ] Run: `docker compose up -d --build` 후 `docker compose exec dagster python /lab/scripts/smoke_iceberg.py` → `SMOKE OK`. 실패 시 설계 7절 대안 적용 후 기록.
- [ ] Run: `docker compose restart iceberg-rest` 후 스모크 재실행 → 테이블 유지 확인.
- [ ] Commit.

### Task 3: 가상 팹 데이터 생성기

**Files:**
- Create: `lab/datagen/datagen/{__init__,__main__,model,files,mes,drip}.py`, `lab/datagen/tests/test_datagen.py`

**Interfaces:**
- Produces (Python API, Task 4 테스트가 씀):
  - `generate_files(out_dir: Path, start: date, days: int, seed: int = 42, anomalies: bool = False) -> list[Path]`
  - `seed_mes(conn_str: str, start: date, days: int, seed: int = 42) -> None` (테이블 `tools, recipes, spec_limits, lots, wafers` 재생성)
  - CLI: `python -m datagen generate|seed-mes|drip|reset` (`--start 2026-12-01 --days 7 --seed 42 --anomalies`, drip은 `--interval 초`로 staging에서 drop으로 한 개씩 이동)
- 파일 규칙: `drop/cdsem/<TOOL>/<YYYY-MM-DD>/<LOT>_W<NN>.csv`, `drop/inspection/<TOOL>/<YYYY-MM-DD>/<LOT>_W<NN>.klarf`. 장비 `CDSEM-01, CDSEM-02, INSP-01, INSP-02`. 하루 로트 3개, 로트당 측정 웨이퍼 5장, 웨이퍼당 CD 9사이트.
- CD 파일: `# KEY=VALUE` 헤더(TOOL, RECIPE, LOT, WAFER, MEASURED_AT) + `SITE,X_MM,Y_MM,CD_NM` 표.
- KLARF 비슷한 파일: `ToolId/LotId/WaferId/ResultTimestamp` 줄, `DefectList` 이후 `DEFECTID XREL YREL SIZE_UM CLASS` 줄들, `EndOfFile;`.
- anomalies: CD 결측(빈 값), 스펙 이탈 값, 중복 파일(같은 내용 다른 이름), 날짜 폴더와 다른 MEASURED_AT(늦게 도착).

- [ ] 테스트 먼저: 같은 seed → 같은 파일 내용, 파일 개수 `days*2툴*3로트*5웨이퍼`, anomalies=False면 결측 0, True면 결측 ≥1.
- [ ] 구현 후 컨테이너에서 `pytest /lab/datagen/tests` PASS. Commit.

### Task 4: 최종 파이프라인 (`lab/solutions/ch10`)

**Files:**
- Create: `lab/starter/` (create-dagster 결과 + `src/fablab/lib/parsers.py` + `defs/hello.py` 샘플 asset), `lab/solutions/ch10/src/fablab/**`, `lab/tests/conftest.py`, `lab/tests/helpers.py`

**Interfaces (최종 asset key와 모듈):**
- `fablab.lib.parsers`: `parse_cd_file(path) -> pd.DataFrame`(컬럼 `tool, recipe, lot_id, wafer_id, measured_at, site, x_mm, y_mm, cd_nm, source_file`), `parse_klarf_file(path) -> pd.DataFrame`(컬럼 `tool, lot_id, wafer_id, inspected_at, defect_id, x_um, y_um, size_um, defect_class, source_file`).
- `fablab.lib.metadata.table_metadata(df) -> dict` (`dagster/column_schema`, `dagster/row_count`).
- resources(`defs/resources.py`): `MesDatabase(ConfigurableResource)` with `query(sql: str) -> pd.DataFrame`; `DropZone(ConfigurableResource)` with `root: str`, `files(kind: str, day: str) -> list[Path]`; `io_manager` = `PandasIcebergIOManager`(REST 카탈로그). 팩토리 `make_iceberg_io_manager(properties: dict)`.
- 파티션: `daily = DailyPartitionsDefinition(start_date="2026-12-01")` in `defs/partitions.py`.
- assets: `source/*` external AssetSpec(장비 파일 2종, MES 테이블 5종) · `bronze/cd_measurements`, `bronze/defects`(daily, `partition_expr`) · `bronze/mes_tools, mes_recipes, mes_spec_limits, mes_lots, mes_wafers`(multi_asset, 비파티션) · `silver/cd_measurements`, `silver/defects`(daily, upsert 아님 overwrite) · `gold/wafer_quality`, `gold/lot_yield`, `gold/cd_spc`, `gold/defect_density`(daily).
- checks: `bronze/cd_measurements` CD 결측 없음(blocking), `silver/cd_measurements` 물리 범위(blocking), 스키마 변경 체크, gold 행 수 > 0.
- automation: `measurement_files_sensor`(drop 폴링, cursor = 처리한 파일 목록 해시) → `daily_measurement_job`(bronze 파일 2종+silver+gold, 파티션 키 = 날짜), `mes_daily_schedule`(06:00), silver/gold `AutomationCondition.eager()`, gold에 `FreshnessPolicy.time_window`.
- ch10: bronze 파일 asset 2종을 `fablab.components.measurement_ingest.MeasurementFileIngest` Component(YAML: `kind`, `asset_key`, `parser`)로 정의.
- 테스트 helper: `materialize_keys(keys: list[str], partition: str | None, resources: dict) -> ExecuteInProcessResult`, 테스트는 임시 SQLite 카탈로그 + 임시 drop 디렉터리(datagen API)로 격리.

- [ ] 테스트 먼저(`lab/tests/ch10/`): 전체 체인 materialize 성공, `test_empty_partition_writes_empty_frame`, `test_rerun_partition_is_idempotent`, `test_blocking_check_stops_silver`, `test_component_defs_load`.
- [ ] 구현 → 컨테이너에서 PASS + `dg check defs` + UI에서 실제 materialize(REST 카탈로그). Commit.

### Task 5: 챕터 스냅샷과 채점 테스트

**Files:**
- Create: `lab/solutions/ch01..ch09/src/fablab/**`, `lab/solutions/ch11` (= ch10 + 배포 설정 없음, 코드 동일하므로 README로 ch10을 가리킴), `lab/tests/ch02..ch10/test_*.py`, `lab/scripts/{catchup.sh,test.sh,test_all.sh,reset_lake.sh}`, `lab/docker/prod/{workspace.yaml,dagster.yaml}` + compose `prod` profile(ch11)

스냅샷 내용(누적): ch01=starter · ch02=파일 목록→파싱→집계 asset(기본 IO manager) · ch03=+MesDatabase/DropZone, config · ch04=+Iceberg IO manager, bronze · ch05=+multi_asset MES, silver, gold · ch06=+source AssetSpec, 메타데이터, column lineage, owners/tags · ch07=+daily 파티션 · ch08=+sensor/schedule/job/eager · ch09=+checks, freshness · ch10=Component.

- [ ] `test.sh chNN [--solution]`: `--solution`이면 `PYTHONPATH=/lab/solutions/chNN/src`로 같은 테스트 실행.
- [ ] `catchup.sh chNN`: workspace `src/fablab`을 `lab/.backup/<timestamp>`로 옮기고 스냅샷 복사.
- [ ] `test_all.sh`: 모든 스냅샷에 대해 `dg check defs`(스냅샷을 임시 workspace에 복사) + 해당 테스트. 
- [ ] Run `test_all.sh` → 전부 PASS. ch11 prod profile `docker compose --profile prod up -d` → webserver 3001 응답. Commit.

### Task 6: 0장 Python 연습문제

**Files:** `lab/exercises/ch00/README.md`, `lab/exercises/ch00/py101/{ex01_basics,...}.py`(TODO 함수), `lab/tests/ch00/test_py101.py`, `lab/solutions/ch00/py101/*.py`

- [ ] 주제: 컴프리헨션, 타입 힌트, 데코레이터 직접 만들기(`timed`), `with` 컨텍스트 매니저, `yield` 제너레이터, dataclass, CD 헤더 파서.
- [ ] `test.sh ch00 --solution` PASS, 학생 템플릿은 FAIL(정상). Commit.

### Task 7: 슬라이드 인프라

**Files:** `slides/vendor/reveal/**`(reveal.js 5 dist·plugin), `slides/vendor/mermaid/mermaid.min.js`, `slides/theme/course.css`, `slides/index.html`, `slides/_template.html`

- [ ] npm 패키지를 임시 디렉터리에서 받아 필요한 파일만 복사(라이선스 파일 포함). 오프라인 동작: 외부 URL 없음을 grep으로 확인.
- [ ] 템플릿: highlight·notes 플러그인, mermaid 초기화(`<pre class="mermaid">`), 한글 폰트 스택. Commit.

### Task 8: 챕터 콘텐츠 (책 + 슬라이드 + 실습 지시서)

**Files (챕터마다):** `book/NN-<slug>.md`, `slides/NN-<slug>.html`, `lab/exercises/chNN/README.md`, 필요 시 `book/images/*.svg`

슬러그: `00-python-101, 01-why-dagster, 02-first-assets, 03-resources-config, 04-iceberg-bronze, 05-medallion, 06-lineage, 07-partitions, 08-automation, 09-reliability, 10-components, 11-deploy`.

각 책 챕터 구성: 학습 목표 → 본문(개념, C#/TS 비유 필요 시) → 코드(스냅샷과 일치) → 그림(Mermaid/SVG) → 요약 → 더 읽을거리(문서·University 링크) → Lab 링크. 슬라이드 15~25장, 발표자 노트 포함. 실습 지시서: 시작 상태(`catchup.sh`), 단계별 할 일, 확인 방법(`test.sh chNN`), 막힐 때 힌트.

- [ ] 0~3장, 4~7장, 8~11장 세 묶음으로 작성, 묶음마다 commit.
- [ ] 1장 Lab에 `.venv` 직접 만들기(`uv venv --python 3.13`, `uv sync`, VS Code 인터프리터 선택) + 호스트/컨테이너 환경 그림. 9장에 debugpy attach. 11장 끝에 Spark/Pipes 절.

### Task 9: 마무리

**Files:** `README.md`, `book/index.md`, `.vscode/{extensions.json,settings.json,launch.json}`, `lab/README.md`, `NOTICE.md`(Dagster University Apache 2.0 출처)

- [ ] 책 코드 조각 ↔ 스냅샷 일치 확인(스크립트로 grep), 깨진 상대 링크 검사, `mkdocs build --strict` 통과.
- [ ] 슬라이드: Playwright로 몇 장 열어 mermaid 렌더 확인.
- [ ] `test_all.sh` 최종 PASS. Commit. 최종 리뷰어 1회.
