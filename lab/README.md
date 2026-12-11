# 실습 환경 안내

이 폴더에는 코스의 실습 환경과 실습 자료가 모두 들어 있습니다. 처음 띄우는 과정은 [1장 Lab](exercises/ch01/README.md)을 따라 하세요. 이 문서는 나중에 찾아보는 참고서입니다.

명령은 모두 이 `lab` 폴더에서 PowerShell로 실행한다고 가정합니다. Git Bash를 쓴다면 `/lab/...` 경로가 Windows 경로로 바뀌지 않도록 명령 앞에 `MSYS_NO_PATHCONV=1`을 붙이세요.

## 구성

```mermaid
flowchart LR
    subgraph host["내 PC (Windows)"]
        VS["VS Code + lab/workspace/.venv"]
        DROP["lab/drop (측정 파일)"]
    end
    subgraph compose["docker compose (프로젝트 이름 fablab)"]
        DG["dagster: dg dev :3000"]
        PG["postgres :5432 (mes, dagster, lakekeeper)"]
        CAT["iceberg-rest: Lakekeeper :8181"]
        S3["rustfs: S3 :9000, 콘솔 :9001"]
    end
    VS -->|"파일 공유 (bind mount)"| DG
    DROP --> DG
    DG -->|"MES 조회"| PG
    DG -->|"테이블 메타데이터"| CAT
    CAT --> PG
    DG -->|"데이터 파일 (Parquet)"| S3
```

| 서비스 | 하는 일 | 주소 |
|---|---|---|
| `dagster` | `dg dev`로 UI와 daemon 실행. 저장소의 `lab/`이 컨테이너의 `/lab` | http://localhost:3000, debugpy 5678 |
| `postgres` | 가상 MES DB(`mes`), Dagster 실행 기록(`dagster`), 카탈로그 저장소(`lakekeeper`) | localhost:5432 (fab / fab) |
| `iceberg-rest` | Iceberg REST 카탈로그(Lakekeeper). warehouse 이름 `fablab` | http://localhost:8181 |
| `rustfs` | S3 호환 오브젝트 스토리지. 버킷 `warehouse` | 콘솔 http://localhost:9001 (fabadmin / fabadmin123) |
| `s3-init`, `catalog-migrate`, `catalog-init` | 처음 띄울 때 버킷, 카탈로그 DB, warehouse를 만들고 끝나는 준비 작업 | |
| `prod-*` | 11장 운영형 배포(`--profile prod`일 때만 뜸) | http://localhost:3001 |

## 폴더

| 폴더 | 내용 |
|---|---|
| `workspace/` | **내가 작업하는 Dagster 프로젝트**. git에서 제외. `start.sh`가 `starter/`를 복사해 만듦 |
| `starter/` | 1장 시작 상태의 프로젝트(뼈대 + 샘플 asset + 0장 연습문제 `py101/`) |
| `exercises/chNN/` | 챕터별 실습 지시서 |
| `solutions/chNN/` | 챕터가 끝난 시점의 정답 스냅샷(`src/`, `pyproject.toml`, 9장부터 `tests/`) |
| `tests/` | 채점 테스트. `suites/`(개념별) + `chNN/`(그 챕터까지 모음) |
| `drop/` | 장비가 측정 파일을 떨어뜨리는 폴더(가상). git에서 제외 |
| `datagen/` | 가상 팹 데이터 생성기 |
| `scripts/` | 시작, 채점, 따라잡기, 조회 같은 보조 스크립트 |
| `docker/` | 이미지와 초기화 설정 |

## 자주 쓰는 명령

```powershell
docker compose up -d                                          # 환경 띄우기
docker compose exec dagster bash /lab/scripts/start.sh        # 작업 공간/데이터/레이크하우스 준비 (여러 번 실행해도 안전)
docker compose restart dagster                                # 코드를 크게 바꾼 뒤, 또는 UI가 이상할 때
docker compose exec dagster bash                              # 컨테이너 안 셸 (/lab/workspace)

docker compose exec dagster bash /lab/scripts/test.sh ch04             # 내 작업 채점
docker compose exec dagster bash /lab/scripts/test.sh ch04 --solution  # 정답 스냅샷 채점
docker compose exec dagster bash /lab/scripts/catchup.sh ch04          # 정답 스냅샷으로 따라잡기 (내 작업은 lab/.backup/ 으로)

docker compose exec dagster python /lab/scripts/lake_sql.py                                   # 테이블 목록
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT * FROM lake.gold.lot_yield LIMIT 5"
docker compose exec dagster python /lab/scripts/reset_lake.py                                 # 레이크하우스 테이블 모두 지우기
docker compose exec dagster bash /lab/scripts/fresh_lake.sh      # 레이크 비우기 + 정상 데이터 7일치 + MES 다시 채우기 (7장 이후 따라잡을 때)
docker compose exec dagster bash /lab/scripts/debug_asset.sh silver/cd_measurements 2026-12-01  # VS Code 디버거를 붙일 수 있게 실행 (9장)

docker compose exec dagster python -m datagen reset                   # drop 폴더 비우기
docker compose exec dagster python -m datagen generate --anomalies    # 이상 데이터를 섞어 다시 만들기 (reset 다음에)
```

## 문제가 생기면

| 증상 | 해결 |
|---|---|
| 코드를 고쳤는데 UI가 그대로 | UI **Deployment → Reload**. 그래도 안 되면 `docker compose restart dagster` |
| http://localhost:3000 이 안 열리고 `docker compose logs dagster`에 "아직 작업 공간(lab/workspace)이 없습니다" 안내가 보임 | `start.sh`를 먼저 실행한 뒤 `docker compose restart dagster` |
| 7장 이후 Iceberg 쓰기에서 파티션 관련 오류 | 파티션 없는 테이블이 남아 있어서입니다. `fresh_lake.sh`를 실행한 뒤 다시 materialize |
| 여러 파티션을 동시에 돌릴 때 커밋 충돌(409) | pool 설정이 빠졌을 수 있습니다. `docker compose exec dagster bash /lab/scripts/init_pools.sh` |
| 포트가 이미 사용 중 | 다른 프로그램이 3000/5432/9000/9001/8181을 쓰고 있는지 확인. `compose.yaml`의 왼쪽 포트 번호를 바꾸세요 |
| 처음부터 다시 | `docker compose down -v`(데이터 볼륨까지 삭제) → `lab/workspace`를 지우거나 옮기기 → `docker compose up -d` → `start.sh` |

## 강사용

```powershell
docker compose exec dagster bash /lab/scripts/test_all.sh     # 모든 정답 스냅샷에 dg check defs + 채점 테스트
python ..\tools\check_content.py                              # 책 코드 조각, 슬라이드 마크업, 링크 검사 (호스트)
```
