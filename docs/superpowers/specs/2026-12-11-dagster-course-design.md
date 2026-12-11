# Dagster 학습 코스 설계 문서

- 작성일: 2026-12-11
- 상태: 승인됨 (2026-12-11). 구현 중 바뀐 내용은 10절에 정리

## 1. 의도와 배경

팀은 반도체 검사·측정 데이터를 Iceberg 레이크하우스로 옮기는 데이터 파이프라인을 만들고 있다. 원천은 장비가 떨어뜨리는 각종 측정 파일과 데이터베이스다. 오케스트레이터로 Dagster를 쓰는 방향으로 기울었고, 팀원 3명이 함께 공부할 학습 코스가 필요하다.

이 코스를 끝까지 마친 팀원은 **실제 업무와 비슷한 "측정 파일·DB → Iceberg(Bronze/Silver/Gold)" 파이프라인을 Dagster로 직접 설계하고 운영할 수 있어야 한다.**

참고 자료는 세 가지다. 셋은 성격이 달라서 그대로 이어 붙이면 흐름이 끊긴다. 그래서 이 코스가 하는 일은 세 자료를 **초급 → 중급 → 고급 주제 순으로 자연스럽게 꿰는 것**이다.

| 자료 | 성격 | 코스에서 쓰는 방식 |
|---|---|---|
| [Dagster University](https://github.com/dagster-io/project-dagster-university) (Apache 2.0) | 입문자용 강의형 | 초급~중급 챕터 순서의 뼈대. Essentials, ETL, Testing 과정에서 개념 설명과 실습 아이디어를 빌려옴 |
| [Dagster 공식 문서](https://dagster.io/docs) (1.13.x) | 기능별 레퍼런스 | 챕터마다 "더 읽을거리"로 연결. 최신 API의 기준 |
| [dagster-open-platform](https://github.com/dagster-io/dagster-open-platform) (라이선스 표기 없음) | 실무 프로젝트 코드베이스 | 고급 챕터의 사례 읽기 자료. **링크만 걸고 코드는 복사하지 않음** |

## 2. 학습자

- C#, JS/TS 개발자 3명이다. Python은 아주 기초적인 문법만 안다.
- 데코레이터, `with`, `yield`, 타입 힌트, 패키지/가상환경 같은 Python 특유의 구문이 낯설다. 그래서 C#·TS의 비슷한 개념에 빗대어 설명하는 Python 101 챕터를 따로 둔다.
- 스터디 모임으로 함께 공부한다. 각자 책을 읽고, 모임에서는 슬라이드를 띄워 놓고 이야기한 뒤, Lab은 각자 하거나 같이 한다.

## 3. 목표, 비목표, 안티 목표

### 목표
- Python 101을 포함해 약 12개 챕터로 구성하고, 초급 → 중급 → 고급으로 이어지게 한다.
- 챕터마다 **책(마크다운)**, **HTML 슬라이드**, **Lab** 세 가지를 만든다.
- Lab 프로젝트 하나가 챕터를 거치며 자라서, 최종적으로 메달리온 아키텍처(Bronze/Silver/Gold)의 Iceberg 레이크하우스 파이프라인이 된다.
- 데이터 계보(lineage)를 "그래프에 정보를 채우는 일"로 다룬다. external asset, 메타데이터, 컬럼 단위 계보, 영향도 분석까지 포함한다.
- `docker compose up` 하나로 실습 환경 전체가 뜬다.

### 비목표
- Airflow 비교. 사용자가 명시적으로 뺐다.
- dbt 연동. Dagster University dbt 과정은 쓰지 않는다.
- Dagster+(유료 클라우드) 전용 기능: Insights, Alerts, 카탈로그 고급 기능, 문서의 Labs 섹션(Dagster+ AI, Issues, Connections, Webhooks), UI에서 컬럼 단위 계보를 보는 기능. 이런 기능이 있다는 사실만 책에서 한두 줄로 소개한다.
- Kubernetes 배포. 책에서 개념과 링크만 소개한다.
- Spark 실습. 팀은 실무에서 Spark를 쓸 계획이지만, 코스에서는 11장 책에 "규모가 커지면: Spark, Pipes로 확장하기" 절만 둔다. 필요해지면 나중에 학습 과정에 추가한다(사용자 결정). 실습 엔진은 pandas/pyarrow와 DuckDB다.
- 실제 회사 데이터나 실제 장비 파일 포맷을 그대로 재현하는 것. 모두 가상 데이터를 쓴다.

### 안티 목표 (기술적으로는 돌아가도 실패로 보는 경우)
- 오래된 API(`dagster dev` + `Definitions` 직접 작성, `@op`/`@job` 중심, 레거시 `FreshnessPolicy`)로 가르쳐서, 팀원이 공식 문서를 읽을 때 헷갈리는 것
- 챕터끼리 따로 놀아서 "세 자료를 이어 붙인 것"처럼 느껴지는 것
- Python 문법이 걸림돌이 되어 Dagster 개념까지 가지 못하는 것
- 실습 환경 문제(설치, 버전 충돌, 경로 문제)로 모임 시간이 날아가는 것
- 영어를 직역한 번역투 한국어

## 4. 제약

- **언어**: 책과 슬라이드 본문은 자연스러운 기술 한국어로 쓴다. 사용자의 전역 CLAUDE.md 한국어 스타일 규칙(직역 금지, 명사화 남발 금지, 통용되는 기술 용어 표기)을 따른다. 코드, 식별자, CLI 명령은 원문 그대로 둔다.
- **Dagster 버전**: 제작 시점의 최신 1.13.x로 정확히 고정한다(조사 시점 1.13.33). `dg` CLI와 `uvx create-dagster`로 프로젝트를 만드는 최신 방식으로 가르친다.
- **Python**: 컨테이너 안에서 3.13을 쓴다. Dagster는 3.11~3.13을 지원하고 3.13을 권장한다. 호스트 PC에는 3.14가 깔려 있는데 지원 범위 밖이므로, 호스트에서 쓰는 가상환경(에디터 자동완성 용도)도 uv로 3.13을 지정한다.
- **호스트**: Windows 11과 Docker Desktop(Linux 컨테이너) 환경이다. 학생도 같은 환경이라고 가정한다.
- **네트워크**: 일반 인터넷을 제약 없이 쓸 수 있다. 프록시, 사내 인증서, 오프라인 배포는 고려하지 않는다.
- **에디터**: VS Code를 기준으로 안내한다. Dev Container는 쓰지 않는다.
- **dagster-iceberg**: 커뮤니티 통합이고 Preview 단계다(조사 시점 0.3.14). `pyiceberg[pyarrow]>=0.8,<0.12`에 의존한다. 아래 7절의 위험 항목을 참고한다.
- **라이선스**: Dagster University 코드를 고쳐 쓴 부분에는 Apache 2.0 출처를 표기한다. open-platform은 링크만 건다.

## 5. 접근 방식 (검토한 대안과 결정)

### 5.1 Lab 구조: **A로 결정**
- **A. 프로젝트 하나를 챕터마다 키우고 챕터별 정답 스냅샷을 두는 방식 (선택)**: 메달리온과 계보를 관통축으로 쓰기에 가장 잘 맞는다. 실무 프로젝트가 자라는 과정을 그대로 겪어 볼 수 있다. 챕터끼리 의존 관계가 생기는 단점은 정답 스냅샷으로 따라잡는 방법으로 보완한다. Dagster University도 같은 방식이다.
- B. 챕터마다 독립 프로젝트: 코드가 중복되고, 누적되는 계보 경험이 사라진다.
- C. git 태그/브랜치로 체크포인트: 학생이 브랜치를 바꿀 때 충돌이 나고, git 조작이 학습 부담으로 얹힌다.

### 5.2 슬라이드 도구: **reveal.js로 결정**
- **reveal.js를 저장소 안에 넣어 두는 방식 (선택)**: 코드 하이라이트, 발표자 노트, 단계별 강조(fragment)를 지원하고 인터넷 없이 열린다. Mermaid도 함께 넣어 두면 책과 같은 다이어그램 코드를 그대로 쓸 수 있다.
- Marp: 레이아웃 자유도가 낮고 Node 빌드 단계가 필요하다.
- 직접 만든 단일 HTML: 발표자 노트와 하이라이트를 직접 구현해야 한다.

### 5.3 실습 환경: **Docker, Dagster까지 전부 컨테이너(A)로 결정**
처음에는 로컬 환경(SQLite 카탈로그 기반 Iceberg)으로 정했다. 그러다 Iceberg까지 구축한다는 점을 보고 사용자가 Docker로 바꿨다.
- **A. Dagster까지 전부 컨테이너 (선택)**: `docker compose up` 하나로 준비가 끝나고, Python에 익숙하지 않은 팀원에게 환경 문제가 가장 적다. 단점은 두 가지다. Windows bind mount에서는 파일 변경 감지가 잘 안 되므로 UI에서 "Reload definitions"를 눌러야 한다. 에디터 자동완성을 쓰려면 호스트에도 uv 가상환경이 필요하다.
- B. 인프라만 컨테이너, Dagster는 호스트에서 실행: 수정이 바로 반영되지만 학생마다 Python 환경을 맞춰야 한다.

### 5.4 책 형식: 사용자가 결정
마크다운으로 쓰고, 그림은 Mermaid, 웹 이미지, SVG를 쓴다. 사이트로 보고 싶을 때를 위해 MkDocs Material 설정을 함께 둔다. GitHub과 VS Code에서도 바로 읽을 수 있어야 한다.

## 6. 설계

### 6.1 저장소 구조

```
learn-dagster/
├── README.md                  코스 안내, 시작 방법, 챕터 목록
├── mkdocs.yml                 책을 사이트로 볼 때 쓰는 설정 (선택 사항)
├── book/                      읽을거리
│   ├── index.md
│   ├── 00-python-101.md … 11-deploy.md
│   └── images/                SVG 등 그림 파일
├── slides/                    HTML 슬라이드
│   ├── index.html             챕터 목록
│   ├── 00-python-101.html … 11-deploy.html
│   ├── theme/                 공통 테마 CSS
│   └── vendor/                reveal.js, mermaid.js (오프라인 동작)
├── lab/                       실습 환경
│   ├── compose.yaml
│   ├── docker/                Dockerfile, Postgres 초기화 SQL, 카탈로그 설정
│   ├── datagen/               가상 반도체 데이터 생성기
│   ├── drop/                  장비 측정 파일이 떨어지는 폴더 (호스트와 공유)
│   ├── starter/               1장 시작 시점의 Dagster 프로젝트 (create-dagster로 만든 뼈대 + 샘플 asset 1개)
│   ├── workspace/             학생이 실제로 작업하는 프로젝트 (git에서 제외, 스크립트가 starter를 복사해 만듦)
│   ├── exercises/chNN/        챕터별 실습 지시서 (README.md)
│   ├── solutions/chNN/        챕터 종료 시점의 정답 스냅샷
│   ├── tests/chNN/            챕터별 채점 테스트
│   └── scripts/               따라잡기, 초기화 같은 보조 스크립트
└── docs/superpowers/specs/    이 설계 문서
```

- 책의 각 챕터는 끝에 "Lab" 절을 두고 `lab/exercises/chNN/README.md`로 연결한다.
- 0장(Python 101)의 Lab은 Dagster 없이 순수 Python 연습이다. 측정 CSV를 파싱하는 함수 등을 작성하고 pytest로 채점한다. 같은 컨테이너 안에서 실행한다.

### 6.2 실습 시나리오: 가상 팹(Fab) 데이터

모든 Lab이 하나의 가상 반도체 팹을 대상으로 한다.

- **장비**: CD-SEM 계측 장비 2대, 결함 검사 장비 2대, overlay 계측 장비 1대 정도 (예: `CDSEM-01`, `INSP-01`)
- **측정 파일** (`lab/drop/`에 장비/날짜별로 떨어짐)
  - CD 계측 CSV: 위쪽에 헤더 메타데이터 줄(장비, 레시피, 로트, 웨이퍼, 측정 시각)이 있고 그 아래에 사이트별 측정값 표가 오는 형식. 실제 장비 파일처럼 "그냥 CSV가 아닌" 모양으로 만들어 파싱 연습이 되게 한다.
  - 결함 검사 파일: KLARF를 단순화한 텍스트 형식(웨이퍼 정보 + 결함 좌표·크기·분류 목록)
- **MES/측정 DB** (Postgres): 로트, 웨이퍼, 장비, 레시피, 스펙 한계(spec limit) 테이블
- **생성기** (`lab/datagen/`): 시드를 고정해 결과가 매번 같게 만든다. 날짜 범위와 장비를 지정할 수 있다. 품질·자동화 실습을 위해 이상 데이터를 일부러 섞을 수 있어야 한다: 스펙 이탈 값, 누락 컬럼, 중복 파일, 늦게 도착하는 파일. "파일을 하나씩 떨어뜨리는" 모드도 둬서 sensor 실습에 쓴다.

### 6.3 메달리온 레이어 (Lab 최종 상태)

| 레이어 | Iceberg namespace / Dagster key prefix | 내용 예 |
|---|---|---|
| Bronze | `bronze` | 측정 파일과 MES 테이블을 원본 그대로 적재. 원본 파일 경로와 적재 시각 컬럼을 덧붙임 |
| Silver | `silver` | 스키마 정리, 타입 변환, 중복 제거, 단위 통일, 웨이퍼/로트/레시피 컨텍스트와 조인 |
| Gold | `gold` | 로트별 수율, 웨이퍼별 결함 밀도, 장비/레시피별 SPC 통계 |

Dagster에서는 레이어를 asset key prefix와 group으로 나누고, Iceberg에서는 namespace로 나눈다. 두 이름 체계를 맞춘다.

### 6.4 실습 환경 (compose)

| 서비스 | 역할 |
|---|---|
| `rustfs` | S3 호환 오브젝트 스토리지. Iceberg warehouse (MinIO에서 변경, 10절) |
| `iceberg-rest` | Iceberg REST 카탈로그. Lakekeeper(10절) |
| `postgres` | 가상 MES/측정 DB(원천)와 Dagster 실행 기록 저장소를 겸함. DB는 분리 |
| `dagster` | Python 3.13 이미지에서 `dg dev` 실행. `lab/workspace`와 `lab/drop`을 bind mount. UI는 `localhost:3000` |

- 테이블 조회는 DuckDB의 Iceberg 확장을 쓴다(컨테이너 안에서 실행). Trino는 쓰지 않는다.
- **호스트 가상환경 (사용자 결정)**: 스크립트로 자동 생성하지 않는다. 학생이 `lab/workspace/` 안에서 `uv`로 Python 3.13 `.venv`를 **직접 만들어 보도록** 단계별로 안내한다(0장에서 개념, 1장 Lab에서 실제로 생성). Python 가상환경이 낯선 팀원이 원리를 직접 겪어 보게 하려는 것이다. 이 `.venv`는 VS Code 자동완성과 타입 검사 용도이고, 실행은 항상 컨테이너에서 한다.
- **호스트 `.venv`와 컨테이너의 충돌 방지**: workspace를 bind mount하면 Windows에서 만든 `.venv`가 컨테이너 안에도 보인다. Windows 바이너리라 Linux 컨테이너에서는 쓸 수 없으므로, 컨테이너는 `UV_PROJECT_ENVIRONMENT` 등으로 workspace 밖(예: `/opt/venv`)의 가상환경을 쓰게 한다. 실습 지시서에 이 차이를 그림으로 설명한다.
- **VS Code 설정**: `.vscode/`에 권장 확장 목록, workspace `.venv`를 인터프리터로 잡는 설정, 컨테이너 안 코드에 debugpy로 붙는 `launch.json`(9장)을 넣어 둔다.
- 11장에서만 compose의 별도 profile(예: `prod`)로 webserver, daemon, 코드 서버 컨테이너를 분리해 본다.

### 6.5 챕터 구성

각 챕터에는 다음 산출물이 있다: `book/NN-*.md`, `slides/NN-*.html`, `lab/exercises/chNN/`, `lab/solutions/chNN/`, `lab/tests/chNN/`.

| # | 단계 | 제목 | 핵심 내용 | Lab에서 하는 일 | 주요 출처 |
|---|---|---|---|---|---|
| 0 | 초급 | Python 101 for Dagster | 모듈/패키지/import, 가상환경과 uv(npm·NuGet에 비유), 타입 힌트(TS에 비유), 데코레이터(C# attribute·TS decorator와 비교하되, 실제로는 함수를 감싸는 함수라는 점), 키워드 인자와 `**kwargs`, `with`(C# `using`), `yield`(C# `yield return`), dataclass/pydantic(C# record), 컴프리헨션, f-string, pandas/pyarrow 맛보기 | 측정 CSV 파서 등 순수 Python 연습문제를 pytest로 채점 | 공식 문서의 Python primer 링크, 자체 작성 |
| 1 | 초급 | 오케스트레이션과 asset 중심 사고 | 오케스트레이터가 왜 필요한지, task 중심과 asset 중심의 차이, Dagster 핵심 개념 지도, 실습 환경 구조, 호스트 `.venv`와 컨테이너 환경의 관계 | `docker compose up`, workspace에 `.venv` 직접 만들고 VS Code에 연결, 데이터 생성, UI 둘러보기, 샘플 asset materialize | 문서 Overview/Concepts, University Essentials L1–2 |
| 2 | 초급 | 첫 asset, 의존성, 프로젝트 구조 | `@dg.asset`, materialize, 의존성, `dg` CLI(`scaffold`, `check`, `list`), defs 폴더 구조. 계보 그래프를 처음 보는 챕터 | 측정 파일 목록 → 파싱 → 간단한 집계로 이어지는 asset 체인 | 문서 Tutorial(Projects, Assets, Asset dependencies), Build > Projects, University Essentials L3–5 |
| 3 | 초급 | Resources와 Config | `ConfigurableResource`, `EnvVar`, run config, 환경별 설정 | Postgres MES resource 만들기, 장비/날짜를 config로 받기 | 문서 Build > External resources, Operate > Configuration, University Essentials L6 |
| 4 | 중급 | IO Manager와 Iceberg: Bronze | IO Manager의 역할, dagster-iceberg PyArrow IO manager, REST 카탈로그와 MinIO, Iceberg 스냅샷 | `bronze` 테이블(측정, 결함, MES) 적재, DuckDB로 조회, 스냅샷 확인 | 문서 Build > I/O managers, Integrations > Iceberg, University ETL L3·L6 |
| 5 | 중급 | 메달리온 파이프라인 설계 | 레이어별 책임, key prefix/group, `multi_asset`, write mode(overwrite/append/upsert) | Silver(정제·조인)와 Gold(수율·결함 밀도·SPC) 만들기 | 문서 Build > Assets, University ETL |
| 6 | 중급 | 데이터 계보 구성 | external asset(`AssetSpec`)으로 원천 등록, `dagster/column_schema`·`dagster/row_count` 메타데이터, `dagster/column_lineage`(OSS UI에서는 안 보인다는 점 명시), owner/tag, asset selection 문법으로 영향도 분석 | 장비 파일과 MES 테이블을 external asset으로 등록, 메타데이터 붙이기, "Gold 값이 이상할 때 원천까지 거슬러 올라가기" 시나리오 | 문서 Build > Assets > Metadata and tags, External assets |
| 7 | 중급 | Partitions와 Backfill | 시간 파티션, 정적 파티션, 다차원 파티션(날짜 × 장비), dagster-iceberg의 `partition_expr`, backfill | Bronze를 날짜별로 파티셔닝, UI에서 backfill, 레이어 간 파티션 매핑 | 문서 Build > Partitions and backfills, Iceberg Usage, University Essentials L8 |
| 8 | 중급 | 자동화 | Schedule, Sensor, Declarative Automation(`AutomationCondition`), asset sensor | drop 폴더 sensor로 새 측정 파일 감지 → 해당 파티션 실행, MES 일일 schedule, Silver/Gold에 `eager` 조건 | 문서 Automate 전체, University Essentials L7·L9 |
| 9 | 고급 | 믿을 수 있는 파이프라인 | asset check(`blocking=True`로 Silver/Gold 진입 막기), 스키마 변경 체크, Freshness policy(`dagster.yaml`에서 켜야 하는 Preview 기능), 단위 테스트와 mock, `context.log`, 컨테이너 안 코드 디버깅(VS Code + debugpy) | 스펙 이탈·누락 데이터를 막는 blocking check, freshness 설정, resource를 mock으로 바꾼 단위 테스트, VS Code 디버거를 컨테이너에 붙이기 | 문서 Test, Log & debug, Observe > Freshness, University Testing L3–6 |
| 10 | 고급 | Components와 실무 프로젝트 구조 | Component 개념, YAML DSL, 커스텀 Component 만들기, 대규모 프로젝트 구성 | "장비 파일 수집기"를 커스텀 Component로 만들어 새 장비 추가를 YAML 하나로 끝내기. open-platform의 `[tool.dg]` 설정, defs 구조, 코드 로케이션 구성 읽기 | 문서 Build > Components, University ETL L7, open-platform(읽기 전용) |
| 11 | 고급 | 운영 배포 | OSS 배포 구조(webserver, daemon, 코드 서버, Postgres 저장소), `dagster.yaml`, run launcher/coordinator, 동시성 제어, executor. Kubernetes와 Dagster+는 소개만. 끝에 "규모가 커지면: Spark, Pipes로 확장하기" 절(책만) | compose `prod` profile로 서비스 분리해 띄워 보기, 동시성 제한 걸어 보기 | 문서 Deployment > OSS > Docker Compose, Operate(Run executors, Managing concurrency), dagster.yaml 레퍼런스 |

책과 슬라이드 분량은 빌더에게 맡긴다. 기준은 "모임 1회(90~120분)에 한 챕터"다.

### 6.6 정답 스냅샷과 채점 방식

- **프로젝트 시작 상태 (빌더 확인 후 정한 것)**: 저장소에는 `create-dagster`로 미리 만든 뼈대(`lab/starter/`)를 넣어 둔다. 처음 실행할 때 스크립트가 이걸 `lab/workspace/`로 복사하고, 학생은 workspace에서만 작업한다. `uvx create-dagster` 명령은 1장 책에서 설명하고, 컨테이너 안의 임시 폴더에서 직접 실행해 보는 선택 실습으로만 둔다. 2장부터는 workspace에서 `dg scaffold defs`를 직접 실행한다.
- **0장 실행 환경**: Dagster 이미지에 0장 연습용 패키지(pytest 등)를 함께 설치한다. 그래서 Dagster 프로젝트가 없어도 같은 컨테이너에서 0장 채점을 돌릴 수 있다. workspace가 비어 있으면 `dagster` 서비스는 `dg dev`를 띄우지 않고, 시작 스크립트를 먼저 실행하라는 안내를 출력한다.
- **코스 업데이트 받기**: `lab/workspace/`는 git에서 제외한다. 그래서 학생이 `git pull`로 코스 업데이트(책, 슬라이드, 인프라 수정)를 받아도 자기 작업과 충돌하지 않는다. 파일럿 이후에 팀이 먼저 공부를 시작할 수 있으므로, 파일럿 이후 인프라(compose, datagen, 이미지)를 바꿀 때는 이전 챕터 스냅샷이 계속 동작하도록 하위 호환을 지킨다.
- `lab/solutions/chNN/`에는 그 챕터가 끝난 시점의 `src/<패키지>/` **전체 상태**를 담는다. 인프라(compose, datagen)는 모든 챕터가 공유하므로 스냅샷에 넣지 않는다.
- 따라잡기 스크립트(`lab/scripts/`)는 학생 작업물을 백업한 뒤 원하는 챕터의 스냅샷으로 `lab/workspace`의 소스를 바꿔 준다.
- 채점 테스트(`lab/tests/chNN/`)는 컨테이너 안에서 실행한다. 같은 테스트를 학생 프로젝트와 정답 스냅샷 양쪽에 돌릴 수 있어야 한다. 구체적인 방법(경로 전환, 환경 변수 등)은 빌더에게 맡긴다.
- 스냅샷은 누적되기 때문에 앞 챕터를 고치면 뒤 챕터 스냅샷도 함께 고쳐야 한다. 이 비용을 줄이려고 6.7의 제작 순서를 따르고, 모든 스냅샷의 테스트를 한 번에 돌리는 스크립트를 둔다.

### 6.7 제작 순서

1. **Iceberg 스모크 테스트**: compose(MinIO + REST 카탈로그 + Dagster 컨테이너)에서 dagster-iceberg IO manager로 파티션 테이블을 쓰고 읽고 DuckDB로 조회한다. 버전 조합(Dagster 1.13.x, Python 3.13, pyiceberg <0.12)이 함께 설치되는지도 여기서 확인한다. 실패하면 7절의 대안으로 바꾼 뒤 사용자에게 알린다.
2. **최종 파이프라인 완성**: 11장 기준의 최종 상태(Bronze → Gold, 파티션, sensor, check, Component)를 먼저 끝까지 돌린다.
3. **챕터 스냅샷 만들기**: 최종 코드에서 거꾸로 잘라 내며 챕터별 스냅샷을 만든다.
4. **파일럿**: 0~2장의 책, 슬라이드, Lab을 완성해 사용자 검토를 받는다. 문체, 분량, 슬라이드 디자인을 여기서 확정한다.
5. **나머지 챕터 확장**: 파일럿 피드백을 반영해 3~11장을 만든다.

### 6.8 챕터 완료 기준

- 정답 스냅샷이 컨테이너 안에서 `dg check defs`, 해당 챕터 pytest, 실제 materialize를 모두 통과한다.
- 실습 지시서대로 따라 했을 때 막히는 곳이 없다(빌더가 직접 따라 해서 확인).
- 슬라이드가 인터넷 연결 없이 브라우저에서 열리고, Mermaid 다이어그램이 렌더링된다.
- 책이 GitHub/VS Code 마크다운 미리보기와 MkDocs 양쪽에서 깨지지 않는다.
- 책의 코드 조각이 정답 스냅샷의 실제 코드와 일치한다.
- 11장의 OSS 배포 중 Lab으로 확인하지 않은 부분(Kubernetes 등)은 책에 "실습으로 검증하지 않음"이라고 표시한다.

## 7. 위험과 대안

| 위험 | 내용 | 대안 |
|---|---|---|
| dagster-iceberg가 Preview | API가 바뀔 수 있다. REST 카탈로그 + MinIO 조합 예제가 문서에 없다(문서 예제는 SQLite 카탈로그). PyPI 메타데이터의 Python 분류자가 3.12까지만 표기돼 있다 | 스모크 테스트에서 확인한다. 안 되면 (1) pyiceberg를 resource로 직접 쓰는 방식으로 바꾸거나, (2) 카탈로그만 SQL 카탈로그(Postgres)로 바꾼다 |
| REST 카탈로그 이미지 선택 | `apache/iceberg-rest-fixture`는 가볍지만 테스트용이다. Lakekeeper나 Nessie는 실무형이지만 무겁다 | 빌더가 스모크 테스트에서 가장 가볍게 안정적으로 도는 것을 고르고 이유를 기록한다 |
| DuckDB의 Iceberg REST 카탈로그 지원 | MinIO 연동 설정이 까다로울 수 있다 | 안 되면 pyiceberg로 스캔해서 pandas로 보여 주는 방식으로 대체한다 |
| 컬럼 단위 계보 UI는 Dagster+ 전용 | OSS에서는 메타데이터를 붙일 수만 있고 그래프로는 안 보인다 | 6장에서 이 한계를 분명히 밝히고, 메타데이터를 JSON으로 확인하는 데서 멈춘다 |
| Freshness policy가 Preview | `dagster.yaml`에서 켜야 하고 API가 바뀔 수 있다 | 9장에서 Preview라고 표시한다. 동작하지 않으면 기존 freshness check 방식으로 대체한다 |
| Windows bind mount | 파일 변경 감지가 안 되거나 느리다 | 실습 지시서에 "Reload definitions" 버튼을 쓰라고 안내한다. drop 폴더 sensor는 폴링 방식이라 영향이 없는지 확인한다 |

## 8. 설계 과정에서 내가 정한 것 (사용자 확인 필요)

사용자가 직접 정하지 않았고 설계자가 정한 항목이다. 승인할 때 함께 확인한다.

1. Lab 데이터를 가상 반도체 팹 시나리오로 정함(CD 계측 CSV, KLARF 비슷한 결함 파일, Postgres MES DB)
2. Python 101 포함 12챕터 구성. 원래 따로였던 "첫 asset"과 "의존성"을 2장으로, "품질"과 "테스트/디버깅"을 9장으로 합침
3. 계보와 메달리온은 별도 부록이 아니라 Lab 프로젝트를 관통하는 축으로 넣고, 각각 5장과 6장을 중심 챕터로 둠
4. 11장(운영 배포)에 compose `prod` profile로 서비스를 나눠 보는 가벼운 Lab을 넣음. Kubernetes는 책에서만 다룸
5. 저장소에 `create-dagster`로 만든 뼈대(`lab/starter/`)를 넣고, 학생은 git에서 제외한 `lab/workspace/`에서 작업함
6. 테이블 조회는 Trino 대신 DuckDB를 씀
7. 제작 순서: Iceberg 스모크 테스트 → 최종 파이프라인 → 스냅샷 자르기 → 0~2장 파일럿 검토 → 나머지 챕터

## 9. 빌더에게 맡기는 것

- 각 서비스의 Docker 이미지와 버전, Dagster 1.13.x의 정확한 패치 버전
- 가상 데이터의 구체적인 스키마, 파일 이름 규칙, 데이터 양(노트북에서 수 분 안에 처리되는 정도)
- 책 챕터별 세부 목차와 분량, 슬라이드 장수
- 슬라이드 테마 디자인(파일럿에서 사용자가 확정)
- 채점 테스트 실행 방식과 따라잡기 스크립트 구현
- Mermaid 대신 SVG 그림을 쓸지 여부(그림마다 판단)

## 10. 구현하면서 바뀐 것

| 항목 | 설계 | 구현 | 이유 |
|---|---|---|---|
| 오브젝트 스토리지 | MinIO | RustFS (S3 호환) | `minio/minio`, `minio/mc` 이미지를 받을 수 없게 됨. 코드는 S3 API만 쓰므로 영향 없음 |
| REST 카탈로그 | 빌더 선택 | Lakekeeper v0.15.3 (Postgres에 저장) | `apache/iceberg-rest-fixture`는 SQLite라 동시 커밋에서 SQLITE_BUSY로 500 오류 |
| IO manager | PyArrow | `PandasIcebergIOManager` | 실습 코드가 pandas 중심. namespace는 지정하지 않고 asset key prefix로 정함 |
| 동시성 | — | Iceberg 테이블마다 concurrency pool(`lake__<ns>__<table>`, 한도 1)을 두고 `init_pools.sh`로 미리 생성 | 같은 테이블에 여러 파티션 run이 동시에 커밋하면 409 충돌. pool을 처음 만들 때 경합도 있어 미리 만듦 |
| 5장 write mode, 7장 정적/다차원 파티션, 8장 asset sensor | 실습 | 개념과 예시 코드만("실습에서는 다루지 않음") | 스냅샷과 채점 테스트 유지 비용을 줄임 |
| 9장 Freshness | `dagster.yaml`에서 켜야 함 | 1.13.33은 기본으로 켜져 있음. `FreshnessPolicy.time_window`는 Preview | 실제 동작 확인 |
| 11장 run 동시성 | — | `concurrency.runs.max_concurrent_runs` | `run_coordinator`의 옛 설정과 `concurrency.pools`를 함께 쓰면 오류 |
| 채점 테스트 | 챕터별 테스트 | 개념별 suite(`tests/suites`)를 챕터별 파일이 모아 씀. SQLite 카탈로그와 `mes_test` DB로 격리 | 앞 챕터를 고쳤을 때 고칠 곳을 줄임 |
| 0장 연습문제 위치 | `lab/exercises/ch00` | `lab/starter/py101` → `lab/workspace/py101` | 학생 작업이 `git pull`과 충돌하지 않게 |
| 파일럿 검토(6.7의 4단계) | 0~2장 사용자 검토 | 생략 | 사용자가 확인 없이 끝까지 실행하라고 지시 |
| 9장 blocking check 범위 | 스펙 이탈·결측을 막는 blocking check (Silver 물리 범위 체크 포함) | CD **결측**만 Bronze에서 막고, 스펙 이탈은 Silver의 `in_spec=False`로 통과시켜 Gold 불합격으로 드러냄 | 스펙 이탈은 데이터 오류가 아니라 공정 결과다. 막으면 불량 웨이퍼가 리포트에서 사라진다(9장 책에 설명) |
| Gold asset 구성 | `gold/defect_density`, "Gold 행 수 > 0" 체크 | `gold/wafer_quality`, `lot_yield`, `cd_spc`와 수율 체크 | 결함 밀도는 `wafer_quality`에 열로 들어감. 빈 날짜를 정상으로 다루므로 행 수 체크는 맞지 않음 |
| 10장 테스트 | `test_component_defs_load` | s10 suite가 component로 만든 asset key·체크가 9장과 같은지 검사 | 정의가 로드되는지보다 9장과 같은 그래프가 나오는지가 학습 목표 |
| 실습 환경 고정 | — | 이미지 태그(rustfs는 digest)와 Python 패키지 버전을 모두 고정, 포트는 127.0.0.1에만 공개 | 세 사람이 다른 날 빌드해도 같은 환경. debugpy(5678)가 LAN에 열리지 않게 |
| 따라잡기 | `catchup.sh`로 코드만 | 7장 이후에는 `fresh_lake.sh`(레이크 비우기, 정상 데이터, MES 다시 채우기)를 안내 | 코드만 맞추면 앞 장의 테이블·이상 데이터 때문에 run이 실패 |
