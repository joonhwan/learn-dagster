# 1장. 왜 Dagster인가: 오케스트레이션과 asset 중심 사고

> 매일 밤 도는 스크립트 몇 개로 시작한 데이터 작업이 왜 금방 관리하기 어려워지는지 살펴보고, Dagster가 "실행할 작업"이 아니라 "만들어 둘 데이터"를 중심에 두는 이유를 이해한다. 그다음 이 코스의 실습 환경을 띄우고 첫 asset을 materialize한다.

## 이 장에서 배우는 것

- 오케스트레이터가 왜 필요하고, 어떤 일을 대신해 주는지
- task 중심 사고와 asset 중심 사고의 차이
- asset, run, resource, IO manager, schedule, sensor, code location, Definitions가 서로 어떻게 연결되는지
- 이 코스의 실습 환경(컨테이너 구성, 가상 팹 데이터)이 어떻게 생겼는지
- 호스트의 `.venv`와 컨테이너의 `/opt/venv`가 왜 따로 있는지

## 스크립트 몇 개로 시작한 파이프라인

이 코스는 가상의 반도체 팹(공장)을 무대로 한다. 팹에서는 계측 장비가 웨이퍼를 측정할 때마다 결과 파일을 공유 폴더에 떨어뜨린다. 생산 관리 시스템(MES) DB에는 로트, 웨이퍼, 레시피, 스펙 한계 같은 기준 정보가 있다. 우리가 할 일은 이 두 원천을 모아서 "로트별 수율", "장비별 CD 통계" 같은 분석에 쓸 테이블을 만드는 것이다.

처음에는 보통 이렇게 시작한다.

1. 측정 파일을 읽어서 DB 테이블에 넣는 스크립트를 하나 만든다.
2. MES에서 로트 정보를 가져오는 스크립트를 하나 더 만든다.
3. 두 결과를 조인해서 요약 테이블을 만드는 스크립트를 만든다.
4. 세 스크립트를 cron이나 Windows 작업 스케줄러에 등록한다. 1번은 새벽 1시, 2번은 1시 30분, 3번은 2시.

처음 몇 주는 잘 돈다. 그러다 이런 일이 생긴다.

- 1번이 평소보다 오래 걸려서 2시에 3번이 시작할 때 아직 안 끝났다. 요약 테이블이 절반만 채워진다.
- 1번이 실패했는데 아무도 몰랐다. 3번은 어제 데이터로 오늘 요약을 만들었다.
- 장비 하나가 사흘 동안 파일을 늦게 보냈다. 그 사흘치만 다시 돌려야 하는데, 스크립트는 "오늘"만 처리하게 짜여 있다.
- 누군가 "이 수율 숫자가 이상한데 어느 파일에서 온 거예요?"라고 묻는다. 답하려면 스크립트 세 개를 열어 코드를 따라가야 한다.
- 새 장비가 들어와서 스크립트를 하나 더 만들었다. 이제 실행 시각을 다시 맞춰야 한다.

스크립트 하나하나는 문제가 없다. 문제는 **스크립트 사이의 관계**를 아무도 관리하지 않는다는 데 있다. 실행 순서는 시각으로 대충 맞췄고, 실패는 로그 파일을 열어 봐야 알고, 데이터가 어디서 왔는지는 사람 머릿속에만 있다.

## 오케스트레이터가 대신해 주는 일

**오케스트레이터**는 이 "관계"를 관리하는 도구다. 데이터 작업들이 어떤 순서로, 언제, 무엇을 입력으로 받아 실행되는지를 한 곳에서 정의하고 실행하고 기록한다. 하는 일을 나눠 보면 다음과 같다.

| 하는 일 | 스크립트 + cron이라면 | 오케스트레이터에서는 |
|---|---|---|
| 실행 순서 | 실행 시각을 띄워서 대충 맞춘다 | 의존성을 선언하면 순서를 알아서 정한다 |
| 언제 실행할지 | cron 표현식 | schedule, 파일 도착 같은 이벤트(sensor), 상류 변경 |
| 실패 처리 | 로그 파일을 직접 확인 | 실패한 단계 표시, 재시도, 실패한 곳부터 다시 실행 |
| 과거 데이터 다시 만들기 | 스크립트를 고쳐서 날짜를 넣고 수동 실행 | 날짜 범위를 골라 한꺼번에 다시 실행(backfill) |
| 실행 기록 | 흩어진 로그 파일 | 실행마다 로그, 걸린 시간, 결과가 UI에 남는다 |
| 데이터의 출처 | 코드를 읽고 추적 | 의존성 그래프(계보)로 바로 확인 |

C# 개발자에게 익숙한 것에 빗대면, 오케스트레이터는 **데이터 작업을 위한 빌드 시스템**이다. MSBuild는 프로젝트 사이의 참조를 보고 빌드 순서를 정하고, 바뀐 것만 다시 빌드하고, 실패하면 어느 프로젝트에서 실패했는지 알려 준다. 오케스트레이터는 같은 일을 데이터 테이블과 파일을 대상으로 한다.

## task 중심과 asset 중심

오케스트레이터는 많지만, **무엇을 중심에 두고 파이프라인을 표현하느냐**에 따라 크게 두 가지 사고방식으로 나눌 수 있다.

### task 중심: "무엇을 실행할까"

task 중심 도구에서는 파이프라인을 **실행할 단계(task)** 들의 순서로 표현한다. "파일 읽기 → 파싱하기 → DB에 넣기 → 요약 만들기"처럼 동사로 이루어진 흐름이다. 앞 절의 스크립트 묶음을 그대로 옮겨 놓은 모양이다.

```mermaid
flowchart LR
    T1["측정 파일 적재 task"] --> T3["요약 생성 task"]
    T2["MES 동기화 task"] --> T3
```

이 방식에서 도구가 아는 것은 "task가 언제 돌았고 성공했는가"다. task가 어떤 데이터를 만들었는지는 task 안의 코드만 안다. 그래서 "요약 테이블이 지금 최신인가?"라는 질문에 도구가 직접 답하지 못한다. 마지막으로 성공한 시각을 보고 사람이 추측해야 한다.

### asset 중심: "무엇이 있어야 하나"

asset 중심 도구에서는 파이프라인을 **만들어 둘 데이터(asset)** 들의 관계로 표현한다. "측정 테이블, 로트 테이블, 그 둘로 만든 요약 테이블"처럼 명사로 이루어진 그래프다.

```mermaid
flowchart LR
    A["cd_measurements (측정 테이블)"] --> C["wafer_overview (요약 테이블)"]
    B["mes_lots (로트 테이블)"] --> C
```

그림만 보면 비슷하지만 화살표의 뜻이 다르다. task 그래프의 화살표는 "이게 끝나면 저걸 실행해라"이고, asset 그래프의 화살표는 "저 데이터는 이 데이터로 만든다"다. 도구가 데이터 사이의 관계를 알고 있으니 이런 질문에 바로 답할 수 있다.

- **이 테이블은 최신인가?** 상류 데이터가 새로 만들어진 뒤에 이 테이블을 다시 만들었는지 비교하면 된다.
- **이 값은 어디서 왔나?** 그래프를 거꾸로 따라가면 원천 파일과 MES 테이블이 나온다.
- **이 테이블을 고치면 어디에 영향이 가나?** 그래프를 정방향으로 따라가면 된다.
- **이 테이블만 다시 만들려면 무엇을 실행해야 하나?** 도구가 상류를 계산해서 필요한 것만 실행한다.

엑셀을 떠올리면 쉽다. 셀 C1에 `=A1+B1`이라고 적으면 엑셀은 C1이 A1과 B1으로 만들어진다는 걸 안다. A1을 바꾸면 C1을 다시 계산해야 한다는 것도 안다. 우리는 "A1을 계산한 다음 C1을 계산하라"고 순서를 지시한 적이 없다. **무엇이 무엇으로 만들어지는지만 선언했다.** asset 중심 사고가 바로 이것이다.

Dagster는 asset 중심 오케스트레이터다. 실행 단위인 op와 job도 있지만, 이 코스에서는 거의 모든 것을 asset으로 표현한다. 2장부터 쓰는 `@dg.asset`이 그 출발점이다.

| | task 중심 | asset 중심 (Dagster) |
|---|---|---|
| 그래프의 노드 | 실행할 단계 | 만들어 둘 데이터 |
| 화살표의 뜻 | 실행 순서 | 이 데이터로 저 데이터를 만든다 |
| 도구가 아는 것 | task가 언제 돌았나 | 데이터가 언제, 무엇으로 만들어졌나 |
| 기본 질문 | "이 작업 성공했어?" | "이 데이터 최신이야? 어디서 왔어?" |
| 비유 | 배치 파일 순서 | 엑셀 수식, MSBuild 참조 |

## Dagster 개념 지도

Dagster에는 개념이 꽤 많다. 한꺼번에 외울 필요는 없고, 챕터마다 하나씩 실제로 써 보면서 익힌다. 여기서는 전체 지도만 그려 둔다.

```mermaid
flowchart TB
    DEF["Definitions (정의 묶음)"] --> AS["asset"]
    DEF --> RS["resource"]
    DEF --> IO["IO manager"]
    DEF --> AU["schedule / sensor"]
    CL["code location"] --> DEF
    AU -->|"실행 요청"| RUN["run"]
    UI["UI / dg launch"] -->|"materialize 요청"| RUN
    RUN -->|"asset 함수 실행"| AS
    AS -->|"외부 시스템 접근"| RS
    AS -->|"반환값 저장, 상류 값 읽기"| IO
```

| 개념 | 한 줄 설명 | 처음 쓰는 장 |
|---|---|---|
| **asset** | 만들어 둘 데이터 하나. 테이블, 파일, 모델 등. 함수 하나로 선언한다 | 1~2장 |
| **materialize** | asset 함수를 실행해 데이터를 실제로 만들어 저장하는 일 | 1~2장 |
| **run** | materialize 요청 한 번의 실행 기록. 로그, 걸린 시간, 성공 여부가 남는다 | 1~2장 |
| **Definitions** | asset, resource, schedule 같은 정의를 한데 모은 묶음. Dagster가 읽는 진입점 | 2장 |
| **code location** | Definitions를 담고 있는 Python 패키지 하나. 우리 실습에서는 `fablab` | 1~2장, 10장 |
| **resource** | DB, 파일 폴더, API처럼 asset이 쓰는 외부 시스템 연결 | 3장 |
| **config** | 실행할 때마다 바꿔 줄 수 있는 설정값 | 3장 |
| **IO manager** | asset이 돌려준 값을 어디에 어떻게 저장하고 읽을지 담당 | 2장(기본), 4장(Iceberg) |
| **partition** | asset을 날짜 같은 단위로 나눠 일부만 만들고 다시 만드는 방법 | 7장 |
| **schedule / sensor** | 정해진 시각에, 또는 새 파일 같은 이벤트가 생기면 실행을 요청 | 8장 |
| **asset check** | 데이터 품질 검사. 실패하면 하류를 막을 수 있다 | 9장 |
| **op / job** | 실행 단위와 실행 묶음. asset 아래에서 쓰이며, 이 코스에서는 8장 job 정도만 직접 다룬다 | 8장 |

이 중 지금 기억해 둘 것은 세 가지다. **asset**은 데이터, **materialize**는 그 데이터를 만드는 일, **run**은 그 실행 기록이다.

### code location과 Definitions

Dagster는 우리 코드를 **code location**이라는 단위로 불러온다. code location은 Definitions 객체를 내놓는 Python 모듈 하나다. 실습 프로젝트 `fablab`에서는 `fablab.definitions` 모듈이 그 역할을 한다.

```python
from pathlib import Path

from dagster import definitions, load_from_defs_folder


@definitions
def defs():
    return load_from_defs_folder(path_within_project=Path(__file__).parent)
```

`load_from_defs_folder`는 `defs/` 폴더 아래의 파일을 모두 import해서 그 안의 asset, resource 같은 정의를 모은다. 자세한 구조는 2장에서 본다. 지금은 "Dagster UI는 이 파일에서 출발해 우리 코드를 찾는다"는 것만 알면 된다.

code location을 코드 변경 없이 다시 불러오는 것을 **Reload**라고 한다. 코드를 고친 뒤 UI의 Deployment 화면에서 Reload를 누르는 일이 앞으로 자주 나온다.

## 실습 시나리오: 가상 팹

모든 Lab은 하나의 가상 팹을 대상으로 한다. 데이터는 생성기(`lab/datagen`)가 만들고, 시드를 고정해서 누가 만들어도 같은 값이 나온다.

### 장비와 레시피

| 종류 | 장비 | 남기는 파일 |
|---|---|---|
| CD-SEM (선폭 계측) | `CDSEM-01`, `CDSEM-02` | CD 측정 CSV |
| 결함 검사 | `INSP-01`, `INSP-02` | KLARF 비슷한 결함 파일 |

CD(critical dimension)는 웨이퍼에 그린 패턴의 선폭이다. 레시피마다 목표값과 스펙 한계가 있다.

| 레시피 | 목표 | 스펙(LSL~USL) |
|---|---|---|
| `CD_M1_45NM` | 45nm | 42~48nm |
| `CD_GATE_28NM` | 28nm | 26~30nm |

하루에 로트 3개가 들어오고, 로트마다 웨이퍼 5장을 골라 CD와 결함을 측정한다. 그래서 하루에 CD 파일 15개, 결함 파일 15개, 모두 30개가 생긴다. 기본값으로 2026-12-01부터 7일치를 만든다.

### 측정 파일은 장비별, 날짜별 폴더에 떨어진다

```
lab/drop/
├── cdsem/
│   ├── CDSEM-01/2026-12-01/L2026120101_W01.csv
│   └── CDSEM-02/...
└── inspection/
    ├── INSP-01/2026-12-01/L2026120102_W04.klarf
    └── INSP-02/...
```

경로 모양은 `<종류>/<장비>/<YYYY-MM-DD>/<로트>_W<웨이퍼>.<확장자>`다. 컨테이너 안에서는 이 폴더가 `/lab/drop`으로 보인다.

CD 파일은 "그냥 CSV"가 아니다. 실제 장비 파일처럼 위쪽에 `# 키=값` 모양의 헤더가 있고, 그 아래에 측정 사이트별 표가 온다. 웨이퍼 한 장에 9곳을 잰다.

```text
# TOOL=CDSEM-01
# RECIPE=CD_M1_45NM
# LOT=L2026120101
# WAFER=01
# MEASURED_AT=2026-12-01T06:10:00
SITE,X_MM,Y_MM,CD_NM
1,0.0,0.0,44.90
2,50.0,0.0,45.22
...
```

결함 파일은 반도체 업계에서 쓰는 KLARF 형식을 단순하게 만든 텍스트다. 웨이퍼 정보 줄 다음에 `DefectList`와 `;` 사이에 결함 목록(번호, 좌표, 크기, 분류)이 온다.

```text
ToolId INSP-01;
LotId L2026120102;
WaferId 04;
ResultTimestamp 2026-12-01 11:40:00;
DefectRecordSpec 5 DEFECTID XREL YREL SIZE_UM CLASS ;
DefectList
1 -100822.7 47608.7 0.106 PARTICLE
2 35301.8 137766.4 0.167 RESIDUE
;
EndOfFile;
```

두 형식을 읽는 파서는 `fablab/lib/parsers.py`에 미리 들어 있다. 0장 연습문제 ex02, ex05가 이 파서의 핵심 부분을 직접 써 보는 연습이었다.

### MES DB

Postgres의 `mes` DB에 테이블 다섯 개가 있다.

| 테이블 | 내용 |
|---|---|
| `tools` | 장비 ID, 종류(CDSEM / INSPECTION), 위치(bay) |
| `recipes` | 레시피 ID, 레이어, 목표 CD |
| `spec_limits` | 레시피별 스펙 하한(LSL)과 상한(USL) |
| `lots` | 로트 ID, 제품(`DRAM-A`, `NAND-B`), 레시피, 투입 시각 |
| `wafers` | 로트별 웨이퍼 25장과 슬롯 번호 |

3장에서 이 DB를 resource로 연결하고, 5장에서 다섯 테이블을 모두 레이크하우스로 옮긴다.

### 이상 데이터와 파일 떨어뜨리기

생성기에는 실습을 위한 옵션이 두 가지 더 있다. 지금은 쓰지 않는다.

- `--anomalies`: 측정값 누락, 스펙을 크게 벗어난 값, 하루 늦게 찍힌 측정 시각, 같은 웨이퍼를 다시 잰 `_rescan` 중복 파일을 섞는다. 9장 품질 검사에서 쓴다.
- `drip`: 파일을 한꺼번에 만들지 않고 몇 초에 하나씩 drop 폴더로 옮긴다. 장비가 실제로 파일을 떨어뜨리는 상황을 흉내 낸다. 8장 sensor에서 쓴다.

### 최종 목표

11장까지 마치면 이 데이터가 세 층으로 정리된 레이크하우스가 된다.

| 레이어 | 내용 |
|---|---|
| Bronze | 측정 파일과 MES 테이블을 원본 그대로 Iceberg 테이블에 적재 |
| Silver | 타입 정리, 중복과 결측 제거, 스펙 한계 붙이기 |
| Gold | 웨이퍼별 품질, 로트별 수율, 장비·레시피별 SPC 통계 |

## 실습 환경 구조

실습 환경은 Docker Compose 하나로 띄운다. Dagster까지 모두 컨테이너 안에서 돌기 때문에, 호스트에 Python이나 Postgres를 따로 설치할 필요가 없다.

```mermaid
flowchart LR
    subgraph HOST["Windows 호스트"]
        BR["브라우저"]
        VS["VS Code"]
        LAB["lab/ 폴더"]
    end
    subgraph COMPOSE["docker compose (fablab)"]
        DG["dagster (dg dev, UI 3000)"]
        PG["postgres (mes, dagster, lakekeeper)"]
        S3["rustfs (S3 호환 저장소)"]
        IR["iceberg-rest (Lakekeeper 카탈로그)"]
    end
    BR -->|"localhost:3000"| DG
    VS -->|"파일 편집"| LAB
    LAB ---|"bind mount: /lab"| DG
    DG -->|"MES 조회, 실행 기록"| PG
    DG -->|"테이블 메타데이터"| IR
    DG -->|"데이터 파일"| S3
    IR -->|"카탈로그 저장"| PG
```

| 서비스 | 하는 일 | 처음 쓰는 장 |
|---|---|---|
| `postgres` | DB 서버 하나에 DB 네 개: `mes`(원천), `dagster`(Dagster 실행 기록), `lakekeeper`(카탈로그), `dagster_prod`(11장) | 1장(실행 기록), 3장(MES) |
| `rustfs` | S3 호환 오브젝트 스토리지. Iceberg 데이터 파일이 저장된다. 콘솔 http://localhost:9001 | 4장 |
| `iceberg-rest` | Iceberg REST 카탈로그(Lakekeeper). 테이블 목록과 메타데이터 위치를 관리한다 | 4장 |
| `dagster` | `dg dev`로 Dagster UI와 데몬을 함께 띄운다. UI 3000번, 디버거 5678번 | 1장 |
| `s3-init`, `catalog-migrate`, `catalog-init` | 처음 한 번 버킷과 카탈로그를 준비하고 끝나는 보조 컨테이너 | — |
| `prod-*` | 11장에서 운영형 배포를 흉내 낼 때만 띄운다(`--profile prod`) | 11장 |

RustFS와 Lakekeeper가 왜 필요한지는 4장에서 자세히 다룬다. 지금은 "Dagster 컨테이너 하나가 Postgres, 오브젝트 스토리지, 카탈로그와 이야기한다" 정도로 보면 된다.

### dagster 서비스

`lab/compose.yaml`에서 우리가 가장 자주 만질 `dagster` 서비스는 이렇게 정의돼 있다.

```yaml
  dagster:
    build: ./docker/dagster
    depends_on:
      postgres: { condition: service_healthy }
      catalog-init: { condition: service_completed_successfully }
    environment: *dagster-env
    working_dir: /lab/workspace
    ports: ["127.0.0.1:3000:3000", "127.0.0.1:5678:5678"]
    volumes:
      - ./:/lab
```

- `volumes: - ./:/lab`: 호스트의 `lab/` 폴더 전체를 컨테이너의 `/lab`에 연결(bind mount)한다. VS Code에서 `lab/workspace/src/...`를 고치면 컨테이너 안의 `/lab/workspace/src/...`가 같이 바뀐다. 측정 파일 폴더 `lab/drop`은 `/lab/drop`이 된다.
- `working_dir: /lab/workspace`: `docker compose exec dagster ...`로 명령을 실행하면 이 폴더에서 시작한다.
- `environment: *dagster-env`: 파일 위쪽에 모아 둔 환경 변수 묶음을 그대로 쓴다는 YAML 문법이다. MES 접속 정보(`MES_HOST`, `MES_USER` 등), 측정 파일 폴더(`FABLAB_DROP_DIR`), 카탈로그 주소가 여기에 들어 있다. 3장에서 이 환경 변수를 resource로 읽는다.
- `depends_on`: Postgres가 준비되고 카탈로그 초기화가 끝난 뒤에 시작한다.
- `ports`: 컨테이너의 3000번(UI)과 5678번(디버거) 포트를 호스트에 연다. 앞에 `127.0.0.1:`을 붙여서 내 PC에서만 접속할 수 있게 했다. 이걸 빼면 같은 네트워크의 다른 PC에서도 접속할 수 있다. 특히 디버거 포트는 붙는 쪽이 아무 코드나 실행할 수 있으므로 밖에 열면 안 된다.

비밀번호 같은 값은 `lab/.env` 파일에 있다(`POSTGRES_USER=fab` 등). Compose가 `${POSTGRES_USER}` 자리에 이 값을 채운다. 실습 환경이라 기본값을 그대로 두었을 뿐, 실무에서는 이렇게 하면 안 된다.

### 컨테이너가 시작할 때 하는 일

`dagster` 컨테이너는 시작할 때 `lab/docker/dagster/entrypoint.sh`를 실행한다.

```bash
# 학생 프로젝트를 컨테이너 가상환경에 편집 가능 모드로 설치한다.
# 의존성은 이미지에 모두 들어 있으므로 --no-deps로 빠르게 끝낸다.
uv pip install --quiet --no-deps -e "$WS"

cd "$WS"
exec dg dev --host 0.0.0.0 --port 3000
```

작업 공간(`lab/workspace`)이 있으면 그 프로젝트를 컨테이너의 가상환경에 설치하고 `dg dev`로 Dagster를 띄운다. `-e`는 "편집 가능(editable) 모드"다. 파일을 복사하지 않고 원본 폴더를 가리키게 설치하므로, 소스를 고치면 다시 설치하지 않아도 반영된다.

작업 공간이 아직 없으면 `dg dev`를 띄우지 않고 "start.sh를 먼저 실행하라"는 안내만 출력한 채 기다린다. 그래서 처음 띄울 때는 `start.sh`를 실행한 뒤 컨테이너를 한 번 다시 시작해야 한다.

### start.sh가 준비하는 것

`docker compose exec dagster bash /lab/scripts/start.sh`는 처음 한 번 실습에 필요한 것을 모두 준비한다.

1. `lab/starter`를 `lab/workspace`로 복사한다. 이미 있으면 건드리지 않는다.
2. `lab/drop`이 비어 있으면 측정 파일 7일치(210개)를 만든다(`python -m datagen generate`).
3. MES DB에 테이블을 만들고 채운다(`python -m datagen seed-mes`).
4. 레이크하우스에 `bronze`, `silver`, `gold` namespace를 만든다(4장부터 쓴다).
5. 테이블별 동시 실행 제한(pool)을 미리 만든다(7장, 11장에서 다룬다).

`lab/workspace`는 git에서 제외돼 있다. 그래서 코스 저장소를 `git pull`로 업데이트해도 내 작업과 충돌하지 않는다.

### Dagster의 실행 기록은 Postgres에

Dagster는 run 기록, 이벤트 로그, schedule 상태 같은 것을 **인스턴스 저장소**에 남긴다. 설정 파일은 `lab/docker/dagster/dagster.yaml`이고, 여기서 Postgres의 `dagster` DB를 쓰도록 해 두었다.

```yaml
storage:
  postgres:
    postgres_db:
      hostname:
        env: DAGSTER_PG_HOST
      db_name:
        env: DAGSTER_PG_DB
      username:
        env: DAGSTER_PG_USER
      password:
        env: DAGSTER_PG_PASSWORD
      port: 5432
```

`env: DAGSTER_PG_HOST`는 "값을 여기 적지 말고 환경 변수 `DAGSTER_PG_HOST`에서 읽어라"라는 뜻이다. 3장에서 우리 코드에서도 같은 방식(`dg.EnvVar`)을 쓴다. 덕분에 컨테이너를 지웠다 다시 만들어도 run 기록이 남는다.

## 호스트 `.venv`와 컨테이너 `/opt/venv`

[0장](00-python-101.md#이-코스의-가상환경은-두-개다)에서 "이 코스의 가상환경은 두 개"라고 했다. 이제 실제 구성을 보자.

```mermaid
flowchart TB
    subgraph HOST["Windows 호스트"]
        VS["VS Code: 자동완성, 정의로 이동, 타입 검사"]
        HV["lab/workspace/.venv (Windows용, 1장 Lab에서 직접 만듦)"]
        VS --> HV
    end
    subgraph CT["dagster 컨테이너 (Linux)"]
        DGD["dg dev, dg check, test.sh"]
        CV["/opt/venv (Linux용, 이미지에 들어 있음)"]
        DGD --> CV
    end
    SRC["lab/workspace/src/fablab (같은 소스 파일)"]
    HV -.->|"읽기만"| SRC
    CV -->|"편집 가능 설치(-e)로 실행"| SRC
```

컨테이너의 Dockerfile(`lab/docker/dagster/Dockerfile`)은 가상환경을 작업 공간 **밖**에 만든다.

```dockerfile
# 컨테이너 전용 가상환경. workspace(호스트 폴더) 밖에 둬서
# 호스트에서 만든 Windows용 .venv와 섞이지 않게 한다.
ENV VIRTUAL_ENV=/opt/venv \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy
```

왜 이렇게 했을까? `lab/workspace`는 호스트와 컨테이너가 함께 보는 폴더다. 호스트에서 `lab/workspace/.venv`를 만들면 컨테이너 안에도 `/lab/workspace/.venv`가 보인다. 그런데 그 안에는 Windows 실행 파일(`Scripts/python.exe`)과 Windows용으로 컴파일된 패키지가 들어 있어서 Linux에서는 실행할 수 없다. 만약 컨테이너가 uv의 기본 동작대로 프로젝트 폴더의 `.venv`를 쓰려 하면 둘이 엉킨다. 그래서 `UV_PROJECT_ENVIRONMENT=/opt/venv`로 컨테이너는 항상 `/opt/venv`를 쓰게 고정했다.

정리하면 역할이 이렇게 나뉜다.

| | 호스트 `lab/workspace/.venv` | 컨테이너 `/opt/venv` |
|---|---|---|
| 누가 만드나 | 각자 1장 Lab에서 `uv`로 | Docker 이미지를 만들 때 |
| 운영체제 | Windows | Linux |
| 누가 쓰나 | VS Code(Pylance) | `dg dev`, `dg check`, 채점 테스트 |
| 하는 일 | 자동완성, 타입 검사, 정의로 이동 | 코드 실행 |
| 없으면 | VS Code에 빨간 밑줄이 많아진다. 실행은 문제없다 | 실습 환경이 안 돈다 |

호스트 `.venv`가 꼭 있어야 하는 건 아니다. 하지만 `dg.`을 치면 자동완성이 뜨고, `dg.asset` 위에서 F12를 눌러 Dagster 소스를 열어 볼 수 있다는 건 Dagster를 배울 때 생각보다 큰 도움이 된다. 그리고 0장에서 개념으로만 본 가상환경을 직접 만들어 보는 연습이기도 하다.

`.venv`를 만든 뒤에는 컨테이너에서 `dg` 명령을 실행할 때 다음과 같은 경고가 나올 수 있다.

```text
The active virtual environment does not match the virtual environment found in the project
root directory. This may lead to unexpected behavior when running `dg` commands.
```

`dg`가 프로젝트 폴더에서 `.venv`를 발견했는데 지금 쓰는 가상환경(`/opt/venv`)과 다르다고 알려 주는 것이다. 위에서 설명한 대로 일부러 그렇게 나눈 것이니 무시해도 된다.

## 첫 asset: hello_fab

작업 공간에는 처음부터 asset이 하나 들어 있다. `lab/workspace/src/fablab/defs/hello.py`다.

```python
"""1장에서 UI를 둘러볼 때 materialize해 보는 샘플 asset."""
import dagster as dg


@dg.asset(description="환영 인사를 돌려주는 가장 단순한 asset")
def hello_fab(context: dg.AssetExecutionContext) -> str:
    message = "안녕하세요, 가상 팹에 오신 걸 환영합니다!"
    context.log.info(message)
    return message
```

- `@dg.asset(description=...)`: 이 함수가 asset 하나를 정의한다는 선언이다. [0장](00-python-101.md#인자를-받는-데코레이터-데코레이터-팩토리)에서 본 데코레이터 팩토리 모양이다.
- 함수 이름 `hello_fab`이 asset의 이름(key)이 된다.
- `context: dg.AssetExecutionContext`: Dagster가 실행할 때 넣어 주는 실행 정보다. `context.log.info(...)`로 남긴 로그는 UI의 run 화면에 나온다.
- 반환값 `message`가 이 asset의 데이터다. Dagster가 받아서 저장한다.

2장에서 이 파일을 지우고 측정 데이터를 다루는 진짜 asset을 만든다. 이번 장에서는 이 asset으로 UI를 둘러본다.

## UI 둘러보기

http://localhost:3000 을 열면 Dagster UI가 나온다. 왼쪽 메뉴 중 이번 장에서 볼 곳은 세 군데다. Dagster 버전에 따라 메뉴 이름이나 위치가 조금 다를 수 있다.

| 메뉴 | 볼 수 있는 것 | 해 볼 것 |
|---|---|---|
| **Catalog** | asset 목록. 계보 그래프는 바로 아래 **Lineage** 메뉴 | `hello_fab`을 클릭해 설명을 보고 **Materialize** |
| **Runs** | 실행 기록. run마다 단계별 로그와 걸린 시간 | 방금 만든 run을 열어 `context.log.info`로 남긴 메시지 찾기 |
| **Deployment** | code location 목록과 상태 | `fablab` 옆의 **Reload** 버튼 위치 확인하기 |

materialize가 끝나면 Catalog 화면의 `hello_fab`에 마지막으로 materialize한 시각이 보인다. "이 데이터가 언제 만들어졌나"를 Dagster가 asset 단위로 기억한다는 뜻이다. 앞에서 말한 asset 중심 사고가 UI에 이렇게 드러난다.

Deployment 화면의 Reload는 실습 내내 자주 쓴다. 실습 환경은 Windows 폴더를 컨테이너에 연결해서 쓰는데, 이 방식에서는 파일이 바뀌어도 컨테이너가 변경을 알아채지 못하는 경우가 많다. 코드를 고친 뒤에 UI에 반영되지 않으면 Reload를 누르고, 그래도 안 되면 `docker compose restart dagster`를 실행한다.

## create-dagster: 프로젝트 뼈대를 만드는 도구

`lab/starter`는 미리 만들어 둔 Dagster 프로젝트다. 새 Dagster 프로젝트는 보통 `create-dagster`라는 도구로 만든다. `dotnet new`나 `npm create vite@latest`와 같은 역할이다.

<!-- illustrative -->
```bash
uvx create-dagster project demo
```

`uvx`는 0장에서 본 대로 도구를 설치하지 않고 한 번 실행하는 명령(`npx`와 같은 역할)이다. 이 명령은 `demo` 폴더에 `pyproject.toml`, `src/demo/definitions.py`, 비어 있는 `src/demo/defs/` 폴더, `tests/` 폴더를 만들고 가상환경까지 준비해 준다. `lab/starter`도 이렇게 만든 뼈대에 샘플 asset(`hello.py`)과 파서(`lib/parsers.py`)를 더하고 의존성을 고정한 것이다.

이 코스에서는 모두가 같은 출발점에서 시작하도록 미리 만든 starter를 쓴다. `create-dagster`는 Lab의 "더 해 보기"에서 컨테이너 안 임시 폴더에 직접 실행해 볼 수 있다.

## 명령을 실행하는 곳

실습 명령은 모두 저장소의 `lab` 폴더에서 **PowerShell**로 실행하는 것을 기준으로 쓴다. 명령은 크게 두 종류다.

- `docker compose ...`: 호스트에서 Compose를 다룬다.
- `docker compose exec dagster <명령>`: 컨테이너 안에서 `<명령>`을 실행한다. 작업 폴더는 `/lab/workspace`다.

컨테이너 안에서 여러 명령을 이어서 칠 때는 `docker compose exec dagster bash`로 셸을 하나 열어 두면 편하다.

Git Bash를 쓰는 사람은 한 가지를 주의해야 한다. Git Bash는 `/lab/scripts/start.sh`처럼 `/`로 시작하는 인자를 Windows 경로(`C:/Program Files/Git/lab/...`)로 바꿔 버린다. 명령 앞에 `MSYS_NO_PATHCONV=1`을 붙이면 이 변환을 끈다.

<!-- illustrative -->
```bash
MSYS_NO_PATHCONV=1 docker compose exec dagster bash /lab/scripts/start.sh
```

이 책의 다른 장에서는 이 내용을 다시 설명하지 않는다.

## 정리

- 스크립트를 시각으로 이어 붙인 파이프라인은 순서, 실패, 재실행, 출처를 아무도 관리하지 않는다. 오케스트레이터가 이 관계를 관리한다.
- task 중심은 "무엇을 실행할까", asset 중심은 "무엇이 있어야 하나"를 묻는다. Dagster는 asset 중심이라서 "이 데이터는 최신인가, 어디서 왔나"에 답할 수 있다.
- asset은 데이터, materialize는 그 데이터를 만드는 일, run은 실행 기록이다. resource, IO manager, schedule, sensor 같은 나머지 개념은 장마다 하나씩 익힌다.
- 실습 환경은 Compose로 띄운다. dagster 컨테이너가 Postgres(MES, 실행 기록), RustFS(데이터 파일), Lakekeeper(카탈로그)와 이야기한다. 호스트의 `lab/` 폴더가 컨테이너의 `/lab`이다.
- 호스트 `.venv`는 VS Code를 위해 각자 만들고, 실행은 항상 컨테이너의 `/opt/venv`에서 한다.

## 더 읽을거리

- Dagster 문서: [Dagster concepts](https://dagster.io/docs/getting-started/concepts)
- Dagster 문서: [Quickstart](https://dagster.io/docs/getting-started/quickstart)
- Dagster 문서: [Creating a new Dagster project](https://dagster.io/docs/guides/build/projects/creating-a-new-project)
- Dagster 문서: [Dagster UI](https://dagster.io/docs/guides/operate/webserver)
- Dagster University: [Dagster Essentials](https://courses.dagster.io/courses/dagster-essentials) — Lesson 1(Introduction), Lesson 2(Requirements and installation)
- uv 문서: [Working on projects](https://docs.astral.sh/uv/guides/projects/)

## Lab

[1장 Lab: 실습 환경 띄우고 첫 asset materialize하기](../lab/exercises/ch01/README.md)
