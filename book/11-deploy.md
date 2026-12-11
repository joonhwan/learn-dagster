# 11장. 운영 배포

> 지금까지는 `dg dev` 하나로 모든 것을 띄웠다. 운영에서는 UI, 자동화, 사용자 코드를 서로 다른 프로세스로 나누고, 실행 요청을 대기열에 쌓아 동시에 몇 개까지 돌릴지 제어한다. 이 장에서는 Dagster OSS의 배포 구조를 실습 환경의 `prod` profile로 직접 띄워 보고, 끝으로 데이터가 커졌을 때 Spark와 Pipes로 확장하는 방법을 살펴본다.

## 이 장에서 배우는 것

- Dagster OSS 배포를 이루는 구성 요소(webserver, daemon, 코드 서버, 저장소, run launcher, run coordinator, executor)와 각자 하는 일
- `dagster.yaml`과 `workspace.yaml`을 읽고, compose의 `prod-*` 서비스로 운영형 배포를 띄우는 방법
- run 단위 동시성(`concurrency.runs`), backfill 제한(`tag_concurrency_limits`), step 단위 pool이 각각 무엇을 막는지
- executor(`multiprocess`, `in_process`)의 차이와 `dg dev`에서 운영형으로 바꿀 때 달라지는 점
- Kubernetes와 Dagster+의 배포 방식(소개만), 그리고 Spark와 Pipes로 계산을 바깥에 맡기는 방법

## dg dev는 무엇을 한 번에 띄우고 있었나

1장부터 `dagster` 컨테이너는 `dg dev`를 실행했다(`lab/docker/dagster/entrypoint.sh`). 이 명령 하나가 사실은 여러 프로세스를 함께 띄운다.

- **webserver**: 브라우저로 보는 UI와 GraphQL API
- **daemon**: [8장](08-automation.md)에서 본 sensor, schedule, 자동화 평가, 그리고 run 대기열 처리
- **코드 서버**: 우리 코드(`fablab`)를 불러 두고, 정의 목록을 알려 주고, run을 실행하는 프로세스

개발할 때는 이 편리함이 장점이다. 명령 하나로 모두 뜨고, 코드를 고치면 Reload 한 번으로 반영된다. 하지만 운영에서는 문제가 된다.

- UI를 재시작하려고 해도 daemon까지 함께 내려간다. 그 사이에 sensor tick이 빠진다.
- 새 코드를 배포하려면 전체를 재시작해야 한다.
- 어느 한 부분만 자원을 더 주거나 따로 감시하기 어렵다.

그래서 운영 배포에서는 이 세 역할을 **서로 다른 프로세스(컨테이너)** 로 나눈다.

## Dagster OSS 배포 구조

```mermaid
flowchart LR
    U["브라우저"] --> W["webserver"]
    W -->|"gRPC: 정의 조회"| C["코드 서버 (fablab)"]
    D["daemon"] -->|"gRPC: sensor 평가, run 시작"| C
    W --> P[("Postgres: run 기록, 이벤트 로그, 대기열")]
    D --> P
    C -->|"run launcher가 새 프로세스로"| R["run 프로세스"]
    R --> P
    R --> L["레이크하우스 (Iceberg)"]
```

| 구성 요소 | 하는 일 | 실습 환경 |
|---|---|---|
| webserver | UI를 보여 주고, 사용자의 실행 요청을 받아 대기열에 넣는다 | `prod-webserver` 컨테이너 |
| daemon | sensor, schedule, 자동화를 평가하고, 대기열에서 run을 꺼내 실행시킨다 | `prod-daemon` 컨테이너 |
| 코드 서버 | 사용자 코드를 불러 gRPC 서버로 띄운다. webserver와 daemon은 코드를 직접 import하지 않고 여기에 물어본다 | `prod-codeserver` 컨테이너 |
| 저장소(storage) | run 기록, 이벤트 로그, sensor cursor, schedule 상태, 대기열, pool | Postgres의 `dagster_prod` DB |
| run coordinator | 실행 요청을 바로 실행할지, 대기열에 넣을지 정한다 | `QueuedRunCoordinator` |
| run launcher | 대기열에서 나온 run을 어디서 어떻게 띄울지 정한다 | `DefaultRunLauncher` (코드 서버 안의 새 프로세스) |
| executor | run 하나 안에서 step들을 어떻게 실행할지 정한다 | 기본 `multiprocess` |

webserver와 daemon이 사용자 코드를 직접 import하지 않는다는 점이 이 구조의 핵심이다. 그래서 사용자 코드에 import 오류가 있어도 UI와 daemon은 살아 있고, 코드 서버만 고쳐서 다시 띄우면 된다. [10장](10-components.md)에서 말한 "코드 로케이션마다 의존성을 따로 가질 수 있다"도 이 구조 덕분이다. 로케이션마다 코드 서버가 따로 뜨기 때문이다.

C# 개발자에게 익숙한 그림으로 바꾸면, 코드 서버는 플러그인을 별도 프로세스로 띄우고 gRPC로 통신하는 구조와 같다. 호스트(webserver, daemon)는 플러그인(사용자 코드)이 어떤 라이브러리를 쓰는지 몰라도 된다.

## 실습의 운영형 구성: compose prod profile

`lab/compose.yaml` 아래쪽에 11장에서 쓰는 서비스 세 개가 있다. `profiles: ["prod"]`가 붙어 있어서 평소의 `docker compose up -d`로는 뜨지 않고, `--profile prod`를 줄 때만 뜬다.

```yaml
  prod-codeserver:
    profiles: ["prod"]
    build: ./docker/dagster
    entrypoint: ["bash", "/lab/docker/prod/run.sh", "codeserver"]
    environment: &prod-env
      <<: *dagster-env
      DAGSTER_HOME: /lab/docker/prod
      DAGSTER_PG_DB: dagster_prod
    working_dir: /lab/workspace
    volumes: ["./:/lab"]
    depends_on:
      catalog-init: { condition: service_completed_successfully }

  prod-webserver:
    profiles: ["prod"]
    build: ./docker/dagster
    entrypoint: ["bash", "/lab/docker/prod/run.sh", "webserver"]
    environment: *prod-env
    ports: ["127.0.0.1:3001:3000"]
    volumes: ["./:/lab"]
    depends_on: [prod-codeserver]

  prod-daemon:
    profiles: ["prod"]
    build: ./docker/dagster
    entrypoint: ["bash", "/lab/docker/prod/run.sh", "daemon"]
    environment: *prod-env
    volumes: ["./:/lab"]
    depends_on: [prod-codeserver]
```

- 세 서비스 모두 같은 이미지(`./docker/dagster`)를 쓰고, 실행하는 명령만 다르다.
- `environment: &prod-env` / `<<: *dagster-env`: YAML의 앵커(`&`)와 병합(`<<: *`) 문법이다. 개발용 `dagster` 서비스의 환경 변수를 모두 가져온 뒤 두 개만 덮어쓴다. C#의 설정 상속(`appsettings.Production.json`이 `appsettings.json`을 덮어쓰는 것)과 비슷하다.
- `DAGSTER_HOME: /lab/docker/prod`: Dagster 인스턴스 설정(`dagster.yaml`)을 읽을 폴더다. 개발용은 `/lab/docker/dagster`다.
- `DAGSTER_PG_DB: dagster_prod`: 실행 기록을 저장할 DB를 개발용(`dagster`)과 나눴다. 그래서 3001번 UI에는 3000번에서 돌린 run이 보이지 않는다.
- `ports: ["127.0.0.1:3001:3000"]`: 운영형 UI는 호스트의 3001번 포트로 연다. 개발용 3000번과 동시에 띄울 수 있다.

### 무엇을 공유하고 무엇을 나눴나

| 항목 | 개발(`dagster`) | 운영형(`prod-*`) |
|---|---|---|
| 사용자 코드 | `lab/workspace` | **같다** (`run.sh`가 `lab/workspace`를 설치) |
| 레이크하우스, MES, drop 폴더 | Lakekeeper, RustFS, `mes`, `/lab/drop` | **같다** |
| Dagster 실행 기록·sensor 상태·pool | Postgres `dagster` | Postgres `dagster_prod` (따로) |
| 인스턴스 설정 | `docker/dagster/dagster.yaml` | `docker/prod/dagster.yaml` |

레이크하우스는 공유하지만 pool은 따로라는 점을 꼭 기억하자. [7장](07-partitions.md)에서 같은 Iceberg 테이블에 두 작업이 동시에 커밋하면 충돌(409)이 난다고 했다. pool은 인스턴스(DB)마다 따로 세기 때문에, 개발용 UI와 운영형 UI에서 **같은 파티션을 동시에** 실행하면 pool이 막아 주지 못한다. 실습에서는 한쪽에서만 실행하자. 실무에서는 애초에 개발 환경과 운영 환경이 서로 다른 레이크하우스(또는 다른 namespace)를 쓰게 만든다.

### 컨테이너마다 실행하는 명령: run.sh

`lab/docker/prod/run.sh`는 짧다.

```bash
uv pip install --quiet --no-deps -e /lab/datagen -e /lab/workspace
case "${1:?codeserver|webserver|daemon}" in
  codeserver) exec dagster api grpc --module-name fablab.definitions --attribute defs --host 0.0.0.0 --port 4000 ;;
  webserver)  exec dagster-webserver -w /lab/docker/prod/workspace.yaml -h 0.0.0.0 -p 3000 ;;
  daemon)     exec dagster-daemon run -w /lab/docker/prod/workspace.yaml ;;
esac
```

- 코드 서버: `dagster api grpc`가 `fablab.definitions` 모듈의 `defs`를 불러 4000번 포트에서 gRPC 서버로 띄운다. 9장의 디버깅 명령에서 본 `-m fablab.definitions -a defs`와 같은 지정 방식이다.
- webserver와 daemon: 둘 다 `-w workspace.yaml`로 코드 서버가 어디 있는지 알아낸다.

`workspace.yaml`은 코드 서버의 주소만 적어 둔 파일이다.

```yaml
# webserver와 daemon이 사용자 코드를 찾는 곳: 코드 서버(gRPC) 주소
load_from:
  - grpc_server:
      host: prod-codeserver
      port: 4000
      location_name: fablab
```

`host: prod-codeserver`는 compose 서비스 이름이다. 같은 compose 네트워크 안에서는 서비스 이름이 곧 호스트 이름이 된다. `location_name: fablab`이 UI의 **Deployment → Code locations** 탭에 보이는 코드 로케이션 이름이다(개발용 `dg dev`에서는 `workspace`라는 이름으로 보였다). 10장에서 말한 "코드 로케이션을 여러 개로 나누기"는 이 목록에 `grpc_server` 항목을 더 적는 것이다.

## dagster.yaml 읽기

운영형 인스턴스 설정 `lab/docker/prod/dagster.yaml`을 구역별로 보자.

### 저장소

```yaml
storage:
  postgres:
    postgres_db:
      hostname: { env: DAGSTER_PG_HOST }
      db_name: { env: DAGSTER_PG_DB }
      username: { env: DAGSTER_PG_USER }
      password: { env: DAGSTER_PG_PASSWORD }
      port: 5432
```

run 기록, 이벤트 로그, schedule·sensor 상태를 Postgres에 저장한다. `{ env: ... }`는 값을 환경 변수에서 읽으라는 뜻이다. 3장의 `dg.EnvVar`와 같은 발상으로, 비밀번호를 파일에 직접 적지 않는다. 개발용 `dagster.yaml`도 Postgres를 쓰지만 DB 이름이 다르다.

운영에서 저장소는 SQLite가 아니라 Postgres 같은 DB여야 한다. webserver, daemon, run 프로세스가 **동시에** 같은 저장소에 쓰기 때문이다.

### 대기열과 run launcher

```yaml
# 실행 요청은 대기열에 쌓였다가 daemon이 꺼내 실행한다.
run_coordinator:
  module: dagster.core.run_coordinator
  class: QueuedRunCoordinator

# run 하나는 코드 서버 컨테이너 안의 새 프로세스로 실행된다.
run_launcher:
  module: dagster.core.launcher
  class: DefaultRunLauncher
```

- **run coordinator**(`QueuedRunCoordinator`): UI에서 Materialize를 누르거나 sensor가 `RunRequest`를 내면, run은 바로 시작되지 않고 대기열에 `QUEUED` 상태로 들어간다. daemon이 대기열을 보다가 동시성 제한에 여유가 있으면 꺼내서 실행시킨다.
- **run launcher**(`DefaultRunLauncher`): 꺼낸 run을 실제로 띄우는 방법이다. 기본 launcher는 코드 서버에게 "이 run을 새 프로세스로 실행해 달라"고 요청한다. 그래서 run 프로세스는 `prod-codeserver` 컨테이너 안에서 돈다. Kubernetes에서는 이 자리에 run마다 Pod를 띄우는 launcher를, Docker 환경에서는 run마다 컨테이너를 띄우는 launcher를 쓸 수 있다.

### 동시성

```yaml
concurrency:
  # run 단위: 동시에 4개까지. backfill run은 대기열을 다 차지하지 않도록 2개까지만.
  runs:
    max_concurrent_runs: 4
    tag_concurrency_limits:
      - key: dagster/backfill
        limit: 2
  # step 단위: Iceberg 테이블마다 pool 하나, pool당 동시에 한 step만
  pools:
    default_limit: 1
```

이 구역은 다음 절에서 자세히 본다.

### run 모니터링

```yaml
# 실행이 오래 멈춰 있으면 감지해서 정리한다.
run_monitoring:
  enabled: true
  start_timeout_seconds: 180
```

run 프로세스가 시작하다가 죽거나(컨테이너 재시작, 메모리 부족), 시작 상태에서 180초 넘게 진행이 없으면 daemon이 그 run을 실패로 정리한다. 이게 없으면 죽은 run이 "STARTED" 상태로 영원히 남아 동시성 자리를 차지할 수 있다.

## 실행 요청이 run이 되기까지

운영형 배포에서 run 하나는 다음 상태를 거친다. 3001번 UI의 Runs 화면에서 이 순서대로 바뀌는 것을 볼 수 있다.

```mermaid
flowchart LR
    Q["QUEUED: 대기열"] -->|"daemon이 꺼냄 (동시성 여유 있을 때)"| S1["STARTING: 프로세스 띄우는 중"]
    S1 --> S2["STARTED: step 실행 중"]
    S2 --> OK["SUCCESS"]
    S2 --> F["FAILURE"]
```

`QUEUED`에 머무는 시간이 길다면 동시성 제한에 걸렸거나 daemon이 멈춘 것이다. daemon이 살아 있는지는 UI의 **Deployment → Daemons** 탭에서, pool별로 몇 개의 step이 돌고 기다리는지는 **Deployment → Concurrency** 탭에서 볼 수 있다. 지금 인스턴스가 읽은 `dagster.yaml` 내용은 **Deployment → Configuration** 탭(읽기 전용)에서 확인한다.

## 동시성 제어: 세 겹

동시에 몇 개를 실행할지 정하는 장치는 세 층에 있다.

| 층 | 설정 | 무엇을 센다 | 왜 필요한가 |
|---|---|---|---|
| run | `concurrency.runs.max_concurrent_runs` | 동시에 `STARTED`인 run 수 | 서버 자원(CPU, 메모리, DB 연결)을 넘지 않게 |
| run (태그별) | `concurrency.runs.tag_concurrency_limits` | 특정 태그가 붙은 run 수 | backfill이 자리를 다 차지하지 않게 |
| step | `concurrency.pools` + asset의 `pool=` | pool별로 동시에 실행 중인 step 수 | 같은 Iceberg 테이블에 동시에 커밋하지 않게(7장) |

### backfill은 왜 따로 제한하나

7장에서 7일치를 backfill하면 run이 7개 생겼다. `max_concurrent_runs: 4`만 있으면 backfill run 네 개가 자리를 모두 차지하고, 그동안 sensor가 새 파일 때문에 요청한 run은 대기열에서 기다린다. 새 데이터는 몇 분 안에 들어와야 하는데, 지난 데이터 다시 만들기 때문에 늦어지는 셈이다.

Dagster는 backfill이 만든 run에 `dagster/backfill` 태그를 붙인다. `tag_concurrency_limits`로 이 태그가 붙은 run을 2개까지만 허용하면, backfill이 아무리 커도 나머지 두 자리는 sensor와 schedule이 쓸 수 있다.

### 옛 설정 방식과 섞지 말 것

예전 문서와 예제에서는 run 동시성을 run coordinator의 설정으로 적었다.

<!-- illustrative -->
```yaml
run_coordinator:
  module: dagster.core.run_coordinator
  class: QueuedRunCoordinator
  config:
    max_concurrent_runs: 4     # 옛 방식
```

지금은 `concurrency.runs` 아래에 적는 방식이 권장이다. 두 곳에 함께 적으면 Dagster가 설정 오류를 낸다. 인터넷에서 찾은 예제를 붙여 넣을 때 특히 조심하자.

### pool은 인스턴스마다 미리 만들어 둔다

7장에서 본 `lab/scripts/init_pools.sh`는 테이블마다 pool을 미리 만든다. pool은 처음 쓰일 때 자동으로 생기지만, 여러 run이 동시에 처음 쓰면 같은 pool을 두 번 만들려다 실패할 수 있기 때문이다. 운영형 인스턴스는 저장소(`dagster_prod`)가 따로이므로 pool도 따로 만들어야 한다. Lab에서 운영형 daemon 컨테이너 안에서 이 스크립트를 한 번 실행한다.

## executor: run 안에서 step을 어떻게 돌리나

run coordinator와 launcher가 "run을 언제, 어디서" 띄울지 정한다면, **executor**는 "run 하나 안에서 step들을 어떻게" 실행할지 정한다. step은 asset 하나(또는 multi_asset 하나)를 materialize하는 단위다. `daily_measurement_job`은 step이 일곱 개다(Bronze 2, Silver 2, Gold 3).

| executor | 동작 | 언제 |
|---|---|---|
| `multiprocess` (기본) | step마다 하위 프로세스를 띄운다. 의존성이 없는 step은 동시에 돈다 | 대부분의 경우. step 하나가 죽어도 run 프로세스는 산다 |
| `in_process` | 모든 step을 run 프로세스 안에서 차례로 실행한다 | 디버깅(9장), step이 아주 많고 짧아서 프로세스 띄우는 비용이 아까울 때 |

[9장](09-reliability.md)에서 디버거를 붙일 때 run config로 executor를 바꿨다.

<!-- illustrative -->
```json
{"execution": {"config": {"in_process": {}}}}
```

job 정의에서 executor를 고정할 수도 있다.

<!-- illustrative -->
```python
daily_measurement_job = dg.define_asset_job(
    name="daily_measurement_job",
    selection=...,
    executor_def=dg.in_process_executor,
)
```

`multiprocess` executor도 run 하나 안에서 동시에 띄울 하위 프로세스 수를 설정으로 제한할 수 있다. 이 제한과 pool, run 동시성은 각각 다른 것을 센다는 점을 표로 정리해 두자.

| 무엇을 제한하나 | 범위 |
|---|---|
| 동시에 도는 run 수 | 인스턴스 전체 (`concurrency.runs`) |
| run 하나 안에서 동시에 도는 step 수 | run 하나 (executor 설정) |
| 같은 자원(pool)을 쓰는 step 수 | 인스턴스 전체, run을 넘어서 (`concurrency.pools`) |

## dg dev와 무엇이 달라졌나

| 항목 | `dg dev` (개발) | 운영형 (`prod-*`) |
|---|---|---|
| 프로세스 | 명령 하나가 모두 띄움 | webserver, daemon, 코드 서버가 각자 컨테이너 |
| 코드 반영 | Reload 한 번 | 코드 서버를 다시 띄운 뒤 Reload |
| run coordinator, run 동시성, run 모니터링 | `dagster.yaml`에 적지 않음(Dagster 기본값을 씀) | `QueuedRunCoordinator`, run·backfill 동시성 제한, `run_monitoring`을 명시 |
| 디버깅 | 쉽다(9장) | 로그와 이벤트 기록 위주 |

운영형에서 코드를 고쳤다면 코드 서버 컨테이너를 다시 띄워야 새 코드가 반영된다. webserver와 daemon은 그대로 두어도 된다. 이렇게 코드 배포와 플랫폼 운영을 분리할 수 있다는 게 이 구조의 가장 큰 장점이다.

## 더 큰 배포: Kubernetes와 Dagster+ (실습으로 검증하지 않음)

이 절의 내용은 소개만 한다. 실습 환경에서 띄워 확인하지 않았다.

### Kubernetes

Dagster는 공식 Helm chart를 제공한다. 구조는 이 장의 compose 구성과 같고, 컨테이너가 Kubernetes 리소스로 바뀐다.

- webserver와 daemon은 각각 Deployment로 뜬다.
- 사용자 코드는 "user code deployment"로 뜬다. 코드 로케이션마다 이미지가 따로라서, 팀마다 자기 이미지를 빌드해 배포한다.
- run launcher로 `K8sRunLauncher`를 쓰면 run마다 Kubernetes Job(Pod)이 뜬다. run마다 CPU·메모리를 따로 줄 수 있고, run이 끝나면 자원이 반납된다.
- step마다 Pod를 띄우는 executor(`k8s_job_executor`)도 있다. 무거운 step만 큰 Pod에서 돌리고 싶을 때 쓴다.

사내에 Kubernetes 클러스터가 있다면 가장 자연스러운 운영 방식이다.

### Dagster+

Dagster를 만든 회사가 운영하는 관리형 서비스다. 두 가지 방식이 있다.

| 방식 | 제어 영역(UI, 실행 기록, 스케줄링) | 사용자 코드와 데이터 |
|---|---|---|
| Serverless | Dagster+ | Dagster+가 관리하는 인프라에서 실행 |
| Hybrid | Dagster+ | **우리 인프라**에서 실행. 우리 쪽에 agent를 띄워 둔다 |

Hybrid에서는 계측 데이터와 사용자 코드가 우리 네트워크를 떠나지 않는다. agent가 Dagster+에서 할 일을 받아 와서 우리 인프라에서 run을 띄우는 구조다. 팹 데이터처럼 보안 요구가 강한 환경에서는 OSS 직접 운영이나 Hybrid가 현실적인 선택지다. 6장에서 언급한 컬럼 단위 계보 그래프 같은 일부 UI 기능은 Dagster+에서만 제공된다.

## 규모가 커지면: Spark, Pipes로 확장하기

이 절은 책에서만 다룬다. Lab은 없다. 코드는 모두 개념을 보여 주려고 쓴 예시이고, 실습 환경에서 실행해 확인하지 않았다.

### pandas가 버티지 못하는 순간

이 코스의 asset은 모두 pandas DataFrame을 주고받는다. IO manager가 Iceberg 파티션 하나를 통째로 메모리에 읽어 asset 함수에 넘기고, 함수가 돌려준 DataFrame을 통째로 쓴다. 하루치 30개 파일, 수백 행이면 아무 문제가 없다.

실제 팹 데이터로 가면 사정이 다르다. CD-SEM 한 대가 하루에 측정하는 사이트 수, 결함 검사 장비가 웨이퍼 한 장에서 찾는 결함 좌표 수를 생각해 보면 하루치가 수천만 행이 되는 날이 온다. 몇 년치 SPC를 다시 계산하는 backfill이라면 더하다. 이때 생기는 문제는 대개 이렇다.

- 파티션 하나가 run 프로세스의 메모리에 다 들어가지 않는다.
- 단일 프로세스라서 CPU 코어를 하나밖에 못 쓴다.
- 계산 시간이 길어져 run 하나가 몇 시간씩 자리를 차지한다.

데이터를 Iceberg에 담아 둔 덕분에 선택지가 있다. Spark는 Iceberg를 기본으로 읽고 쓸 수 있고, 우리가 쓰는 REST 카탈로그(Lakekeeper)에도 그대로 붙는다. 테이블과 카탈로그는 그대로 두고 **계산 엔진만** pandas에서 Spark로 바꿀 수 있다.

<!-- illustrative -->
```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("silver_cd_measurements")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "rest")
    .config("spark.sql.catalog.lake.uri", "http://iceberg-rest:8181/catalog")
    .config("spark.sql.catalog.lake.warehouse", "fablab")
    .getOrCreate()
)
bronze = spark.table("lake.bronze.cd_measurements").where("drop_date = DATE '2026-12-01'")
```

Spark 세션에 Iceberg 카탈로그를 등록하면 4장에서 DuckDB로 조회하던 그 테이블을 Spark SQL로 읽을 수 있다(실제로 쓰려면 Iceberg Spark 런타임 jar와 S3 설정이 더 필요하다).

### Dagster에서 Spark를 쓰는 두 가지 방법

| 방법 | 계산이 도는 곳 | 특징 |
|---|---|---|
| Spark를 resource로 | run 프로세스 안 (로컬 Spark 또는 원격 클러스터에 붙는 클라이언트) | `dagster-pyspark`의 resource로 SparkSession을 주입받는다. 구조가 단순하다 |
| **Dagster Pipes** | Dagster 바깥 (Databricks, EMR, `spark-submit`, Kubernetes Pod 등) | Dagster는 실행을 시키고 결과 보고를 받는다. 계산 환경을 자유롭게 고를 수 있다 |

규모가 정말 커지면 보통 두 번째로 간다. 이미 사내에 Spark 클러스터나 Databricks가 있다면, 그 위에서 도는 Spark 작업을 Dagster의 asset으로 감싸는 방식이다.

### Pipes: 계산은 바깥에서, 계보와 메타데이터는 Dagster에

**Dagster Pipes**는 Dagster 바깥에서 도는 프로세스와 Dagster가 주고받는 작은 규약이다. Dagster 쪽은 바깥 작업을 시작시키면서 "이 asset의 이 파티션을 만들어 달라"는 정보를 넘기고, 바깥 작업은 로그와 메타데이터(행 수 등)를 Dagster로 돌려보낸다. 그래서 계산은 Spark 클러스터에서 하더라도 asset 계보, 파티션, 체크, 메타데이터, 로그는 지금까지처럼 Dagster UI에 남는다.

Dagster 쪽(오케스트레이션) 코드는 이런 모양이다.

<!-- illustrative -->
```python
@dg.asset(
    key=["silver", "cd_measurements"],
    deps=[["bronze", "cd_measurements"], ["bronze", "mes_spec_limits"]],
    partitions_def=daily_partitions,
    pool=lake_pool("silver", "cd_measurements"),
)
def silver_cd_measurements_spark(context: dg.AssetExecutionContext,
                                 pipes_subprocess_client: dg.PipesSubprocessClient):
    return pipes_subprocess_client.run(
        command=["spark-submit", "jobs/silver_cd.py", "--day", context.partition_key],
        context=context,
    ).get_materialize_result()
```

- 상류 값을 인자로 받지 않고 `deps`로만 적었다. 데이터는 Spark가 Iceberg에서 직접 읽으므로 IO manager를 거치지 않는다.
- `PipesSubprocessClient`는 바깥 작업을 하위 프로세스로 실행하는 Pipes 클라이언트다. 3장의 resource처럼 `pipes_subprocess_client`라는 이름으로 등록해 두고 인자로 받는다. 여기서는 `spark-submit`을 부른다. Databricks, EMR, Kubernetes용 클라이언트도 같은 모양으로 쓴다(`dagster-databricks`, `dagster-aws`, `dagster-k8s` 패키지).
- 파티션 키를 명령 인자로 넘겼다. 7장의 파티션, 7·11장의 pool은 그대로 쓸 수 있다. 같은 Iceberg 테이블에 동시에 커밋하면 안 된다는 사정은 Spark에서도 같기 때문이다.
- `get_materialize_result()`: 바깥 작업이 보고한 메타데이터를 materialize 결과로 돌려준다.

바깥(Spark 작업) 쪽 코드는 `dagster-pipes`라는 가벼운 패키지만 있으면 된다. Dagster 본체를 설치할 필요가 없다.

<!-- illustrative -->
```python
# jobs/silver_cd.py  (Spark 클러스터에서 실행)
from dagster_pipes import open_dagster_pipes
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # Iceberg 카탈로그 설정은 위 예시와 같다

with open_dagster_pipes() as pipes:
    day = pipes.partition_key
    pipes.log.info(f"{day} Silver 정제 시작")
    df = spark.table("lake.bronze.cd_measurements").where(f"drop_date = DATE '{day}'")
    cleaned = df.dropna(subset=["cd_nm"]).dropDuplicates(["lot_id", "wafer_id", "site", "measured_at"])
    cleaned.writeTo("lake.silver.cd_measurements").overwritePartitions()
    pipes.report_asset_materialization(metadata={"row_count": cleaned.count()})
```

- `open_dagster_pipes()`: Dagster가 넘겨준 정보(파티션 키 등)를 읽고, 보고 채널을 연다. `with` 블록이라 끝나면 정리된다. `pipes.partition_key`로 Dagster가 실행한 파티션을 알 수 있어서, 위의 `--day` 인자 없이도 날짜를 얻을 수 있다.
- `pipes.log.info(...)`: 여기서 남긴 로그가 Dagster run 화면에 나온다.
- `pipes.report_asset_materialization(metadata=...)`: 행 수 같은 메타데이터를 Dagster에 보고한다. 6장의 `dagster/row_count`도 이렇게 보낼 수 있다.

Pipes는 Spark 전용이 아니다. 사내의 C# 배치 프로그램이나 장비 벤더가 준 분석 도구도 Pipes 규약만 따르면 asset으로 감쌀 수 있다(Pipes가 주고받는 메시지 형식은 문서로 공개된 JSON 규약이다). Python 바깥 세계를 Dagster 계보 안으로 끌어들이는 다리라고 생각하면 된다.

### 언제 넘어갈까

- 먼저 pandas 안에서 할 수 있는 것을 한다. 파티션을 더 잘게 나누거나(날짜 × 장비, 7장), 필요한 컬럼만 읽거나, pandas 대신 Polars/DuckDB를 쓰는 것만으로 꽤 버틸 수 있다.
- 파티션 하나가 단일 서버 메모리를 넘거나, backfill 시간이 운영에 지장을 줄 때 Spark를 검토한다.
- 사내에 이미 Spark 클러스터나 Databricks가 있다면 처음부터 Pipes로 감싸는 것도 좋다. 이때 Spark 작업이 도는 환경은 10장에서 본 대로 별도 코드 로케이션으로 나누면 의존성이 섞이지 않는다.

어느 경우든 Iceberg 테이블과 asset key는 바뀌지 않는다. 그래서 Silver 하나만 Spark로 바꾸고 나머지는 pandas로 두는 식의 점진적인 이전이 가능하다. 이 코스에서 asset 중심으로, 그리고 오픈 테이블 포맷 위에 파이프라인을 만든 이유가 여기서 다시 드러난다.

## 정리

- `dg dev`는 webserver, daemon, 코드 서버를 한 번에 띄운다. 운영에서는 이 셋을 나눠서 각각 재시작하고 확장한다.
- webserver와 daemon은 사용자 코드를 직접 import하지 않고 코드 서버에 gRPC로 묻는다(`workspace.yaml`). 그래서 코드 오류가 플랫폼 전체를 멈추지 않는다.
- `dagster.yaml`에서 저장소(Postgres), run coordinator(대기열), run launcher(run을 띄우는 곳), 동시성, run 모니터링을 정한다.
- 동시성은 세 겹이다. run 수(`max_concurrent_runs`), 태그별 run 수(backfill 제한), step 단위 pool(Iceberg 커밋 충돌 방지). pool은 인스턴스마다 따로다.
- executor는 run 안의 step 실행 방식이다. 기본은 `multiprocess`, 디버깅에는 `in_process`.
- Kubernetes(Helm, run마다 Pod)와 Dagster+(Serverless, Hybrid)는 같은 구조를 다른 인프라에 올린 것이다.
- 데이터가 커지면 테이블과 asset key는 두고 계산 엔진만 Spark로 바꾼다. Pipes로 바깥 계산을 감싸면 계보와 메타데이터는 Dagster에 남는다.

## 더 읽을거리

- Dagster 문서: [OSS deployment architecture](https://dagster.io/docs/deployment/oss/oss-deployment-architecture)
- Dagster 문서: [Deploying with Docker Compose](https://dagster.io/docs/deployment/oss/deployment-options/docker)
- Dagster 문서: [dagster.yaml reference](https://dagster.io/docs/deployment/oss/dagster-yaml)
- Dagster 문서: [Managing concurrency](https://dagster.io/docs/guides/operate/managing-concurrency)
- Dagster 문서: [Run executors](https://dagster.io/docs/guides/operate/run-executors)
- Dagster 문서: [Deploying on Kubernetes](https://dagster.io/docs/deployment/oss/deployment-options/kubernetes)
- Dagster 문서: [Dagster+](https://dagster.io/docs/deployment/dagster-plus)
- Dagster 문서: [Dagster Pipes](https://dagster.io/docs/guides/build/external-pipelines)
- Dagster 문서: [PySpark 통합](https://dagster.io/docs/integrations/libraries/spark)

## Lab

[11장 Lab: 운영형 배포 띄워 보기](../lab/exercises/ch11/README.md)
