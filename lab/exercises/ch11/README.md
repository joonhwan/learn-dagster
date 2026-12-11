# 11장 Lab: 운영형 배포 띄워 보기

## 목표

compose의 `prod` profile로 webserver, daemon, 코드 서버를 각각 다른 컨테이너로 띄웁니다. 그 위에서 run이 대기열을 거쳐 실행되는 과정(QUEUED → STARTING → STARTED → SUCCESS)을 보고, run 동시성 제한과 backfill 제한이 실제로 어떻게 걸리는지 확인합니다.

```
브라우저 ──▶ prod-webserver (localhost:3001) ─┐
            prod-daemon ───────────────────────┼─ gRPC ─▶ prod-codeserver (fablab, :4000)
                                               └──▶ Postgres dagster_prod
```

이 장은 코드를 바꾸지 않습니다. 채점 테스트도 없습니다. 아래 "확인"의 기준을 눈으로 확인하면 끝입니다.

## 시작 상태

10장 Lab을 끝낸 상태에서 시작합니다. 운영형 코드 서버는 `lab/workspace`의 코드를 그대로 불러오므로, 작업 공간이 깨져 있으면 코드 서버도 뜨지 않습니다. 10장을 못 끝냈으면 10장 정답으로 맞추세요.

```powershell
cd lab
docker compose exec dagster bash /lab/scripts/catchup.sh ch10
```

> **앞 장을 건너뛰고 왔다면**: `catchup.sh`는 코드만 맞춥니다. 레이크에는 6장까지의 partition 없는 테이블이, drop 폴더에는 5·6장의 이상 데이터가 남아 있을 수 있습니다. 그러면 run이 실패합니다. 아래 명령으로 레이크와 drop 폴더를 깨끗하게 만들고 MES 테이블을 다시 채운 뒤 시작하세요.
>
> ```powershell
> docker compose exec dagster bash /lab/scripts/fresh_lake.sh
> ```

개발용 `dagster` 서비스(3000번)는 켜 둔 채로 진행해도 됩니다. 다만 **두 UI에서 같은 파티션을 동시에 실행하지 마세요.** 레이크하우스는 함께 쓰지만 pool은 인스턴스마다 따로 세기 때문에, 같은 Iceberg 테이블에 동시에 커밋하다 충돌(409)이 날 수 있습니다. 이 Lab에서는 3001번 UI에서만 실행합니다.

## 단계

### 1. 운영형 서비스 띄우기

```powershell
docker compose --profile prod up -d
```

처음 실행하면 `prod-*` 서비스가 쓸 이미지를 빌드하느라 시간이 조금 걸릴 수 있습니다. 끝나면 컨테이너 상태를 봅니다.

```powershell
docker compose --profile prod ps
```

`prod-codeserver`, `prod-webserver`, `prod-daemon` 세 개가 `running`이어야 합니다. 셋 중 하나가 계속 재시작되면 로그를 봅니다.

```powershell
docker compose --profile prod logs prod-codeserver --tail 50
```

### 2. 운영형 인스턴스에 pool 만들기

운영형 인스턴스는 저장소(Postgres `dagster_prod`)가 따로라서, 개발 환경에서 `start.sh`가 만든 pool이 없습니다. backfill로 여러 run이 동시에 처음 pool을 쓰다가 실패하지 않도록 미리 만들어 둡니다.

```powershell
docker compose --profile prod exec prod-daemon bash /lab/scripts/init_pools.sh
```

`✔ concurrency pool 준비 완료`가 나오면 됩니다. `prod-daemon` 컨테이너는 `DAGSTER_HOME=/lab/docker/prod`로 떠 있으므로 이 명령은 운영형 인스턴스에 pool을 만듭니다.

### 3. 3001번 UI 둘러보기

http://localhost:3001 을 엽니다.

1. **Deployment → Code locations**: 코드 로케이션 이름이 `fablab`입니다(`workspace.yaml`의 `location_name`). 개발용 UI(3000번)에서는 `workspace`였습니다.
2. **Deployment → Daemons**: daemon 목록(스케줄러, sensor, 대기열 처리 등)이 모두 정상인지 봅니다.
3. **Deployment → Configuration**: 인스턴스 설정이 읽기 전용으로 보입니다. `run_coordinator`가 `QueuedRunCoordinator`이고, `concurrency.runs.max_concurrent_runs`가 4인지 찾아봅니다.
4. **Deployment → Concurrency**: pool 목록에 `lake__bronze__cd_measurements` 같은 pool이 한도 1로 있는지 봅니다.
5. **Runs**: 비어 있습니다. 실행 기록 DB가 개발용과 다르기 때문입니다.
6. **Automation**: sensor와 schedule이 모두 꺼져 있는지 확인합니다. 켜져 있는 것이 있으면 이 Lab 동안은 꺼 둡니다(예상치 못한 run이 끼어들지 않게).

### 4. 파티션 하나 실행하고 상태 변화 보기

**Jobs**에서 `daily_measurement_job`을 열고 파티션 `2026-12-04` 하나를 실행합니다. 곧바로 **Runs**로 가서 run 상태가 바뀌는 순서를 봅니다.

- `QUEUED`: 대기열에 들어갔습니다. webserver는 run을 직접 시작하지 않습니다.
- `STARTING` → `STARTED`: daemon이 대기열에서 꺼내 코드 서버에 실행을 맡겼습니다.
- `SUCCESS`: 일곱 step이 모두 끝났습니다.

daemon이 대기열을 처리하는 로그도 봅니다.

```powershell
docker compose --profile prod logs prod-daemon --tail 30
```

run 화면에서 step들이 어떻게 실행됐는지도 봅니다. 기본 executor(`multiprocess`)라서 서로 의존하지 않는 step(예: Bronze CD와 Bronze 결함)은 동시에 시작합니다.

### 5. backfill로 동시성 제한 보기

같은 job 화면에서 파티션 7개(`2026-12-01`~`2026-12-07`)를 골라 backfill을 실행합니다. **Runs**에서 다음을 확인합니다.

- 진행 중(STARTED/STARTING) run은 **최대 2개**입니다. `max_concurrent_runs`는 4지만, backfill run에는 `dagster/backfill` 태그가 붙어 있고 이 태그는 2개로 제한돼 있기 때문입니다.
- 나머지는 `QUEUED`로 기다립니다. run 하나를 열어 태그에 `dagster/backfill`이 있는지 봅니다.
- 진행 중인 run 두 개가 같은 테이블을 쓰는 step에 이르면, 한쪽 step은 pool 자리가 날 때까지 기다립니다. **Deployment → Concurrency**에서 pool별로 실행 중인 step과 기다리는 step을 볼 수 있습니다.

backfill이 다 끝날 때까지 기다립니다.

### 6. run 동시성 한도를 1로 낮춰 보기

`lab/docker/prod/dagster.yaml`에서 두 값을 1로 바꿉니다. (backfill 태그 한도가 2로 남아 있으면 run 한도 1보다 크므로 의미가 없어집니다.)

```yaml
  runs:
    max_concurrent_runs: 1
    tag_concurrency_limits:
      - key: dagster/backfill
        limit: 1
```

설정은 프로세스가 시작할 때 읽으므로 webserver와 daemon을 다시 띄웁니다.

```powershell
docker compose --profile prod restart prod-daemon prod-webserver
```

**Deployment → Configuration**에서 값이 1로 바뀌었는지 확인하고, 5단계처럼 파티션 3개(`2026-12-01`~`2026-12-03`)로 backfill을 실행합니다. 이번에는 진행 중인 run이 늘 하나뿐이고, 하나가 끝나야 다음이 시작되는지 봅니다.

확인이 끝나면 **반드시 원래 값(4와 2)으로 되돌리고** 다시 띄웁니다. 이 파일은 저장소에 들어 있는 파일이라, 바꾼 채로 두면 나중에 코스 업데이트를 받을 때(`git pull`) 충돌이 납니다.

```powershell
docker compose --profile prod restart prod-daemon prod-webserver
```

### 7. 운영형 서비스 끄기

```powershell
docker compose --profile prod stop prod-webserver prod-daemon prod-codeserver
```

개발용 `dagster` 서비스와 나머지 인프라는 그대로 돕니다.

## 확인

채점 테스트는 없습니다. 다음을 모두 봤으면 끝입니다.

- `docker compose --profile prod ps`에서 `prod-codeserver`, `prod-webserver`, `prod-daemon`이 모두 `running`이었다.
- http://localhost:3001 의 **Deployment → Code locations**에 `fablab`이 정상으로 보였다.
- 4단계의 run이 `QUEUED` → `STARTING` → `STARTED` → `SUCCESS` 순서로 바뀌었다.
- 5단계 backfill에서 진행 중인 run이 2개를 넘지 않았다.
- 6단계에서 한도를 1로 낮추자 run이 하나씩 차례로 실행됐고, 끝난 뒤 설정을 원래대로 되돌렸다.

## 막히면

- **`prod-codeserver`가 계속 재시작됩니다** → `docker compose --profile prod logs prod-codeserver`에서 import 오류를 찾으세요. 작업 공간 코드가 깨져 있으면 컨테이너 안에서 `dg check defs`부터 통과시키거나, `catchup.sh ch10`으로 맞춘 뒤 `docker compose --profile prod restart prod-codeserver`를 실행합니다.
- **3001번 UI에 코드 로케이션 오류가 보입니다** → 코드 서버가 아직 뜨는 중일 수 있습니다. 잠시 뒤 **Deployment → Code locations**에서 **Reload**를 누르세요.
- **run이 `QUEUED`에서 움직이지 않습니다** → **Deployment → Daemons**에서 daemon이 정상인지 보고, `docker compose --profile prod logs prod-daemon`을 확인하세요. 6단계에서 한도를 0으로 잘못 적지 않았는지도 보세요.
- **step이 409 충돌로 실패합니다** → 개발용 UI(3000번)에서 같은 파티션을 동시에 돌리고 있지 않은지, 2단계의 pool 준비를 했는지 확인하세요. 실패한 run은 다시 실행하면 됩니다.
- **설정을 바꿨는데 Configuration 탭의 값이 그대로입니다** → `prod-webserver`와 `prod-daemon`을 모두 재시작했는지 확인하세요.
- 정답: [`lab/solutions/ch11/README.md`](../../solutions/ch11/README.md) (11장은 코드 변화가 없고, 배포 설정은 `lab/docker/prod/`와 `lab/compose.yaml`에 있습니다)

## 더 해 보기

- 운영형에서 코드를 바꾸면 어떻게 반영될까요? `defs/bronze/cdsem/defs.yaml`의 `description`을 바꾼 뒤, 3001번 UI에서 Reload만 눌렀을 때와 `docker compose --profile prod restart prod-codeserver` 후 Reload했을 때를 비교해 보세요. 확인이 끝나면 원래 설명으로 되돌립니다.
- 3001번 UI의 **Automation**에서 `measurement_files_sensor`를 켜고, 8장 Lab처럼 staging에서 drip으로 파일을 떨어뜨려 보세요. 운영형 sensor의 cursor는 개발용과 따로라서 처음 켤 때 drop의 모든 파일을 새 파일로 봅니다. 개발용 UI의 sensor는 꺼 두어야 같은 파티션이 두 곳에서 동시에 돌지 않습니다.
- `prod-codeserver`를 멈춘 상태(`docker compose --profile prod stop prod-codeserver`)에서 3001번 UI가 어떻게 보이는지 확인해 보세요. UI와 daemon은 살아 있고 코드 로케이션만 오류로 표시되나요? 확인한 뒤 다시 띄웁니다(`docker compose --profile prod start prod-codeserver`).
