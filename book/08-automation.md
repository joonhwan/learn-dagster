# 8장. 자동화: sensor, schedule, Declarative Automation

> 지금까지는 사람이 UI에서 버튼을 눌러 asset을 materialize했다. 이 장에서는 장비가 drop 폴더에 파일을 떨어뜨리면 그 날짜 파티션이 저절로 실행되고, MES 기준 정보는 매일 아침 정해진 시각에 복사되고, 상류가 바뀌면 Silver와 Gold가 따라서 갱신되도록 만든다.

## 이 장에서 배우는 것

- asset 여러 개를 묶어 실행 단위로 만드는 asset job(`define_asset_job`)
- 폴링 sensor로 새 파일을 감지하고, cursor와 `run_key`로 같은 일을 두 번 하지 않게 막는 방법
- `ScheduleDefinition`과 cron 식으로 정해진 시각에 실행하는 방법(시간대 포함)
- Declarative Automation(`AutomationCondition.eager()`)으로 "상류가 바뀌면 따라간다"는 규칙을 asset에 붙이는 방법
- 이 모든 것을 실제로 돌리는 daemon의 역할, 그리고 세 가지 도구를 언제 쓰는지

## 지금까지는 사람이 버튼을 눌렀다

7장까지 만든 파이프라인은 날짜 파티션 단위로 Bronze → Silver → Gold를 만든다. 그런데 실행은 늘 사람이 했다. UI에서 파티션을 고르고 Materialize를 누르거나, backfill을 걸었다.

실제 팹에서는 이렇게 운영할 수 없다. 계측 장비는 밤낮없이 파일을 떨어뜨리고, MES 기준 정보는 하루에도 몇 번씩 바뀐다. 사람이 지켜보다가 버튼을 누르는 방식으로는 데이터가 늦게 들어오고, 누군가 잊어버리면 빈 날짜가 생긴다.

Dagster에는 실행을 "언제" 시작할지 정하는 도구가 세 가지 있다.

| 도구 | 무엇을 보고 실행하나 | 이 장의 예 |
|---|---|---|
| **sensor** | 바깥의 변화(새 파일, 새 행, 외부 API 상태) | drop 폴더에 새 측정 파일이 생기면 그 날짜 파티션 실행 |
| **schedule** | 시계(cron 식) | 매일 아침 6시(한국 시간)에 MES 테이블 복사 |
| **Declarative Automation** | asset 자신의 상태(상류가 갱신됐나, 빠진 파티션이 있나) | Silver와 Gold는 상류가 갱신되면 따라서 갱신 |

sensor와 schedule은 "무엇을 실행할지"를 job이나 asset 선택으로 따로 받는다. 반면 Declarative Automation은 조건을 asset 정의에 직접 붙인다. 이 차이는 뒤에서 다시 정리한다.

## daemon: 자동화를 실제로 돌리는 프로세스

sensor, schedule, Declarative Automation은 모두 **daemon**이라는 별도 프로세스가 돌린다. daemon은 일정한 간격으로 깨어나서 sensor 함수를 호출하고, schedule 시각이 됐는지 확인하고, asset의 자동화 조건을 평가한다. 이렇게 한 번 확인하는 일을 **tick**이라고 부른다.

```mermaid
flowchart LR
    D["daemon"] -->|"30초마다 tick"| S["measurement_files_sensor"]
    D -->|"매일 06:00 KST"| C["mes_daily_schedule"]
    D -->|"주기적으로 평가"| A["automation condition sensor"]
    S -->|"RunRequest"| R["run 대기열"]
    C --> R
    A --> R
    R --> X["run 실행"]
```

실습 환경에서는 `dagster` 컨테이너가 `dg dev`로 떠 있다. `dg dev`는 UI(webserver)와 daemon을 함께 띄우므로 따로 할 일은 없다. 다만 daemon이 없으면 sensor와 schedule을 켜 놔도 아무 일도 일어나지 않는다는 점은 기억해 두자. 11장에서 운영형으로 배포할 때는 daemon을 별도 컨테이너로 띄운다.

C#에 빗대면 daemon은 ASP.NET Core의 `BackgroundService`(호스팅 서비스)와 비슷하다. 웹 요청과 상관없이 뒤에서 주기적으로 일을 하는 프로세스다.

## asset job: 무엇을 실행할지 묶어 두기

sensor가 "새 파일이 왔다"고 판단하면 무엇을 실행해야 할까? 그날의 측정 파일을 Bronze에 적재하고, Silver와 Gold까지 이어서 만들어야 한다. 이 묶음을 **asset job**으로 정의해 둔다. 이 장의 코드는 모두 `lab/solutions/ch08/src/fablab/defs/automation.py`에 있다.

```python
"""자동화: 새 측정 파일 감지(sensor), MES 일일 갱신(schedule)."""
import hashlib
import json
from pathlib import Path

import dagster as dg

from fablab.defs.bronze.mes import bronze_mes_tables
from fablab.defs.resources import DropZone
from fablab.partitions import daily_partitions

# 하루치 측정 파이프라인: Bronze 파일 적재 → Silver → Gold (날짜 파티션 하나 단위)
daily_measurement_job = dg.define_asset_job(
    name="daily_measurement_job",
    selection=(
        dg.AssetSelection.assets(["bronze", "cd_measurements"], ["bronze", "defects"])
        | dg.AssetSelection.groups("silver", "gold")
    ),
    partitions_def=daily_partitions,
    description="drop 날짜 하나의 측정 파일을 Bronze부터 Gold까지 처리한다",
)
```

- `dg.define_asset_job(...)`: asset 선택(selection)에 이름을 붙여 job으로 만든다. job은 "한 번에 같이 실행할 asset 묶음"이다. UI의 **Jobs** 메뉴에 `daily_measurement_job`이 보인다.
- `dg.AssetSelection.assets(...)`: key를 직접 적어 asset을 고른다. key가 `["bronze", "cd_measurements"]`처럼 여러 단계라서 리스트로 쓴다.
- `dg.AssetSelection.groups("silver", "gold")`: 5장에서 붙인 group 이름으로 고른다. Silver와 Gold에 asset이 늘어나도 job을 고칠 필요가 없다.
- `|`: 두 선택을 합친다(합집합). C#의 LINQ `Union`이나 집합 연산과 같은 뜻이다. Python은 클래스가 `|` 연산자를 직접 정의할 수 있어서(C#의 operator overloading) 이런 문법이 가능하다.
- `partitions_def=daily_partitions`: 이 job은 날짜 파티션 하나 단위로 실행된다. 그래서 실행할 때 반드시 파티션 키(`2026-12-01` 같은 날짜)를 줘야 한다.

MES Bronze 테이블(`bronze/mes_*`)은 이 job에 넣지 않았다. MES 테이블은 날짜 파티션이 없고, 측정 파일과는 갱신 주기도 다르다. 그래서 뒤에서 schedule로 따로 돌린다.

## 폴링 sensor: drop 폴더에 새 파일이 생기면

이제 이 장의 핵심인 sensor를 보자.

```python
@dg.sensor(job=daily_measurement_job, minimum_interval_seconds=30,
           default_status=dg.DefaultSensorStatus.STOPPED)
def measurement_files_sensor(context: dg.SensorEvaluationContext, drop_zone: DropZone):
    """drop 폴더를 살펴보고, 새 파일이 생긴 날짜마다 그 날짜 파티션을 다시 실행한다.

    cursor에는 지금까지 본 파일 목록을 저장해 둔다. 같은 날짜를 다시 실행해도
    IO manager가 그 파티션을 덮어쓰기 때문에 행이 중복되지 않는다.
    """
    seen = set(json.loads(context.cursor)) if context.cursor else set()
    current = {str(p.relative_to(drop_zone.root)) for p in drop_zone.all_files()}
    new_files = sorted(current - seen)
    valid_days = set(daily_partitions.get_partition_keys())

    by_day: dict[str, list[str]] = {}
    for rel in new_files:
        day = Path(rel).parts[2]  # <종류>/<장비>/<날짜>/<파일>
        by_day.setdefault(day, []).append(rel)

    for day, files in sorted(by_day.items()):
        if day not in valid_days:
            context.log.warning(f"파티션 범위 밖 날짜라 건너뜀: {day}")
            continue
        run_key = f"{day}:" + hashlib.sha1("\n".join(files).encode()).hexdigest()[:12]
        yield dg.RunRequest(partition_key=day, run_key=run_key, tags={"new_files": str(len(files))})

    context.update_cursor(json.dumps(sorted(current)))
```

한 줄씩 나눠 읽어 보자.

### 데코레이터: 언제, 무엇을

- `job=daily_measurement_job`: 이 sensor가 실행을 요청하면 이 job이 돈다.
- `minimum_interval_seconds=30`: daemon이 이 sensor를 최소 30초 간격으로 호출한다. "정확히 30초마다"가 아니라 "적어도 30초는 쉬고"라는 뜻이다. daemon이 바쁘면 조금 늦어질 수 있다.
- `default_status=dg.DefaultSensorStatus.STOPPED`: 처음 배포했을 때 꺼진 상태로 둔다. 코드를 올리자마자 자동 실행이 시작되면 곤란한 경우가 많아서, 사람이 UI에서 확인하고 켜도록 했다. 실습에서도 UI에서 직접 켠다.

### 인자: context와 resource

- `context: dg.SensorEvaluationContext`: tick 하나에 대한 정보가 들어 있다. 이 sensor에서는 `context.cursor`(지난번에 저장한 값), `context.update_cursor()`, `context.log`를 쓴다.
- `drop_zone: DropZone`: [3장](03-resources-config.md)에서 만든 resource다. asset과 마찬가지로 sensor도 인자 이름으로 resource를 받는다. 그래서 drop 폴더 경로를 sensor 안에 하드코딩할 필요가 없고, 테스트에서는 임시 폴더를 가리키는 `DropZone`을 넣을 수 있다.

### 본문 1: 새 파일 찾기

```
seen       = 지난 tick까지 본 파일 목록 (cursor에서 복원)
current    = 지금 drop 폴더에 있는 파일 전부
new_files  = current - seen   (집합의 차집합)
```

- `json.loads(context.cursor) if context.cursor else set()`: cursor는 문자열 하나만 저장할 수 있다. 그래서 파일 목록을 JSON 문자열로 바꿔 저장해 두고, 다음 tick에서 다시 읽는다. 처음 켰을 때는 cursor가 비어 있으므로 빈 집합에서 시작한다. `A if 조건 else B`는 C#·TS의 삼항 연산자 `조건 ? A : B`와 같다.
- `{... for p in drop_zone.all_files()}`: 중괄호로 감싼 컴프리헨션은 리스트가 아니라 **집합(set)** 을 만든다([0장 참고](00-python-101.md)). 경로는 drop 폴더 기준 상대 경로(`cdsem/CDSEM-01/2026-12-01/L2026120101_W03.csv`)로 바꿔 둔다.
- `current - seen`: 집합끼리 빼면 차집합이다. C#의 `current.Except(seen)`와 같다.

### 본문 2: 날짜별로 묶기

- `Path(rel).parts[2]`: 상대 경로를 조각으로 나누면 `("cdsem", "CDSEM-01", "2026-12-01", "....csv")`가 된다. 세 번째 조각이 날짜다. 이 날짜가 곧 파티션 키다(7장에서 파티션을 "drop 폴더의 날짜"로 정했다).
- `by_day.setdefault(day, []).append(rel)`: 날짜를 키로, 파일 목록을 값으로 모은다. `setdefault`는 키가 없으면 빈 리스트를 넣고 그 리스트를 돌려준다. C#이라면 `GroupBy(f => day)`로 쓸 일이다.
- `valid_days`: 파티션 정의에 있는 날짜 목록이다. 파티션 시작일(2026-12-01)보다 이른 날짜 폴더가 생기면, 그런 파티션은 없으니 경고만 남기고 건너뛴다. `context.log.warning(...)`으로 남긴 로그는 UI의 sensor tick 기록에서 볼 수 있다.

### 본문 3: 실행 요청

- `yield dg.RunRequest(...)`: "이 파티션으로 job을 한 번 실행해 달라"는 요청이다. `yield`는 0장에서 본 제너레이터 문법으로, C#의 `yield return`과 같다. 새 파일이 생긴 날짜가 셋이면 `RunRequest`도 셋을 돌려준다.
- `partition_key=day`: 어느 날짜 파티션을 실행할지 정한다. job이 파티션 job이라서 꼭 필요하다.
- `tags={"new_files": ...}`: run에 붙는 태그다. UI의 run 목록에서 "이 run은 새 파일 몇 개 때문에 시작됐나"를 바로 볼 수 있다.
- `context.update_cursor(...)`: 마지막으로 지금 본 파일 목록 전체를 cursor에 저장한다. 다음 tick은 이 목록을 기준으로 새 파일을 찾는다.

sensor가 아무것도 `yield`하지 않으면 그 tick은 "Skipped"로 기록된다. 새 파일이 없을 때는 이게 정상이다.

### cursor와 run_key: 두 겹의 중복 방지

같은 파일 때문에 같은 run이 두 번 돌면 안 된다. 이 sensor는 두 가지 장치로 막는다.

| 장치 | 누가 관리하나 | 막는 것 |
|---|---|---|
| cursor | sensor 코드가 직접 읽고 쓴다 | 이미 본 파일을 다시 "새 파일"로 세는 것 |
| `run_key` | Dagster가 sensor별로 기억한다 | 같은 key의 `RunRequest`로 run을 또 만드는 것 |

`run_key`는 `날짜:새 파일 목록의 sha1 앞 12자리` 모양이다(예: `2026-12-01:3f9a1c0b7d2e`). Dagster는 한 sensor 안에서 이미 쓴 `run_key`가 다시 오면 run을 만들지 않고 건너뛴다. 평소에는 cursor만으로 충분하지만, cursor가 지워지거나 sensor 코드가 바뀌어 같은 요청이 다시 나오는 경우에 대비한 안전장치다. 웹 API의 멱등성 키(idempotency key)와 같은 발상이다.

반대로 같은 날짜에 파일이 조금씩 나눠 도착하면, tick마다 새 파일 목록이 달라지므로 `run_key`도 달라진다. 그래서 **같은 날짜 파티션이 여러 번 실행될 수 있다**. 이건 의도한 동작이다. [7장](07-partitions.md)에서 본 것처럼 IO manager가 파티션을 통째로 덮어쓰므로, 같은 파티션을 여러 번 실행해도 행이 중복되지 않는다. 마지막 실행 결과가 그날의 모든 파일을 반영한다.

```mermaid
flowchart LR
    T1["tick 1: 새 파일 5개 (12-01)"] -->|"run_key 12-01:aaa"| R1["run: 12-01"]
    T2["tick 2: 새 파일 6개 (12-01)"] -->|"run_key 12-01:bbb"| R2["run: 12-01 (덮어쓰기)"]
    T3["tick 3: 새 파일 없음"] --> SK["Skipped"]
```

### 처음 켰을 때 조심할 점

cursor가 비어 있는 상태에서 sensor를 처음 켜면, 그 순간 drop 폴더에 있는 **모든 파일이 새 파일**이다. 실습 환경에는 `start.sh`가 만든 7일치 파일이 있으므로, 그대로 켜면 첫 tick에서 7개 날짜의 run이 한꺼번에 요청된다. 덮어쓰기라서 데이터가 망가지지는 않지만, 실습에서는 drop 폴더를 비운 뒤에 켜서 흐름을 보기 쉽게 한다.

실무에서도 같은 문제가 있다. 몇 년치 파일이 쌓인 폴더에 sensor를 새로 붙이면 첫 tick이 엄청난 양의 run을 요청한다. 이럴 때는 첫 tick에서 실행 요청 없이 cursor만 채우도록 만들거나, 과거분은 backfill로 따로 처리한다.

### 생각해 볼 점: cursor에 파일 목록 전체를 담아도 될까

이 sensor는 cursor에 지금까지 본 파일 목록을 통째로 저장한다. 하루 30개, 7일이면 210개라 문제가 없지만, 장비가 수십 대이고 몇 달이 지나면 목록이 아주 커진다. cursor는 Dagster 저장소(Postgres)에 문자열로 저장되므로 끝없이 커지게 두면 안 된다. 실무에서는 "마지막으로 처리한 파일의 수정 시각"처럼 작은 값만 저장하거나, 오래된 날짜는 목록에서 빼는 방식을 쓴다. 우리 팀의 장비 파일 규모라면 어떤 방식이 맞을지 토론해 보자.

## schedule: 매일 아침 6시에 MES 복사

MES 기준 정보(장비, 레시피, 스펙 한계, 로트, 웨이퍼)는 파일처럼 "도착"하는 게 아니라 DB에서 계속 바뀐다. 이런 데이터는 정해진 시각에 통째로 다시 복사하는 편이 단순하다.

```python
# MES 기준 정보는 매일 아침 6시(한국 시간)에 새로 복사한다.
mes_daily_schedule = dg.ScheduleDefinition(
    name="mes_daily_schedule",
    target=dg.AssetSelection.assets(bronze_mes_tables),
    cron_schedule="0 6 * * *",
    execution_timezone="Asia/Seoul",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)
```

- `target=dg.AssetSelection.assets(bronze_mes_tables)`: 5장에서 만든 multi_asset(MES 테이블 5개)을 통째로 고른다. job을 따로 정의하지 않고 asset 선택을 바로 넘겨도 된다. Dagster가 알아서 job을 만든다.
- `cron_schedule="0 6 * * *"`: cron 식이다. 다섯 칸이 차례로 분, 시, 일, 월, 요일이고 `*`는 "모든 값"이다. 그래서 "매일 6시 0분"이 된다. Quartz.NET이나 Hangfire에서 쓰는 cron과 같은 개념이다(Quartz는 초 칸이 하나 더 있다는 점만 다르다).
- `execution_timezone="Asia/Seoul"`: 시간대를 지정하지 않으면 UTC 기준이라 한국 시간 오후 3시에 돈다. 팹 운영 시각에 맞추려면 시간대를 꼭 적는다.
- `default_status=...STOPPED`: sensor와 마찬가지로 처음에는 꺼 둔다.

자주 쓰는 cron 식 몇 가지:

| cron 식 | 뜻 |
|---|---|
| `0 6 * * *` | 매일 06:00 |
| `*/15 * * * *` | 15분마다 |
| `0 6 * * 1-5` | 평일(월~금) 06:00 |
| `0 0 1 * *` | 매달 1일 00:00 |

schedule에 파티션 job을 연결하면 "어제 날짜 파티션을 매일 실행" 같은 것도 만들 수 있다. 이 코스에서는 측정 파일은 sensor로, MES는 파티션 없는 schedule로 나눴다.

## Declarative Automation: 상류가 바뀌면 따라간다

sensor와 schedule은 "언제 무엇을 실행하라"고 **바깥에서 명령**하는 방식이다. Declarative Automation은 방향이 반대다. asset마다 "나는 이런 조건이면 갱신돼야 한다"는 규칙을 붙여 두면, Dagster가 주기적으로 조건을 평가해서 필요한 asset만 실행한다.

Silver 코드(`defs/silver.py`)의 위쪽을 보자.

```python
# 상류가 갱신되면 따라서 갱신한다.
FOLLOW_UPSTREAM = dg.AutomationCondition.eager()

SILVER = dict(
    group_name="silver",
    partitions_def=daily_partitions,
    metadata={"partition_expr": "drop_date"},
    kinds={"iceberg", "pandas"},
    owners=["team:fab-data"],
    tags={"layer": "silver"},
    automation_condition=FOLLOW_UPSTREAM,
)
```

5장에서 Silver asset에 공통으로 넘기던 설정 묶음 `SILVER`에 `automation_condition=FOLLOW_UPSTREAM` 한 줄을 더했다. Gold도 같은 조건을 가져다 쓴다(`defs/gold.py`).

```python
from fablab.defs.silver import FOLLOW_UPSTREAM
```

조건을 상수 하나로 만들어 두고 두 레이어가 함께 쓰게 한 이유는, 나중에 조건을 바꿀 때 한 곳만 고치려는 것이다. 9장에서 실제로 이 상수를 고친다.

### eager가 뜻하는 것

`AutomationCondition.eager()`는 Dagster가 미리 만들어 둔 조건이다. 공식 문서의 설명을 풀어 쓰면 다음과 같다.

- 상류 asset 중 하나라도 갱신되면 이 asset을 실행한다.
- 조건을 붙인 뒤에 파티션이 새로 빠지면(missing) 그것도 채운다.
- 상류 중에 아직 없는 것(missing)이 있거나 지금 실행 중인 것이 있으면 기다린다. 이 asset 자신이 실행 중일 때도 기다린다.
- 시간 파티션 asset이면 **가장 최근 시간 파티션만** 본다.

마지막 항목이 중요하다. 실습의 Silver와 Gold는 날짜 파티션이다. 그래서 `eager()`는 오늘(가장 최근) 날짜 파티션만 따라가고, 지난 날짜 파티션은 상류가 바뀌어도 자동으로 다시 만들지 않는다. 지난 날짜를 다시 만들어야 하면 7장의 backfill을 쓴다. (이 동작은 공식 문서의 `eager()` 설명을 근거로 했다. 실습에서는 UI의 평가 기록으로 확인해 본다.)

`eager()`는 사실 더 작은 조건들을 `&`(그리고), `|`(또는), `~`(아니다)로 조합한 것이다. 필요하면 직접 조합할 수도 있다. 9장에서 `eager()`에 조건 하나를 `&`로 더 붙인다.

### 자동화 조건을 평가하는 sensor

자동화 조건도 결국 daemon이 평가한다. asset에 `automation_condition`을 붙이면 Dagster는 이 조건들을 평가하는 sensor를 하나 자동으로 만든다. 이름은 `default_automation_condition_sensor`이고, UI의 **Automation** 목록에 우리가 만든 sensor와 나란히 보인다. 이 sensor가 꺼져 있으면 조건을 붙여 놔도 아무 일도 일어나지 않으므로, 실습에서 켜져 있는지 확인한다.

이 sensor의 tick 기록을 열면 asset마다 조건 트리가 나오고, 각 하위 조건이 참이었는지 거짓이었는지 보여 준다. "왜 안 돌았지?"를 확인할 때 가장 먼저 보는 화면이다.

### sensor·job과 eager는 역할이 다르다

눈치챘겠지만 `daily_measurement_job`은 이미 Bronze부터 Gold까지 한 run에서 실행한다. 그렇다면 Silver와 Gold에 `eager()`를 붙일 필요가 있을까?

eager가 쓸모를 보이는 건 **측정 파일이 아닌 쪽에서 상류가 바뀔 때**다. Silver의 `silver/cd_measurements`는 MES의 스펙 한계(`bronze/mes_spec_limits`)도 상류로 갖고 있고, Gold의 `gold/lot_yield`는 MES 로트 정보(`bronze/mes_lots`)를 쓴다. 아침 6시 schedule이 MES 테이블을 새로 복사하면, sensor는 파일이 바뀐 게 아니니 아무것도 하지 않는다. 이때 eager가 "상류가 갱신됐다"는 사실을 보고 오늘 파티션의 Silver와 Gold를 다시 만든다.

```mermaid
flowchart LR
    F["drop 폴더 새 파일"] -->|"sensor"| J["daily_measurement_job"]
    J --> B["Bronze 측정"] --> S["Silver"] --> G["Gold"]
    SC["06:00 schedule"] --> M["Bronze MES"]
    M -.->|"eager: 상류 갱신 감지"| S
    M -.->|"eager"| G
```

정리하면 이렇다. sensor와 job은 "새 데이터가 들어왔으니 처리하라"를 담당하고, eager는 "상류가 바뀌었으니 하류를 맞춰라"를 담당한다. 둘을 함께 쓰면 각자 놓치는 경우를 서로 메워 준다.

### 다른 조건들

`eager()` 말고도 미리 만들어 둔 조건이 있다. 이 코스에서는 쓰지 않지만 이름은 알아 두자.

- `AutomationCondition.on_cron("0 6 * * *")`: cron 시각이 지난 뒤, 상류가 모두 갱신되면 실행한다. schedule과 비슷하지만 "상류가 준비될 때까지 기다린다"는 점이 다르다.
- `AutomationCondition.on_missing()`: 빠진 파티션만 채운다.

<!-- illustrative -->
```python
@dg.asset(automation_condition=dg.AutomationCondition.on_cron("0 6 * * *"))
def daily_report(): ...
```

## asset sensor (실습에서는 다루지 않음)

sensor에는 우리가 만든 폴링 sensor 말고도 여러 종류가 있다. 그중 **asset sensor**는 "특정 asset이 materialize되면" 반응하는 sensor다. 예를 들어 Gold 수율 테이블이 갱신될 때마다 품질팀에 알림을 보내거나, Dagster 바깥 시스템(보고서 서버)에 새로고침을 요청할 때 쓴다.

<!-- illustrative -->
```python
@dg.asset_sensor(asset_key=dg.AssetKey(["gold", "lot_yield"]), job=notify_quality_team_job)
def lot_yield_updated(context: dg.SensorEvaluationContext, asset_event: dg.EventLogEntry):
    yield dg.RunRequest(run_key=context.cursor)
```

asset끼리 "상류가 바뀌면 하류를 갱신"하는 용도라면 asset sensor보다 Declarative Automation이 낫다. 조건이 asset 정의에 붙어 있어서 계보 그래프와 함께 읽히고, 파티션도 알아서 맞춰 주기 때문이다. asset sensor는 asset이 아닌 job을 돌리거나 바깥에 알림을 보내는 것처럼 "asset 그래프 밖의 일"을 할 때 고른다. 이 코스의 실습에서는 asset sensor를 만들지 않는다.

## 세 가지를 언제 쓰나

| 상황 | 고를 도구 |
|---|---|
| 바깥에 새 데이터가 생긴 걸 알아채야 한다(파일, 테이블 행, 메시지) | sensor |
| 시계에 맞춰 돌아야 한다(매일 아침, 매시 정각) | schedule 또는 `on_cron` |
| asset 사이의 갱신 관계를 맞추고 싶다(상류가 바뀌면 하류도) | Declarative Automation |
| 특정 asset이 갱신되면 asset이 아닌 일을 하고 싶다(알림 등) | asset sensor |

실무 파이프라인은 보통 섞어 쓴다. 우리 팀의 실제 업무에 대입해 보면, 장비 파일 서버는 sensor, MES·측정 DB의 기준 정보는 schedule, 그 아래 Silver·Gold는 Declarative Automation이 자연스럽다.

## UI에서 자동화 보기

- 왼쪽 메뉴 **Automation**: sensor와 schedule 목록. 각 항목 오른쪽 스위치로 켜고 끈다. `default_automation_condition_sensor`도 여기 있다.
- sensor를 클릭하면 tick 기록이 나온다. tick마다 요청한 run 수, 건너뛴 이유, `context.log`로 남긴 로그, 현재 cursor 값을 볼 수 있다.
- schedule을 클릭하면 다음 실행 시각이 시간대와 함께 나온다.
- **Runs** 목록에서 sensor나 schedule이 만든 run에는 어떤 sensor·schedule이 만들었는지 태그가 붙는다. 우리가 붙인 `new_files` 태그도 여기서 보인다.

## 정리

- 실행을 언제 시작할지는 sensor(바깥의 변화), schedule(시계), Declarative Automation(asset의 상태)으로 정한다. 셋 다 daemon이 돌리고, `dg dev`는 daemon을 함께 띄운다.
- `define_asset_job`으로 asset 선택에 이름을 붙여 실행 단위로 만든다. 파티션 job은 파티션 키를 받아 실행한다.
- 폴링 sensor는 tick마다 바깥을 살펴보고 `RunRequest`를 `yield`한다. cursor로 이미 본 것을 기억하고, `run_key`로 같은 요청이 두 번 실행되지 않게 막는다.
- 같은 파티션을 여러 번 실행해도 덮어쓰기라서 안전하다. 7장의 멱등성이 자동화의 전제다.
- `ScheduleDefinition`은 cron 식과 시간대로 실행 시각을 정한다. 시간대를 빼먹으면 UTC다.
- `AutomationCondition.eager()`는 상류가 갱신되면 따라서 갱신한다. 시간 파티션은 가장 최근 파티션만 따라간다. 조건은 `default_automation_condition_sensor`가 평가한다.

## 더 읽을거리

- Dagster 문서: [Automation 개요](https://dagster.io/docs/guides/automate)
- Dagster 문서: [Sensors](https://dagster.io/docs/guides/automate/sensors)
- Dagster 문서: [Schedules](https://dagster.io/docs/guides/automate/schedules)
- Dagster 문서: [Declarative Automation](https://dagster.io/docs/guides/automate/declarative-automation)
- Dagster 문서: [Asset sensors](https://dagster.io/docs/guides/automate/asset-sensors)
- Dagster University: [Dagster Essentials](https://courses.dagster.io/courses/dagster-essentials) — Lesson 7(Schedules), Lesson 9(Sensors)

## Lab

[8장 Lab: 새 파일이 오면 저절로 돌게 만들기](../lab/exercises/ch08/README.md)
