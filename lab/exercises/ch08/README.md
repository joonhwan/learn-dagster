# 8장 Lab: 새 파일이 오면 저절로 돌게 만들기

## 목표

사람이 버튼을 누르지 않아도 파이프라인이 돌게 만듭니다.

- `daily_measurement_job`: 날짜 파티션 하나를 Bronze 측정 → Silver → Gold까지 처리하는 asset job
- `measurement_files_sensor`: drop 폴더에 새 파일이 생기면 그 날짜 파티션으로 job을 실행하는 sensor
- `mes_daily_schedule`: 매일 06:00(한국 시간)에 MES Bronze 테이블을 다시 복사하는 schedule
- Silver와 Gold에 `AutomationCondition.eager()`

다 끝나면 장비가 파일을 하나씩 떨어뜨리는 상황을 흉내 내고(`datagen drip`), UI에서 sensor가 run을 만들어 내는 모습을 지켜봅니다.

## 시작 상태

7장 Lab을 끝낸 상태(날짜 파티션이 붙은 Bronze/Silver/Gold)에서 시작합니다. 7장을 못 끝냈으면 7장 정답으로 맞추세요.

```powershell
cd lab
docker compose exec dagster bash /lab/scripts/catchup.sh ch07
```

> **앞 장을 건너뛰고 왔다면**: `catchup.sh`는 코드만 맞춥니다. 레이크에는 6장까지의 partition 없는 테이블이, drop 폴더에는 5·6장의 이상 데이터가 남아 있을 수 있습니다. 그러면 run이 실패합니다. 아래 명령으로 레이크와 drop 폴더를 깨끗하게 만들고 MES 테이블을 다시 채운 뒤 시작하세요.
>
> ```powershell
> docker compose exec dagster bash /lab/scripts/fresh_lake.sh
> ```

그다음 UI 왼쪽 메뉴 **Deployment**의 **Code locations** 탭에서 `workspace` 옆의 **Reload**를 누르거나 `docker compose restart dagster`를 실행합니다.

## 단계

### 1. automation.py 만들기: job

`lab/workspace/src/fablab/defs/automation.py`를 새로 만들고 asset job을 정의합니다.

- 이름: `daily_measurement_job`
- 선택: `bronze/cd_measurements`, `bronze/defects` 두 asset과 `silver`, `gold` 그룹 전체 (`dg.AssetSelection.assets(...)`와 `dg.AssetSelection.groups(...)`를 `|`로 합칩니다)
- `partitions_def=daily_partitions` (`fablab.partitions`에서 import)

필요한 import:

```python
import hashlib
import json
from pathlib import Path

import dagster as dg

from fablab.defs.bronze.mes import bronze_mes_tables
from fablab.defs.resources import DropZone
from fablab.partitions import daily_partitions
```

저장하고 컨테이너 셸(`docker compose exec dagster bash`)에서 `dg check defs`를 실행합니다. UI를 Reload하면 **Jobs**에 `daily_measurement_job`이 보여야 합니다.

### 2. sensor 만들기

같은 파일에 `measurement_files_sensor`를 만듭니다.

- `@dg.sensor(job=daily_measurement_job, minimum_interval_seconds=30, default_status=dg.DefaultSensorStatus.STOPPED)`
- 인자: `context: dg.SensorEvaluationContext`, `drop_zone: DropZone`
- 동작:
  1. `context.cursor`(JSON 문자열)에서 지난번에 본 파일 목록을 읽습니다. 비어 있으면 빈 집합입니다.
  2. `drop_zone.all_files()`로 지금 있는 파일을 모두 구해 `drop_zone.root` 기준 상대 경로 문자열 집합으로 만듭니다.
  3. 새 파일(지금 목록 − 지난 목록)을 날짜별로 묶습니다. 날짜는 상대 경로의 세 번째 조각(`Path(rel).parts[2]`)입니다.
  4. `daily_partitions.get_partition_keys()`에 없는 날짜는 `context.log.warning`을 남기고 건너뜁니다.
  5. 날짜마다 `dg.RunRequest(partition_key=날짜, run_key=..., tags={"new_files": 파일 수})`를 `yield`합니다. `run_key`는 날짜와 새 파일 목록의 sha1 해시로 만듭니다.
  6. 마지막에 `context.update_cursor(...)`로 지금 파일 목록 전체를 JSON 문자열로 저장합니다.

막히면 책의 [폴링 sensor 절](../../../book/08-automation.md#폴링-sensor-drop-폴더에-새-파일이-생기면)을 보세요.

### 3. schedule 만들기

같은 파일에 `mes_daily_schedule`을 `dg.ScheduleDefinition`으로 만듭니다.

- `target=dg.AssetSelection.assets(bronze_mes_tables)`
- `cron_schedule="0 6 * * *"`, `execution_timezone="Asia/Seoul"`
- `default_status=dg.DefaultScheduleStatus.STOPPED`

### 4. Silver와 Gold에 eager 붙이기

- `defs/silver.py` 위쪽에 `FOLLOW_UPSTREAM = dg.AutomationCondition.eager()`를 만들고, `SILVER` 설정 묶음에 `automation_condition=FOLLOW_UPSTREAM`을 추가합니다.
- `defs/gold.py`에서 `from fablab.defs.silver import FOLLOW_UPSTREAM`으로 가져와 `GOLD` 설정 묶음에도 같은 줄을 추가합니다.

`dg check defs`가 통과하면 UI를 Reload하고, 왼쪽 메뉴 **Automation**을 엽니다. 다음 세 개가 보여야 합니다.

- `measurement_files_sensor` (꺼짐)
- `mes_daily_schedule` (꺼짐, 다음 실행 시각이 한국 시간 06:00으로 표시)
- `default_automation_condition_sensor` (asset에 자동화 조건이 있으면 Dagster가 자동으로 만드는 sensor)

### 5. 장비 흉내 낼 준비: drop 비우고 staging 채우기

sensor는 처음 켰을 때 drop 폴더의 파일을 모두 새 파일로 봅니다. 7일치 run이 한꺼번에 뜨지 않도록 drop을 비우고, 장비가 떨어뜨릴 파일은 staging 폴더에 따로 만들어 둡니다.

```powershell
docker compose exec dagster python -m datagen reset
docker compose exec dagster python -m datagen generate --days 2 --out /lab/staging
```

`/lab/staging`(호스트의 `lab/staging`)에 2026-12-01, 12-02 이틀치 파일 60개가 생깁니다. drop은 비어 있습니다. 레이크하우스의 테이블은 그대로 남아 있으니 걱정하지 않아도 됩니다.

### 6. sensor 켜기

UI **Automation**에서 `measurement_files_sensor`의 스위치를 켭니다. sensor를 클릭해 tick 기록을 엽니다.

- 30초쯤 지나면 첫 tick이 찍힙니다. drop이 비어 있으므로 run 요청 없이 **Skipped**로 기록됩니다.
- 이 tick에서 cursor가 빈 목록(`[]`)으로 저장됩니다.

### 7. 파일을 하나씩 떨어뜨리기

새 PowerShell 창을 열고 `lab` 폴더에서 실행합니다. 5초마다 staging의 파일을 drop으로 하나씩 옮깁니다(60개라 5분쯤 걸립니다).

```powershell
docker compose exec dagster python -m datagen drip --interval 5
```

drip이 도는 동안 UI에서 다음을 확인합니다.

1. sensor tick 기록: 새 파일이 생긴 tick마다 run 요청이 기록됩니다. 파일은 경로 순서로 옮겨지므로 CD-SEM 파일(`cdsem/...`)이 먼저, 결함 파일(`inspection/...`)이 나중에 도착합니다. 그래서 12-01과 12-02 파티션이 여러 번 번갈아 실행됩니다.
2. **Runs** 목록: run마다 파티션(`dagster/partition`)과 `new_files` 태그가 붙어 있습니다. 같은 날짜의 run이 여러 개여도 이상한 게 아닙니다. 파티션을 덮어쓰기 때문입니다.
3. drip이 끝나고 한두 tick이 더 지나면 tick은 다시 Skipped가 됩니다. 새 파일이 없으니까요.

마지막 run이 끝나면 결과를 조회해 봅니다.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT drop_date, count(*) FROM lake.gold.wafer_quality GROUP BY 1 ORDER BY 1"
```

12-01과 12-02가 각각 15행이어야 합니다(로트 3 × 웨이퍼 5). 여러 번 실행됐는데도 행이 늘지 않았다는 점을 확인하세요.

### 8. Declarative Automation 평가 기록 읽기

**Automation**에서 `default_automation_condition_sensor`가 꺼져 있으면 켭니다. 그다음 왼쪽 메뉴 **Catalog**에서 MES Bronze(`bronze/mes_*` 다섯 개 중 아무거나 골라도 multi_asset이라 함께 실행됩니다)를 Materialize합니다.

1~2분 뒤 `default_automation_condition_sensor`의 tick 기록을 열고, `silver/cd_measurements`의 평가 결과를 펼쳐 봅니다.

- 조건 트리에서 "상류가 갱신됐다"는 하위 조건이 참이 됐는지 봅니다.
- 어느 파티션이 평가 대상이었는지, 실제로 run이 요청됐는지, 요청되지 않았다면 어떤 하위 조건이 거짓이었는지 적어 둡니다.

책에서 설명한 대로라면 `eager()`는 가장 최근 날짜 파티션만 봅니다. 가장 최근 파티션(오늘 날짜)에는 Bronze 측정 데이터가 없으므로 "상류가 없으면 기다린다"는 조건 때문에 run이 요청되지 않을 수 있습니다. 실제 기록이 어떻게 나오는지 확인하고 모임에서 함께 이야기해 봅시다.

### 9. 정리하기

1. `measurement_files_sensor`를 끕니다(9장 Lab에서 예상치 못한 run이 뜨지 않도록).
2. drop 폴더를 원래의 7일치로 되돌립니다.

```powershell
docker compose exec dagster python -m datagen generate
```

`mes_daily_schedule`은 켜 두어도 되고 꺼 두어도 됩니다. 켜 두면 다음 날 아침 6시에 MES Bronze가 갱신됩니다.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch08
```

채점 테스트가 확인하는 것(앞 장의 테스트도 함께 돕니다):

- sensor: 이틀치 파일이 있는 임시 drop 폴더로 tick을 돌리면 `2026-12-01`, `2026-12-02` 두 파티션을 요청한다. 같은 cursor로 다시 돌리면 요청이 없다. 12-03 파일을 추가하면 `2026-12-03`만 요청한다.
- `daily_measurement_job`이 있고 파티션 job이다. `mes_daily_schedule`의 cron이 `0 6 * * *`, 시간대가 `Asia/Seoul`이다.
- Silver 2개, Gold 3개 asset에 모두 eager 자동화 조건이 붙어 있다.

`24 passed`가 나오면 끝입니다.

## 막히면

- **Automation에 sensor가 안 보입니다** → `automation.py`가 `defs/` 바로 아래에 있는지, Reload를 눌렀는지 확인하세요. `dg check defs`로 import 오류부터 확인합니다.
- **sensor를 켰는데 tick이 안 찍힙니다** → daemon이 돌고 있어야 합니다. 실습 환경은 `dg dev`가 daemon을 함께 띄우므로, `docker compose restart dagster`로 다시 띄워 보세요.
- **tick이 `Partition ... does not exist` 같은 오류로 실패합니다** → `RunRequest`에 `partition_key`를 빼먹었거나, 파티션 범위 밖 날짜를 걸러 내지 않았을 수 있습니다.
- **테스트의 두 번째 tick에서도 run이 요청됩니다** → 마지막에 `context.update_cursor(...)`를 호출했는지, 지난 목록과 지금 목록을 같은 모양(상대 경로 문자열)으로 비교하는지 보세요.
- **drip을 실행했더니 `파일 0개를 옮겼습니다`가 나옵니다** → 5단계의 `generate --out /lab/staging`을 먼저 실행해야 합니다. drip은 옮긴 파일을 staging에서 지우므로, 다시 하려면 staging을 또 채워야 합니다.
- 정답: [`lab/solutions/ch08/`](../../solutions/ch08/src/fablab/defs/automation.py)

## 더 해 보기

- sensor를 끄고 staging을 다시 채운 뒤(`generate --days 1 --out /lab/staging`), drip이 끝난 다음에 sensor를 켜 보세요. 첫 tick에서 run이 몇 개 요청되나요? 같은 날짜 파일이 한꺼번에 와도 run은 날짜당 하나인 이유를 코드에서 찾아보세요.
- cursor에 파일 목록 전체를 저장하는 대신 "마지막으로 본 파일의 수정 시각"만 저장하도록 sensor를 바꿔 보세요. 어떤 경우에 파일을 놓칠 수 있을까요? (바꾼 뒤에도 채점 테스트는 통과해야 합니다.)
- UI에서 `mes_daily_schedule`을 열고 다음 실행 시각을 확인한 뒤, `execution_timezone`을 지웠을 때 시각이 어떻게 바뀌는지 보세요. 확인한 뒤에는 원래대로 돌려놓습니다.
