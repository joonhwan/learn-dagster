# 3장 Lab: MES resource 만들고 config로 장비·날짜 고르기

## 목표

2장의 asset에서 환경 변수를 직접 읽던 부분을 resource로 바꾸고, MES DB(Postgres)를 resource로 연결합니다. 그리고 실행할 때 장비와 날짜를 고를 수 있게 run config를 붙입니다.

```
cd_files ──▶ cd_measurements ──┐
                               │
defects ───────────────────────┼──▶ wafer_overview   (+ product 컬럼)
                               │
mes_lots ──────────────────────┘

resource: mes (MesDatabase), drop_zone (DropZone)
config:   cd_files ← MeasurementFilter(tool, day)
```

다 끝나면 `wafer_overview`에 제품명(`product`) 컬럼이 생기고, Launchpad나 CLI에서 `tool`, `day`를 넣어 `cd_files`가 고른 파일만 읽게 됩니다.

## 시작 상태

2장 Lab을 끝낸 상태(asset 네 개가 있는 `measurements.py`)에서 시작합니다. 2장을 못 끝냈거나 작업 공간이 꼬였으면 2장 정답으로 맞추세요.

```powershell
cd lab
docker compose exec dagster bash /lab/scripts/catchup.sh ch02
```

따라잡기를 했으면 UI의 Deployment에서 **Reload**를 누르거나 `docker compose restart dagster`를 실행하세요.

컨테이너 안에서 여러 명령을 이어서 칠 때는 셸을 하나 열어 두면 편합니다.

```powershell
docker compose exec dagster bash      # 컨테이너 안 셸. 작업 폴더는 /lab/workspace
```

## 단계

### 1. MES 데이터 미리 보기

연결할 테이블을 먼저 눈으로 봅니다.

```powershell
docker compose exec postgres psql -U fab -d mes -c "SELECT lot_id, product, recipe_id FROM lots LIMIT 5"
```

로트 ID, 제품(`DRAM-A`, `NAND-B`), 레시피가 보이면 됩니다.

### 2. resource 파일 만들기

VS Code에서 `lab/workspace/src/fablab/defs/resources.py`를 새로 만들고 다음을 작성합니다.

**`MesDatabase(dg.ConfigurableResource)`**

- 필드: `host: str`, `port: int = 5432`, `dbname: str`, `user: str`, `password: str`
- 메서드 `query(self, sql: str) -> pd.DataFrame`: `psycopg.connect(...)`를 `with`로 열고, `conn.execute(sql)`로 실행한 뒤, `cur.description`의 컬럼 이름과 `cur.fetchall()` 결과로 DataFrame을 만들어 돌려줍니다.

**`DropZone(dg.ConfigurableResource)`**

- 필드: `root: str`
- 메서드 `files(self, kind: str, day: str) -> list[Path]`: `<root>/<kind>/*/<day>/*` 모양의 **파일**만 정렬해서 돌려줍니다.
- 메서드 `all_files(self, kind: str = "*") -> list[Path]`: `<root>/<kind>/*/*/*` 모양의 파일을 모두 정렬해서 돌려줍니다.

**`@dg.definitions def resources() -> dg.Definitions`**

- `"mes"`: `MesDatabase`. 다섯 필드 모두 `dg.EnvVar`로 환경 변수 `MES_HOST`, `MES_PORT`, `MES_DB`, `MES_USER`, `MES_PASSWORD`에서 읽습니다. `port`는 정수이므로 `dg.EnvVar.int("MES_PORT")`를 씁니다.
- `"drop_zone"`: `DropZone`. `root`는 `dg.EnvVar("FABLAB_DROP_DIR")`.

필요한 import:

```python
from __future__ import annotations

from pathlib import Path

import dagster as dg
import pandas as pd
import psycopg
```

저장한 뒤 컨테이너 셸에서 확인합니다.

```bash
dg check defs
```

`All definitions loaded successfully.`가 나오면 됩니다. 아직 아무 asset도 resource를 쓰지 않지만, 등록은 이미 된 상태입니다.

### 3. asset이 resource를 쓰게 바꾸기

`lab/workspace/src/fablab/defs/measurements.py`를 고칩니다.

- `drop_dir()` 함수와 `import os`, `from pathlib import Path`를 지웁니다.
- `from fablab.defs.resources import DropZone, MesDatabase`를 추가합니다.
- `defects`가 인자로 `drop_zone: DropZone`을 받고, `drop_zone.all_files("inspection")`의 파일을 읽게 바꿉니다.
- `cd_files`도 `drop_zone: DropZone`을 받아 `drop_zone.all_files("cdsem")`을 쓰게 바꿉니다. 돌려주는 값은 2장과 같이 **문자열 목록**(`[str(p) for p in files]`)이어야 합니다.

인자 이름은 등록한 이름(`drop_zone`)과 정확히 같아야 합니다. `dg check defs`로 확인합니다.

### 4. MES asset 추가하고 요약에 제품명 붙이기

- 새 asset `mes_lots(mes: MesDatabase) -> pd.DataFrame`: `mes.query("SELECT lot_id, product, recipe_id FROM lots")`를 돌려줍니다.
- `wafer_overview`가 세 번째 인자로 `mes_lots: pd.DataFrame`을 받게 하고, 마지막에 `mes_lots`의 `lot_id`, `product` 두 컬럼을 `lot_id` 기준으로 LEFT JOIN합니다.

UI에서 **Deployment → Reload**를 누른 뒤 **Lineage**에서 `mes_lots`가 `wafer_overview`에 연결됐는지 봅니다. 그다음 **Materialize all**을 눌러 다섯 asset을 모두 만듭니다.

결과에 `product` 컬럼이 들어갔는지는 기본 IO manager가 저장한 파일을 직접 열어 확인할 수 있습니다.

```powershell
docker compose exec dagster python -c "import pickle; df = pickle.load(open('/opt/dagster/storage/storage/wafer_overview', 'rb')); print(df.head())"
```

`lot_id`, `wafer_id`, `cd_mean`, `defect_count`, `product` 다섯 컬럼이 보이면 됩니다.

### 5. 일부러 틀려 보기

`defects`의 인자 이름을 `dropzone`으로 바꾸고 `dg check defs`를 실행해 보세요. 어떤 resource가 없다고 하는지 읽어 본 뒤 원래대로 돌려놓습니다.

### 6. config 클래스 만들기

`measurements.py`에 config 클래스를 추가합니다.

- `class MeasurementFilter(dg.Config)`: 필드 `tool: str | None = None`, `day: str | None = None`
- `cd_files`가 `config: MeasurementFilter`를 받게 합니다. **인자 이름은 반드시 `config`** 입니다.
- `config.tool`이 있으면 장비 폴더 이름(`p.parent.parent.name`)이 같은 파일만, `config.day`가 있으면 날짜 폴더 이름(`p.parent.name`)이 같은 파일만 남깁니다.

`dg check defs`로 확인하고 UI에서 Reload합니다.

### 7. Launchpad로 config 넣어 실행하기

1. **Catalog**에서 `cd_files`를 클릭해 asset 화면을 엽니다.
2. Materialize 버튼 옆 화살표에서 **Open launchpad**를 고릅니다.
3. 왼쪽 편집기에 다음을 넣습니다.

   ```yaml
   ops:
     cd_files:
       config:
         tool: CDSEM-01
         day: "2026-12-02"
   ```

4. 실행하고 run 화면에서 성공했는지 봅니다. run 화면의 config 보기에서 방금 넣은 값이 기록됐는지도 확인합니다.

결과 파일 수를 확인합니다. 2026-12-02에 CDSEM-01은 로트 하나(웨이퍼 5장)를 쟀으므로 5개가 나와야 합니다.

```powershell
docker compose exec dagster python -c "import pickle; print(len(pickle.load(open('/opt/dagster/storage/storage/cd_files', 'rb'))))"
```

### 8. CLI로 config 넣어 실행하기

이번에는 `tool`만 넣어 봅니다. 컨테이너 셸 안에서 실행합니다(PowerShell에서 바로 치면 JSON 따옴표가 꼬이기 쉽습니다).

```bash
dg launch --assets cd_files --config-json '{"ops": {"cd_files": {"config": {"tool": "CDSEM-02"}}}}'
```

UI의 **Runs**에 이 run도 남았는지 확인합니다.

마지막으로 config 없이 **Materialize all**을 한 번 더 눌러, 다음 장을 전체 데이터로 시작할 수 있게 해 둡니다.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch03
```

채점 테스트가 확인하는 것:

- 2장 내용: 파서가 측정 파일을 제대로 읽고, `cd_files → cd_measurements`, `cd_measurements + defects → wafer_overview` 의존성이 그대로 있으며, 하루치 데이터로 웨이퍼 15행이 나온다
- resource `mes`, `drop_zone`이 등록돼 있다
- `MesDatabase`를 직접 만들어 `query`를 부르면 테스트 DB(`mes_test`, 3일치)의 로트 9개를 센다
- `DropZone.files("cdsem", "2026-12-02")`가 15개, `all_files()`가 이틀치 60개를 돌려준다
- config `{"tool": "CDSEM-01", "day": "2026-12-02"}`로 `cd_files`를 실행하면 그 장비, 그 날짜 경로만 나온다
- `wafer_overview`의 `product` 컬럼에 빈 값이 없다

테스트는 임시 drop 폴더와 테스트 DB를 쓰도록 환경 변수를 바꿔서 실행합니다. 그래서 resource의 접속 정보와 폴더 위치를 코드에 직접 적으면 테스트가 실패합니다. 지시대로 `dg.EnvVar`로 환경 변수에서 읽으세요.

`11 passed`가 나오면 끝입니다.

## 막히면

- **`dg check defs`가 resource가 없다고 합니다** → asset의 인자 이름이 `resources()`에 등록한 이름(`mes`, `drop_zone`)과 같은지, 인자의 타입 힌트가 `MesDatabase`, `DropZone`인지 확인하세요. 타입 힌트가 없으면 Dagster는 그 인자를 상류 asset으로 해석합니다.
- **`TypeError`나 `EnvVar` 관련 오류가 납니다** → `port`에 `dg.EnvVar("MES_PORT")`를 쓰지 않았는지 보세요. 정수 필드는 `dg.EnvVar.int("MES_PORT")`입니다. `EnvVar`를 f-string이나 `str()`에 넣어도 오류가 납니다.
- **`cd_measurements`가 "No objects to concatenate"로 실패합니다** → config로 고른 장비·날짜에 파일이 없어서 `cd_files`가 빈 목록을 돌려준 경우입니다. `lab/drop/cdsem/<장비>/` 아래에 그 날짜 폴더가 있는지 확인하세요.
- **Launchpad에서 config 오류가 납니다** → 맨 위 키가 `ops`인지, 그 아래가 asset 이름 `cd_files`인지, 날짜를 따옴표로 감쌌는지 확인하세요.
- **`DropZone` 테스트에서 개수가 다릅니다** → `is_file()`로 폴더를 걸렀는지, `files`의 패턴이 `*/{day}/*`인지 보세요.
- 정답: [`lab/solutions/ch03/src/fablab/defs/`](../../solutions/ch03/src/fablab/defs/) (`resources.py`, `measurements.py`)

## 더 해 보기

- UI의 **Deployment**에서 `fablab`을 열고 resource 목록을 찾아보세요. `mes`의 `password`가 값 대신 환경 변수 이름으로 보이는지, 어떤 asset이 이 resource를 쓰는지 확인해 보세요.
- `MeasurementFilter`에 필드를 하나 더 추가해 보세요. 예를 들어 `lot_id: str | None = None`으로 특정 로트의 파일만 고르게 만듭니다. Launchpad 편집기가 새 필드를 자동완성해 주는지 봅니다.
- MES의 `spec_limits` 테이블을 읽는 `mes_spec_limits` asset을 추가해 보세요. 5장에서 MES 테이블 다섯 개를 한꺼번에 다루는 방법을 배우기 전에 손으로 하나 만들어 보는 연습입니다. (채점 테스트는 그대로 통과해야 합니다.)
