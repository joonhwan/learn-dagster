# 2장 Lab: 측정 파일 asset 체인 만들기

## 목표

측정 파일을 찾고, 읽고, 웨이퍼별로 요약하는 asset 네 개를 만듭니다.

```
cd_files ──▶ cd_measurements ──┐
                               ├──▶ wafer_overview
defects ───────────────────────┘
```

다 끝나면 UI의 계보 그래프에 위 모양이 그대로 보이고, `wafer_overview`에 웨이퍼마다 한 줄씩 CD 평균과 결함 수가 들어 있어야 합니다.

## 시작 상태

1장 Lab을 끝낸 상태(`hello_fab`가 보이는 작업 공간)에서 시작합니다. 1장을 건너뛰었거나 작업 공간이 꼬였으면 1장 정답으로 맞추세요.

```powershell
cd lab
docker compose exec dagster bash /lab/scripts/catchup.sh ch01
```

이 장의 명령은 모두 `lab` 폴더에서 PowerShell로 실행합니다. 컨테이너 안에서 여러 명령을 이어서 칠 때는 셸을 하나 열어 두면 편합니다.

```powershell
docker compose exec dagster bash      # 컨테이너 안 셸. 작업 폴더는 /lab/workspace
```

## 단계

### 1. 지금 상태 확인하기

컨테이너 셸에서 정의를 검사하고 목록을 봅니다.

```bash
dg check defs
dg list defs
```

`All definitions loaded successfully.`와 함께 `hello_fab` 하나만 보이면 됩니다.

### 2. asset 파일 만들기

`dg scaffold`로 asset 파일의 틀을 만듭니다.

```bash
dg scaffold defs dagster.asset measurements.py
```

VS Code에서 `lab/workspace/src/fablab/defs/measurements.py`가 생겼는지 확인합니다. 안에는 `measurements`라는 빈 asset이 들어 있습니다. 이 내용을 아래 단계에서 바꿉니다.

1장의 `hello.py`는 이제 필요 없으니 지웁니다(`lab/workspace/src/fablab/defs/hello.py`).

### 3. 파일 목록 asset: `cd_files`

`measurements.py`의 내용을 지우고 다음 조건으로 다시 씁니다.

- 파일 위쪽에 `drop_dir()` 함수를 만듭니다. 환경 변수 `FABLAB_DROP_DIR`을 읽어 `Path`로 돌려주고, 값이 없으면 `/lab/drop`을 씁니다.
- `cd_files` asset은 `drop_dir()` 아래에서 `cdsem/*/*/*.csv` 모양의 파일을 모두 찾아 **정렬한 문자열 목록**(`list[str]`)을 돌려줍니다.
- `description`을 붙여 UI에 설명이 보이게 합니다.

필요한 import:

```python
import os
from pathlib import Path

import dagster as dg
import pandas as pd

from fablab.lib.parsers import parse_cd_file, parse_klarf_file
```

저장한 뒤 `dg check defs`로 확인합니다.

### 4. 파일을 읽는 asset: `cd_measurements`

- 인자로 `cd_files: list[str]`를 받습니다. **인자 이름이 asset 이름과 같아야** 의존성이 생깁니다.
- 파일마다 `parse_cd_file(path)`를 호출해 DataFrame 목록을 만들고, `pd.concat(..., ignore_index=True)`로 합쳐 돌려줍니다.

`dg list defs`를 실행해서 `cd_measurements`의 Deps 칸에 `cd_files`가 보이는지 확인합니다.

### 5. 결함 asset: `defects`

- 인자 없이, `drop_dir()` 아래의 `inspection/*/*/*.klarf` 파일을 모두 `parse_klarf_file`로 읽어 하나로 합칩니다.

### 6. fan-in asset: `wafer_overview`

- 인자로 `cd_measurements`와 `defects`를 받습니다.
- `(lot_id, wafer_id)`별로 CD 평균(`cd_mean`)과 결함 수(`defect_count`)를 구해 LEFT JOIN합니다.
- 결함이 없는 웨이퍼의 `defect_count`는 0으로 채웁니다.

pandas 문법은 책의 [fan-in 절](../../../book/02-first-assets.md#fan-in-여러-상류를-받는-asset)에 SQL과 나란히 설명돼 있습니다.

### 7. UI에서 materialize하기

1. UI(http://localhost:3000) 왼쪽 메뉴 **Deployment**에서 코드 로케이션 옆의 **Reload**를 누릅니다.
2. **Assets → Global asset lineage**에서 그래프가 목표의 모양과 같은지 봅니다.
3. **Materialize all**을 누르고, run 화면에서 네 단계가 모두 초록색이 되는지 봅니다.
4. `wafer_overview`를 클릭하고 마지막 materialize 결과를 확인합니다.

CLI로도 실행해 봅니다.

```bash
dg launch --assets "+wafer_overview"
```

### 8. 일부러 틀려 보기

`cd_measurements`의 인자 이름을 `cd_file`로 바꾸고 `dg check defs`를 실행해 보세요. 어떤 오류가 나는지 읽어 본 뒤 원래대로 돌려놓습니다.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch02
```

채점 테스트가 확인하는 것:

- 파서(`fablab.lib.parsers`)가 측정 파일을 제대로 읽는다(처음부터 들어 있는 코드라 통과해야 정상)
- `cd_files`, `cd_measurements`, `defects`, `wafer_overview`가 있고, 의존성이 목표 그림과 같다
- 하루치 데이터로 실행하면 `cd_files`는 15개, `wafer_overview`는 웨이퍼 수만큼 15행이고 `lot_id`, `wafer_id`, `cd_mean`, `defect_count` 컬럼이 있다

`6 passed`가 나오면 끝입니다.

## 막히면

- **UI에 새 asset이 안 보입니다** → Deployment에서 Reload를 누르세요. 그래도 안 되면 `docker compose restart dagster`.
- **`dg check defs`가 import 오류를 냅니다** → 파일 맨 위의 import를 확인하세요. `parse_cd_file`은 `fablab.lib.parsers`에 있습니다.
- **`wafer_overview`만 materialize했더니 실패합니다** → 상류 값이 아직 없어서 그렇습니다. Materialize all을 누르거나 `+wafer_overview`로 실행하세요.
- **`cd_files`가 빈 목록입니다** → 측정 파일이 없을 수 있습니다. 호스트의 `lab/drop/cdsem/` 아래에 파일이 있는지 보세요. 없으면 `docker compose exec dagster bash /lab/scripts/start.sh`를 다시 실행합니다.
- **테스트에서 행 수가 다릅니다** → `sorted`, `ignore_index=True`, `how="left"`를 빠뜨리지 않았는지 보세요.
- 정답: [`lab/solutions/ch02/src/fablab/defs/measurements.py`](../../solutions/ch02/src/fablab/defs/measurements.py)

## 더 해 보기

- `cd_files`처럼 결함 파일 목록을 `klarf_files` asset으로 따로 빼 보세요. 그래프 모양이 어떻게 바뀌나요? (채점 테스트는 그대로 통과해야 합니다.)
- 장비별 측정 파일 수를 세는 asset `files_per_tool`을 `cd_files` 아래에 추가해 보세요.
