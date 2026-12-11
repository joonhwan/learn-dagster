# 10장 Lab: 장비 파일 수집기를 Component로 바꾸기

## 목표

9장까지 Python으로 두 번 쓴 Bronze 측정 asset을 Component 하나와 YAML 두 장으로 바꿉니다.

```
components/measurement_ingest.py   ← MeasurementFileIngest (구현, 한 번만)
defs/bronze/cdsem/defs.yaml        ← bronze/cd_measurements   (설정)
defs/bronze/inspection/defs.yaml   ← bronze/defects           (설정)
defs/bronze/measurements.py        ← 지운다
```

다 끝나면 asset key, 체크, 계보 그래프가 9장과 똑같아야 합니다. Silver와 Gold 코드는 건드리지 않습니다.

## 시작 상태

9장 Lab을 끝낸 상태에서 시작합니다. 9장을 못 끝냈으면 9장 정답으로 맞추세요. (9장의 단위 테스트 `tests/test_units.py`도 함께 복사됩니다.)

```powershell
cd lab
docker compose exec dagster bash /lab/scripts/catchup.sh ch09
```

> **앞 장을 건너뛰고 왔다면**: `catchup.sh`는 코드만 맞춥니다. 레이크에는 6장까지의 partition 없는 테이블이, drop 폴더에는 5·6장의 이상 데이터가 남아 있을 수 있습니다. 그러면 run이 실패합니다. 아래 명령으로 레이크와 drop 폴더를 깨끗하게 만들고 MES 테이블을 다시 채운 뒤 시작하세요.
>
> ```powershell
> docker compose exec dagster bash /lab/scripts/fresh_lake.sh
> ```

이 Lab의 명령은 대부분 컨테이너 셸(`docker compose exec dagster bash`)의 `/lab/workspace`에서 실행합니다.

## 단계

### 1. Component 클래스 만들기

`lab/workspace/src/fablab/components/` 폴더를 만들고, 빈 `__init__.py`와 `measurement_ingest.py`를 만듭니다.

`measurement_ingest.py`에 다음을 씁니다.

1. 파서 표 `PARSERS`: `"cdsem"`은 `(parse_cd_file, empty_cd_frame)`, `"klarf"`는 `(parse_klarf_file, empty_klarf_frame)`.
2. 클래스 `MeasurementFileIngest(dg.Component, dg.Model, dg.Resolvable)`와 필드:
   - `asset_key: str`, `folder: str`, `parser: Literal["cdsem", "klarf"]`, `source_key: str`, `required_column: str`, `check_name: str`, `description: str = ""`
3. `build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions` 메서드:
   - `PARSERS[self.parser]`로 파서 함수와 빈 표 함수를 꺼냅니다.
   - `dg.AssetKey.from_user_string(self.asset_key)`로 key를 만듭니다.
   - 안쪽에 `@dg.asset(...)` 함수를 정의합니다. 데코레이터 인자는 9장의 `BRONZE` 설정 묶음 + `key`, `deps`, `description`, `pool=lake_pool(*key.path)`, `check_specs`(blocking)입니다.
   - 함수 본문은 9장의 `load_drop_files`와 asset 본문을 합친 것입니다. 폴더, 컬럼, 체크 이름은 설정 값을 씁니다.
   - `dg.Definitions(assets=[...])`를 돌려줍니다.

필요한 import:

```python
from typing import Literal

import dagster as dg
import pandas as pd

from fablab.defs.resources import DropZone
from fablab.lib.lake import lake_pool
from fablab.lib.metadata import table_metadata
from fablab.lib.parsers import empty_cd_frame, empty_klarf_frame, parse_cd_file, parse_klarf_file
from fablab.partitions import daily_partitions
```

저장하고 Component가 등록됐는지 봅니다.

```bash
dg list components
```

목록에 `fablab.components.measurement_ingest.MeasurementFileIngest`가 보이면 됩니다. (`pyproject.toml`의 `registry_modules = ["fablab.components.*"]` 덕분입니다. 이 설정은 starter부터 들어 있습니다.)

### 2. Python Bronze asset 지우기

`lab/workspace/src/fablab/defs/bronze/measurements.py`를 지웁니다. 같은 폴더의 `mes.py`와 `__init__.py`는 그대로 둡니다.

지금 `dg check defs`를 실행하면 Silver가 찾는 상류 `bronze/cd_measurements`, `bronze/defects`가 없어서 오류가 나는 게 정상입니다. 어떤 오류인지 읽어 두세요.

### 3. defs.yaml 두 장 쓰기

`defs/bronze/cdsem/defs.yaml`을 만듭니다.

- `type`: `fablab.components.measurement_ingest.MeasurementFileIngest`
- `attributes`: `asset_key: bronze/cd_measurements`, `folder: cdsem`, `parser: cdsem`, `source_key: source/cdsem_files`, `required_column: cd_nm`, `check_name: cd_values_present`, 그리고 `description`

`defs/bronze/inspection/defs.yaml`도 같은 모양으로 만듭니다(`bronze/defects`, `inspection`, `klarf`, `source/inspection_files`, `defect_class`, `defect_class_present`).

(선택) 폴더와 YAML 틀을 손으로 만드는 대신 `scaffold` 명령을 써 볼 수도 있습니다. 만들어진 파일을 열어 내용을 채우세요.

```bash
dg scaffold defs fablab.components.measurement_ingest.MeasurementFileIngest bronze/cdsem
```

### 4. 정의 확인하기

```bash
dg check defs
dg list defs
```

- `All definitions loaded successfully.`가 나와야 합니다.
- `dg list defs`에 `bronze/cd_measurements`, `bronze/defects`가 있고, 체크 `cd_values_present`, `defect_class_present`가 보여야 합니다.

### 5. 단위 테스트 고치기

`tests/test_units.py`의 `test_bronze_cd_reads_only_its_partition`은 이제 없는 함수(`fablab.defs.bronze.measurements.bronze_cd_measurements`)를 import합니다. 이 테스트를 지우고, 이 테스트만 쓰던 import(`date`, `generate_files`, `bronze_cd_measurements`, `DropZone`)도 정리합니다. import 한 줄이라도 남아 있으면 파일 전체가 불러와지지 않아 나머지 테스트도 실행되지 않습니다.

```bash
pytest tests -q
```

`2 passed`가 나와야 합니다.

### 6. UI에서 확인하기

1. UI에서 **Reload**를 누릅니다.
2. 왼쪽 메뉴 **Lineage**(Global asset lineage)의 그래프가 9장과 같은지 봅니다.
3. **Catalog**에서 `bronze/cd_measurements`를 클릭해 설명이 YAML의 `description`으로 바뀌었는지, Checks 탭에 `cd_values_present`가 있는지 봅니다.
4. `daily_measurement_job`을 파티션 `2026-12-03`으로 실행하고, 체크가 모두 통과하는지 봅니다.

### 7. 일부러 YAML 틀려 보기

`defs/bronze/cdsem/defs.yaml`을 다음처럼 하나씩 바꾸고, 바꿀 때마다 `dg check defs`를 실행해 오류 메시지를 읽어 봅니다. 확인이 끝나면 매번 원래대로 돌려놓습니다.

1. `parser: cdsem` → `parser: sem`
2. `required_column` 줄을 지우기
3. `folder:`를 `folders:`로 바꾸기 (속성 이름 오타도 잡아 주나요?)
4. `type`의 클래스 이름을 `MeasurementFileIngestt`로 바꾸기

어떤 실수는 잡히고 어떤 실수는 안 잡히는지 적어 두세요. 모임에서 비교해 봅니다.

### 8. 읽기 과제: dagster-open-platform

[dagster-open-platform](https://github.com/dagster-io/dagster-open-platform) 저장소를 브라우저로 열고, 책의 [읽기 과제 절](../../../book/10-components.md#읽기-과제-dagster-open-platform)에 있는 다섯 가지 질문에 대한 답을 적어 옵니다. 코드는 복사하지 않습니다.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch10
```

채점 테스트가 확인하는 것(앞 장의 테스트도 함께 돕니다. 8, 9장 테스트가 그대로 통과해야 구현만 바뀐 것입니다):

- `fablab.components.measurement_ingest.MeasurementFileIngest`가 있고 `dg.Component`를 상속한다.
- `defs/` 아래에 `MeasurementFileIngest`를 쓰는 `defs.yaml`이 두 개 이상 있고, `defs/bronze/measurements.py`는 없다.
- Component가 만든 `bronze/cd_measurements`, `bronze/defects`에 체크 `cd_values_present`, `defect_class_present`가 그대로 있다.

`31 passed`가 나오면 끝입니다.

## 막히면

- **`dg list components`에 내 Component가 안 보입니다** → `components/__init__.py`가 있는지, 클래스가 `dg.Component`를 상속하는지, `pyproject.toml`에 `registry_modules`가 있는지 보세요.
- **`dg check defs`가 같은 asset key가 두 번 정의됐다고 합니다** → `defs/bronze/measurements.py`를 지우지 않았거나, YAML의 `asset_key`가 두 파일에서 같습니다.
- **`dg check defs`가 `type`을 찾을 수 없다고 합니다** → `type`은 파일 경로가 아니라 모듈 경로입니다. `fablab/components/measurement_ingest.py`의 클래스라면 `fablab.components.measurement_ingest.MeasurementFileIngest`입니다.
- **run에서 체크가 기록되지 않습니다** → `AssetCheckSpec`의 이름과 `AssetCheckResult`의 `check_name`이 같은 설정 값(`self.check_name`)에서 오는지 보세요.
- **`pytest tests -q`가 import 오류로 아무 테스트도 못 돌립니다** → 5단계의 import 정리를 다시 확인하세요.
- 정답: [`lab/solutions/ch10/`](../../solutions/ch10/src/fablab/components/measurement_ingest.py) (YAML은 `lab/solutions/ch10/src/fablab/defs/bronze/*/defs.yaml`)

## 더 해 보기

- 새 장비 종류를 추가하는 설계를 해 보세요. 데이터 생성기가 오버레이 파일을 만들지 않으므로 끝까지 실행할 수는 없습니다. 대신 (1) 오버레이 파일 형식을 정하고 샘플 파일 하나를 직접 써 보고, (2) `lib/parsers.py`에 들어갈 파서 함수의 모양, (3) `PARSERS`와 `Literal`에 생길 변화, (4) `defs/bronze/overlay/defs.yaml`을 종이에 적어 보세요. 실제로 파일을 만들어 넣었다면 실험이 끝난 뒤 반드시 지워서 채점 테스트가 그대로 통과하게 둡니다.
- Component에 필드를 하나 더해 보세요. 예를 들어 `owners: list[str] = ["team:fab-data"]`를 추가하고 YAML에서 장비 종류마다 다른 담당 팀을 적어 봅니다. UI의 asset 소유자가 바뀌는지 확인하세요.
- 같은 일을 팩토리 함수로 구현하면 코드가 어떻게 되는지 책의 예시를 보고 비교해 보세요. 우리 팀이라면 어느 쪽을 고를까요?
