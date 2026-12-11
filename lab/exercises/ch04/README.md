# 4장 Lab: Bronze 테이블을 Iceberg에 적재하기

## 목표

IO manager를 Iceberg로 바꾸고, 측정 파일과 MES 로트 정보를 원본 그대로 Bronze 테이블에 적재합니다.

```
drop 폴더 ··▶ bronze/cd_measurements   → Iceberg 테이블 bronze.cd_measurements
drop 폴더 ··▶ bronze/defects           → Iceberg 테이블 bronze.defects
MES DB    ··▶ bronze/mes_lots          → Iceberg 테이블 bronze.mes_lots
```

다 끝나면 DuckDB로 `lake.bronze.cd_measurements`를 SQL로 조회할 수 있고, 각 행에 `source_file`, `drop_date`, `ingested_at` 컬럼이 붙어 있어야 합니다.

## 시작 상태

3장 Lab을 끝낸 상태(`MesDatabase`, `DropZone` resource와 `mes_lots` asset이 있는 작업 공간)에서 시작합니다. 3장을 못 끝냈으면 3장 정답으로 맞추세요.

```powershell
cd lab
docker compose exec dagster bash /lab/scripts/catchup.sh ch03
```

명령은 모두 `lab` 폴더에서 PowerShell로 실행합니다. `bash`라고 표시한 블록은 컨테이너 안 셸(`docker compose exec dagster bash`)에서 실행합니다.

## 단계

### 1. 레이크하우스가 준비됐는지 확인하기

1장에서 `start.sh`를 실행했다면 `bronze`, `silver`, `gold` namespace가 이미 만들어져 있습니다. DuckDB로 테이블 목록을 조회해 봅니다.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py
```

아직 테이블이 없으니 빈 목록이 나오면 정상입니다. 오류가 나면 [막히면](#막히면)을 보세요.

RustFS 콘솔(http://localhost:9001, `fabadmin` / `fabadmin123`)에도 들어가서 `warehouse` 버킷이 있는지 봅니다.

### 2. `lib/lake.py` 만들기

`lab/workspace/src/fablab/lib/lake.py`를 새로 만들고 두 함수를 씁니다. 책의 [lib/lake.py 절](../../../book/04-iceberg-bronze.md#liblakepy-카탈로그-연결과-io-manager)을 보면서 작성하세요.

- `catalog_properties_from_env()`: 환경 변수 `FABLAB_CATALOG_URI`가 `http`로 시작하면 REST 카탈로그 설정 딕셔너리를, 아니면 SQL 카탈로그 설정(`type`, `uri`, `warehouse`)을 돌려줍니다. SQL 쪽은 채점 테스트가 씁니다.
- `make_iceberg_io_manager(properties)`: `PandasIcebergIOManager(name="lake", config=IcebergCatalogConfig(properties=properties))`를 돌려줍니다. **`namespace`는 지정하지 마세요.** asset key의 prefix가 namespace가 되게 하려는 것입니다.

필요한 import:

```python
from __future__ import annotations

import os

from dagster_iceberg.config import IcebergCatalogConfig
from dagster_iceberg.io_manager.pandas import PandasIcebergIOManager
```

### 3. IO manager 등록하기

`defs/resources.py`에서 `lib/lake.py`의 두 함수를 import하고, `resources()`의 딕셔너리에 한 줄을 추가합니다.

```python
"io_manager": make_iceberg_io_manager(catalog_properties_from_env()),
```

컨테이너 셸에서 확인합니다.

```bash
dg check defs
```

### 4. 3장의 asset 지우고 Bronze 폴더 만들기

- `defs/measurements.py`를 지웁니다. 이 파일의 asset들은 5장에서 Silver와 Gold로 다시 만듭니다.
- `defs/bronze/` 폴더를 만들고 빈 `__init__.py`를 둡니다.

### 5. 측정 파일 Bronze: `defs/bronze/measurements.py`

다음 조건으로 작성합니다.

- `load_drop_files(files, parse, empty)` 함수
  - 파일마다 `parse(path)`로 읽고, `drop_date` 컬럼에 부모 폴더 이름의 날짜(`pd.Timestamp(path.parent.name)`)를 넣습니다.
  - 파일이 하나도 없으면 `empty()`로 빈 표를 만듭니다.
  - `drop_date`와 `ingested_at`(지금 시각, 초 단위로 자름)의 타입을 `datetime64[us]`로 맞춥니다.
- asset `bronze_cd_measurements`: key는 `["bronze", "cd_measurements"]`, `kinds={"iceberg", "pandas"}`, `drop_zone.all_files("cdsem")`을 `parse_cd_file`, `empty_cd_frame`으로 읽습니다. `context.log.info`로 파일 수와 행 수를 남깁니다.
- asset `bronze_defects`: key는 `["bronze", "defects"]`, `"inspection"` 파일을 `parse_klarf_file`, `empty_klarf_frame`으로 읽습니다.

필요한 import:

```python
from collections.abc import Callable
from pathlib import Path

import dagster as dg
import pandas as pd

from fablab.defs.resources import DropZone
from fablab.lib.parsers import empty_cd_frame, empty_klarf_frame, parse_cd_file, parse_klarf_file
```

### 6. MES Bronze: `defs/bronze/mes.py`

- asset `bronze_mes_lots`: key는 `["bronze", "mes_lots"]`, `mes.query("SELECT * FROM lots")`의 결과를 그대로 돌려줍니다. 3장과 달리 **모든 컬럼**을 가져옵니다.

`dg check defs`, `dg list defs`로 asset 세 개가 `bronze/...` key로 보이는지 확인합니다.

### 7. materialize하고 SQL로 조회하기

1. UI(http://localhost:3000)의 **Deployment**에서 코드 로케이션(`workspace`) 옆의 **Reload**를 누릅니다.
2. **Catalog**에서 Bronze asset 세 개를 확인합니다. 그다음 **Lineage**로 가서 **Materialize all**을 누릅니다.
3. run이 끝나면 `bronze/cd_measurements`의 run 로그에서 "파일 105개, 945행" 같은 메시지를 찾아봅니다(기본 실습 데이터 기준).

DuckDB로 조회합니다.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT count(*) FROM lake.bronze.cd_measurements"
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT lot_id, wafer_id, site, cd_nm, drop_date, ingested_at, source_file FROM lake.bronze.cd_measurements LIMIT 5"
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT * FROM lake.bronze.mes_lots"
```

기본 실습 데이터라면 `cd_measurements`는 945행, `mes_lots`는 21행입니다.

### 8. 스냅샷 이력 보기 (선택)

Bronze asset을 한 번 더 materialize한 다음, 컨테이너 셸에서 `python`을 실행해 아래를 입력합니다.

<!-- illustrative -->
```python
import sys
sys.path.insert(0, "/lab/scripts")
from init_lake import catalog
table = catalog.load_table("bronze.cd_measurements")
for entry in table.history():
    print(entry.snapshot_id, entry.timestamp_ms)
```

행 수는 그대로인데 이력은 늘어났는지 확인합니다. RustFS 콘솔에서 `warehouse/lake/` 아래의 `metadata/` 폴더 파일이 늘어나는 것도 볼 수 있습니다.

### 9. 일부러 틀려 보기

`bronze_mes_lots`의 key를 `["raw", "mes_lots"]`로 바꾸고 Reload한 뒤 materialize해 보세요. `raw` namespace는 `init_lake.py`가 만들지 않았으므로 실패합니다. 어떤 오류가 나는지 읽어 본 뒤 원래대로 돌려놓습니다.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch04
```

채점 테스트는 여러분이 실습하는 레이크하우스와 MES DB를 건드리지 않습니다. 임시 폴더에 SQLite 카탈로그와 drop 폴더를 만들고, 별도의 `mes_test` DB(3일치, 로트 9개)를 씁니다. 확인하는 것:

- 파서와 resource(2~3장 내용)가 그대로 동작한다
- 하루치 측정 파일로 `bronze/cd_measurements`, `bronze/defects`를 materialize하면 Iceberg 테이블 `bronze.cd_measurements`가 135행(로트 3 × 웨이퍼 5 × 사이트 9)이고, `cd_nm`, `lot_id`, `wafer_id`, `drop_date`, `source_file` 컬럼이 있다
- `bronze.defects`에 행이 있고 `defect_class` 컬럼이 있다
- `bronze/mes_lots` asset이 있고, materialize하면 `bronze.mes_lots`가 9행이며 `lot_id`, `product`, `recipe_id` 컬럼이 있다

`9 passed`가 나오면 끝입니다.

## 막히면

- **`lake_sql.py`가 접속 오류를 냅니다** → 레이크하우스 컨테이너가 안 떴을 수 있습니다. `docker compose ps`로 `rustfs`, `iceberg-rest`가 실행 중인지, `catalog-init`이 정상 종료(Exited (0))했는지 보세요. namespace가 없으면 `docker compose exec dagster python /lab/scripts/init_lake.py`를 실행합니다.
- **materialize가 namespace를 찾을 수 없다는 오류로 실패합니다** → asset key의 첫 부분이 `bronze`인지 보세요. IO manager에 `namespace=`를 넣었다면 빼세요.
- **스키마나 타입 오류(timestamp 정밀도 등)가 납니다** → `drop_date`, `ingested_at`을 `datetime64[us]`로 맞췄는지 보세요. 한 번 잘못된 스키마로 테이블이 만들어졌다면 `docker compose exec dagster python /lab/scripts/reset_lake.py`로 레이크를 비우고 다시 materialize합니다.
- **UI에 옛 asset(`wafer_overview` 등)이 그대로 보입니다** → `defs/measurements.py`를 지웠는지 확인하고 **Deployment**에서 **Reload**를 누르세요.
- **`dg check defs`가 import 오류를 냅니다** → `defs/bronze/__init__.py`가 있는지, `lib/lake.py`의 import 경로(`dagster_iceberg.io_manager.pandas`)가 맞는지 보세요.
- 정답: [`lab/solutions/ch04/`](../../solutions/ch04/)

## 더 해 보기

- `SELECT tool, count(DISTINCT source_file) FROM lake.bronze.cd_measurements GROUP BY tool`로 장비별 파일 수를 세 보세요. `source_file` 컬럼이 왜 필요한지 감이 옵니다.
- `bronze.defects`에서 `defect_class`별 결함 수와 평균 크기(`size_um`)를 구해 보세요. 5장에서는 크기가 0.3um 이상인 결함을 치명 결함(killer)으로 표시합니다.
