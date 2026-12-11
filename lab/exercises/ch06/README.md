# 6장 Lab: 원천부터 Gold까지 계보 잇기

## 목표

장비 파일과 MES 테이블을 external asset으로 등록해서 계보 그래프의 출발점을 만들고, 모든 테이블에 스키마, 행 수, 컬럼 계보 메타데이터와 owner, tag를 붙입니다. 마지막으로 "Gold 값이 이상할 때 원천까지 거슬러 올라가기"를 직접 해 봅니다.

```
source/cdsem_files ──────▶ bronze/cd_measurements ──▶ silver/... ──▶ gold/...
source/inspection_files ─▶ bronze/defects ──────────▶ silver/... ──▶ gold/...
source/mes/<테이블> ──────▶ bronze/mes_<테이블>        (5개가 1:1로)
```

## 시작 상태

5장 Lab을 끝낸 상태(Bronze, Silver, Gold가 모두 materialize되는 작업 공간)에서 시작합니다. 5장을 못 끝냈으면 5장 정답으로 맞추세요.

```powershell
cd lab
docker compose exec dagster bash /lab/scripts/catchup.sh ch05
```

명령은 모두 `lab` 폴더에서 PowerShell로 실행합니다. `bash`라고 표시한 블록은 컨테이너 안 셸(`docker compose exec dagster bash`)에서 실행합니다.

## 단계

### 1. 원천 등록하기: `defs/sources.py`

새 파일을 만들고 다음을 정의합니다.

- `MES_TABLES = ["tools", "recipes", "spec_limits", "lots", "wafers"]` (5장의 `bronze/mes.py`에서 옮겨 옵니다)
- `cdsem_files`: key `["source", "cdsem_files"]`, `group_name="sources"`, `kinds={"file"}`, `owners=["team:equipment"]`, 설명과 `metadata`(파일 위치, 형식)
- `inspection_files`: key `["source", "inspection_files"]`, 나머지는 위와 같은 방식
- `mes_tables`: 테이블마다 key `["source", "mes", table]`, `kinds={"postgres"}`, `owners=["team:mes"]`인 `dg.AssetSpec`의 리스트

Reload한 뒤 UI에서 `sources` 그룹이 생기고 원천 asset 7개가 보이는지 확인합니다. 원천 asset을 클릭해서 **Materialize 버튼이 없는 것**도 확인합니다.

### 2. Bronze를 원천에 잇기

`defs/bronze/measurements.py`

- `bronze/cd_measurements`에 `deps=[["source", "cdsem_files"]]`, `bronze/defects`에 `deps=[["source", "inspection_files"]]`를 추가합니다.

`defs/bronze/mes.py`

- `MES_TABLES`를 `from fablab.defs.sources import MES_TABLES`로 가져옵니다.
- `@dg.multi_asset`에 `deps=[["source", "mes", t] for t in MES_TABLES]`를 추가합니다.

여기서 일단 Reload하고 그래프를 보세요. `bronze/mes_lots`를 클릭해 상류를 보면 MES 원천 **다섯 개가 모두** 연결돼 있을 겁니다. 이제 `internal_asset_deps`를 추가합니다.

```python
internal_asset_deps={f"mes_{t}": {dg.AssetKey(["source", "mes", t])} for t in MES_TABLES},
```

다시 Reload하면 원천과 Bronze가 1:1로 이어집니다.

### 3. 메타데이터 도우미: `lib/metadata.py`

책의 [메타데이터 절](../../../book/06-lineage.md#메타데이터-테이블-정보와-컬럼-계보)을 보면서 두 함수를 만듭니다.

- `table_metadata(df)`: `dagster/column_schema`(`dg.TableSchema`)와 `dagster/row_count`를 담은 딕셔너리
- `column_lineage(deps)`: `{"내 컬럼": [("상류 key", "상류 컬럼"), ...]}`를 받아 `dagster/column_lineage`(`dg.TableColumnLineage`)를 담은 딕셔너리

### 4. 메타데이터, owner, tag 붙이기

레이어별 공통 설정 딕셔너리(`BRONZE`, `SILVER`, `GOLD`)와 MES의 `_bronze_out`에 다음을 추가합니다.

<!-- illustrative -->
```python
owners=["team:fab-data"],
tags={"layer": "bronze"},   # silver, gold는 각자의 레이어 이름
```

그리고 asset마다 메타데이터를 붙입니다.

- **Bronze 측정 파일 2개**: `context.add_output_metadata({**table_metadata(df), "files": len(files)})`
- **Bronze MES**: `yield dg.Output(df, output_name=..., metadata=table_metadata(df))`
- **Silver 2개**: `table_metadata(out)` + `column_lineage(...)`. `silver/cd_measurements`에는 정제 단계 전후 행 수로 `dropped_missing`, `dropped_duplicates`도 계산해서 붙입니다. 컬럼 계보는 최소한 다음을 적습니다.
  - `in_spec` ← `bronze/cd_measurements.cd_nm`, `bronze/mes_spec_limits.lsl_nm`, `bronze/mes_spec_limits.usl_nm`
  - `is_killer` ← `bronze/defects.size_um`
- **Gold 3개**: `table_metadata(out)` + `column_lineage(...)`. 각 Gold 컬럼이 어느 상류 컬럼에서 계산되는지 코드를 보며 직접 적어 보세요(예: `lot_yield.yield_pct` ← `gold/wafer_quality.passed`).

`dg check defs`로 확인합니다.

### 5. UI에서 메타데이터 보기

1. Reload하고 **Materialize all**을 누릅니다. 원천은 Dagster가 만드는 데이터가 아니므로 run에 들어가지 않습니다.
2. `bronze/cd_measurements`를 클릭해서 컬럼 표(이름, 타입)와 행 수, `files` 값을 확인합니다.
3. `silver/cd_measurements`의 최근 materialize 메타데이터에서 `dropped_missing`, `dropped_duplicates`, `dagster/column_lineage`를 찾습니다. 컬럼 계보가 **JSON 형태**로 보이면 정상입니다. 컬럼 계보를 그래프로 보여 주는 화면은 Dagster+에만 있습니다.
4. asset 화면에서 owner `team:fab-data`와 tag `layer`가 보이는지 확인합니다.

### 6. asset selection으로 골라 보기

왼쪽 메뉴 **Lineage** 화면 위쪽 입력창에 다음을 하나씩 넣어 봅니다.

```
+key:"gold/lot_yield"
1+key:"gold/lot_yield"
key:"source/mes/spec_limits"+
owner:"team:equipment"
tag:"layer"="silver"
group:"gold" or group:"sources"
```

각각 무엇이 남는지, `+key:...`와 `1+key:...`가 어떻게 다른지 비교합니다.

CLI로도 해 봅니다. 컨테이너 셸에서 실행합니다.

```bash
dg list defs --assets '+key:"gold/lot_yield"'
dg list defs --assets 'key:"source/mes/spec_limits"+'
```

### 7. 시나리오: Gold 값이 이상할 때

5장 6단계에서 이상 데이터를 만들지 않았다면 지금 만들고 **Materialize all**을 누릅니다.

```powershell
docker compose exec dagster python -m datagen reset
docker compose exec dagster python -m datagen generate --anomalies
```

책의 [시나리오 절](../../../book/06-lineage.md#시나리오-gold-값이-이상할-때-원천까지-거슬러-올라가기)을 따라가며 다음 질문에 답해 보세요. 답은 팀원과 함께 정리합니다.

1. 수율이 100%가 아닌 로트는 어느 것인가?

   ```powershell
   docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT * FROM lake.gold.lot_yield WHERE yield_pct < 100 ORDER BY drop_date"
   ```

2. 그 로트에서 불합격한 웨이퍼는 무엇이고, CD 문제인가 결함 문제인가? (`gold.wafer_quality`의 `sites_out_of_spec`, `killer_defects`)
3. 스펙을 벗어난 CD 값은 어느 파일에서 왔나? (`silver.cd_measurements`의 `source_file`)
4. 그 파일의 원천은 누가 관리하나? (UI에서 `source/cdsem_files`의 owner)
5. `silver/cd_measurements`의 `dropped_missing`, `dropped_duplicates`는 각각 몇인가? 이상 데이터를 만들기 전과 비교해 보세요.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch06
```

채점 테스트는 임시 SQLite 카탈로그, 임시 drop 폴더, `mes_test` DB를 씁니다. 확인하는 것:

- 2~5장 내용이 그대로 동작한다
- `source/cdsem_files`, `source/inspection_files`, `source/mes/lots`, `source/mes/spec_limits`가 정의돼 있고, `bronze/cd_measurements` → `source/cdsem_files`, `bronze/defects` → `source/inspection_files`, `bronze/mes_lots` → `source/mes/lots` 의존성이 있다
- Bronze 파일 테이블, Silver, Gold의 asset 7개에 owner가 있고, `layer` 태그 값이 각자의 레이어 이름이다
- 하루치 데이터로 materialize하면 `bronze/cd_measurements`의 `dagster/row_count`가 135이고 `dagster/column_schema`가 있다
- `silver/cd_measurements`의 컬럼 계보에서 `in_spec`이 `bronze/cd_measurements.cd_nm`과 `bronze/mes_spec_limits.usl_nm`에 의존한다
- Gold 3개 모두에 `dagster/column_lineage`가 있다

`16 passed`가 나오면 끝입니다.

## 막히면

- **원천 asset이 UI에 안 보입니다** → `sources.py`가 `defs/` 바로 아래에 있는지, `AssetSpec`이 모듈 최상위 변수에 들어 있는지 보세요.
- **`bronze/mes_lots`의 상류에 MES 원천이 다섯 개 다 붙어 있습니다** → `internal_asset_deps`를 빠뜨렸습니다. 키는 출력 이름(`mes_lots`), 값은 `AssetKey`의 집합입니다.
- **`dg check defs`가 순환 import 오류를 냅니다** → `sources.py`가 `bronze/mes.py`를 import하지 않는지 보세요. 방향은 `bronze/mes.py` → `sources.py` 하나여야 합니다.
- **컬럼 계보에서 asset key를 찾지 못한다는 오류가 납니다** → `("silver/cd_measurements", "cd_nm")`처럼 key를 `/`로 이은 문자열로 적었는지 보세요.
- **원천을 함께 골랐더니 materialize가 안 됩니다** → 원천(external asset)은 Dagster가 만들 수 없습니다. UI에서 고를 때나 CLI `dg launch --assets`에 줄 때 `source/...`를 빼세요.
- 정답: [`lab/solutions/ch06/`](../../solutions/ch06/)

## 더 해 보기

- `source/cdsem_files`의 `metadata`에 장비 목록(`CDSEM-01`, `CDSEM-02`)과 파일 예시 경로를 추가해 보세요. 처음 보는 사람에게 원천 설명으로 충분한가요?
- `gold/cd_spc`의 `cpk` 컬럼 계보를 적었다면, `n`, `cd_mean`, `cd_std`의 계보도 추가해 보세요. 어디까지 적는 것이 현실적인지 이야기해 보세요.
