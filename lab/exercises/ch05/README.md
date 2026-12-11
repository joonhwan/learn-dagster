# 5장 Lab: Silver와 Gold 만들기

## 목표

Bronze 위에 Silver와 Gold를 쌓아 메달리온 파이프라인을 완성합니다.

```
bronze/cd_measurements ──┐
bronze/mes_spec_limits ──┴─▶ silver/cd_measurements ──┬─▶ gold/wafer_quality ──┐
bronze/defects ────────────▶ silver/defects ──────────┘                        ├─▶ gold/lot_yield
bronze/mes_lots ───────────────────────────────────────────────────────────────┘
                             silver/cd_measurements ────▶ gold/cd_spc
bronze/mes_tools, mes_recipes, mes_wafers  (multi_asset으로 함께 적재)
```

다 끝나면 UI에서 그룹 세 개(bronze, silver, gold)가 보이고, DuckDB로 `lake.gold.lot_yield`를 조회해 로트별 수율을 볼 수 있어야 합니다.

## 시작 상태

4장 Lab을 끝낸 상태(Bronze asset 세 개가 Iceberg에 적재되는 작업 공간)에서 시작합니다. 4장을 못 끝냈으면 4장 정답으로 맞추세요.

```powershell
cd lab
docker compose exec dagster bash /lab/scripts/catchup.sh ch04
```

명령은 모두 `lab` 폴더에서 PowerShell로 실행합니다. `bash`라고 표시한 블록은 컨테이너 안 셸(`docker compose exec dagster bash`)에서 실행합니다.

## 단계

### 1. Bronze에 그룹 붙이기

`defs/bronze/measurements.py`의 `BRONZE` 딕셔너리에 `group_name="bronze"`를 추가합니다. Reload한 뒤 UI 왼쪽 목록에서 `bronze` 그룹이 생겼는지 봅니다.

### 2. MES 테이블 다섯 개를 multi_asset으로

`defs/bronze/mes.py`를 다시 씁니다. 4장의 `bronze_mes_lots`는 지웁니다.

- `MES_TABLES = ["tools", "recipes", "spec_limits", "lots", "wafers"]`
- `_bronze_out(table)` 도우미: key `["bronze", f"mes_{table}"]`, `group_name="bronze"`, `kinds={"iceberg", "pandas"}`, 설명을 가진 `dg.AssetOut`을 돌려줍니다.
- `@dg.multi_asset(outs={f"mes_{t}": _bronze_out(t) for t in MES_TABLES})`로 함수 `bronze_mes_tables`를 만들고, 테이블마다 `SELECT *` 결과를 `yield dg.Output(df, output_name=f"mes_{table}")`로 내보냅니다.

`dg list defs`로 `bronze/mes_tools`부터 `bronze/mes_wafers`까지 다섯 개가 보이는지 확인합니다.

### 3. Silver: `defs/silver.py`

`SILVER = dict(group_name="silver", kinds={"iceberg", "pandas"})`를 두고 asset 두 개를 만듭니다.

**`silver/cd_measurements`** (함수 이름 `silver_cd_measurements`)

- `ins`로 `bronze/cd_measurements`(인자 `bronze_cd`)와 `bronze/mes_spec_limits`(인자 `spec_limits`)를 받습니다.
- `cd_nm`이 비어 있는 행을 지웁니다.
- `lot_id`, `wafer_id`, `site`, `measured_at`이 같은 행은 하나만 남깁니다(`_rescan` 중복 제거).
- 스펙 표의 `recipe_id`를 `recipe`로 바꿔 `lsl_nm`, `usl_nm`을 LEFT JOIN하고, `in_spec`(bool)을 계산합니다.
- 컬럼 순서는 다음 목록으로 고정합니다.

```python
CD_COLUMNS = ["drop_date", "tool", "recipe", "lot_id", "wafer_id", "measured_at", "site",
              "x_mm", "y_mm", "cd_nm", "lsl_nm", "usl_nm", "in_spec", "source_file"]
```

**`silver/defects`** (함수 이름 `silver_defects`)

- `bronze/defects`를 받아 `lot_id`, `wafer_id`, `defect_id` 기준으로 중복을 지웁니다.
- `defect_class`를 대문자로 바꾸고 공백을 지웁니다.
- `size_um >= 0.3`이면 `is_killer = True`입니다.

```python
DEFECT_COLUMNS = ["drop_date", "tool", "lot_id", "wafer_id", "inspected_at", "defect_id",
                  "x_um", "y_um", "size_um", "defect_class", "is_killer", "source_file"]
```

`dg check defs`로 확인합니다.

### 4. Gold: `defs/gold.py`

`GOLD = dict(group_name="gold", kinds={"iceberg", "pandas"})`, 그리고 스키마를 고정하는 `_typed(df, types)` 함수를 먼저 만듭니다. 테이블별 타입 딕셔너리(`WAFER_QUALITY_TYPES`, `LOT_YIELD_TYPES`, `CD_SPC_TYPES`)는 정답 파일 [`gold.py`](../../solutions/ch05/src/fablab/defs/gold.py)의 위쪽에서 복사해 와도 됩니다. 계산 로직은 직접 써 보세요.

- **`gold/wafer_quality`**: Silver 두 개를 받아 `(drop_date, lot_id, wafer_id, recipe)`별로 `cd_mean`, `cd_std`, `sites_out_of_spec`을, `(lot_id, wafer_id)`별로 `defect_count`, `killer_defects`를 구해 LEFT JOIN합니다. 결함 밀도(`defect_count / 웨이퍼 면적`)와 `passed`(스펙 이탈 사이트 0개 그리고 치명 결함 2개 이하)를 계산합니다.
- **`gold/lot_yield`**: `gold/wafer_quality`와 `bronze/mes_lots`를 받아 `(drop_date, lot_id)`별 측정 웨이퍼 수, 합격 웨이퍼 수, `yield_pct`를 구하고 제품명(`product`)을 붙입니다.
- **`gold/cd_spc`**: `silver/cd_measurements`를 받아 `(drop_date, tool, recipe)`별 `n`, `cd_mean`, `cd_std`, `lsl_nm`, `usl_nm`, `cpk`를 구합니다. `cpk = min(usl - mean, mean - lsl) / (3 * std)`.

각 asset은 마지막에 `_typed(df, ...)`를 거친 결과를 돌려줍니다.

### 5. 전체 materialize하고 조회하기

1. UI에서 **Reload**를 누르고 **Lineage** 화면에서 그래프가 목표 그림과 같은지 봅니다. 그룹 세 개가 상자로 묶여 보여야 합니다.
2. **Materialize all**을 누릅니다. run 화면에서 Bronze → Silver → Gold 순서로 실행되는지 봅니다.
3. DuckDB로 조회합니다.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT * FROM lake.gold.lot_yield ORDER BY drop_date, lot_id"
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT tool, recipe, round(avg(cpk), 2) AS cpk FROM lake.gold.cd_spc GROUP BY 1, 2 ORDER BY 1, 2"
```

기본 실습 데이터(7일)라면 `gold.wafer_quality`는 105행, `gold.lot_yield`는 21행입니다.

### 6. 이상 데이터로 정제 규칙 확인하기

기본 데이터에는 결측이나 중복이 없어서 Silver의 정제 규칙이 하는 일이 잘 안 보입니다. 이상 데이터를 섞어서 다시 만들어 봅니다.

```powershell
docker compose exec dagster python -m datagen reset
docker compose exec dagster python -m datagen generate --anomalies
```

UI에서 **Materialize all**을 다시 누르고 행 수를 비교합니다.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT count(*) FROM lake.bronze.cd_measurements"
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT count(*) FROM lake.silver.cd_measurements"
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT source_file FROM lake.bronze.cd_measurements WHERE source_file LIKE '%_rescan%' LIMIT 3"
```

날마다 `_rescan` 중복 파일 하나(9행)와 CD 결측 1행이 섞이므로, Bronze는 1008행(945 + 7 × 9), Silver는 938행(945 - 7)이 나와야 합니다. 스펙 이탈 값도 섞였으니 `gold.wafer_quality`에서 `passed = false`인 웨이퍼를 찾아보세요.

이상 데이터는 그대로 둬도 다음 장을 진행하는 데 문제가 없습니다. 6장의 "원천까지 거슬러 올라가기" 실습에서 다시 씁니다.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch05
```

채점 테스트는 임시 SQLite 카탈로그, 임시 drop 폴더, `mes_test` DB를 써서 실습 레이크를 건드리지 않습니다. 확인하는 것:

- 2~4장 내용(파서, resource, Bronze 적재)이 그대로 동작한다
- `bronze/mes_*` 다섯 개(`lots`, `recipes`, `spec_limits`, `tools`, `wafers`)가 있고, 모두 **multi_asset 하나**에서 나온다
- Bronze 파일 테이블 2개, Silver 2개, Gold 3개의 `group_name`이 각각 `bronze`, `silver`, `gold`다
- 하루치 데이터로 전체를 materialize하면 `gold.lot_yield`가 3행이고 `yield_pct`가 0~100 사이, `gold.cd_spc`에 `tool`, `recipe`, `cpk` 컬럼이 있고, `gold.wafer_quality`가 15행이며 `defect_density_cm2` 컬럼이 있다
- 이상 데이터를 섞은 하루치로 돌리면 Bronze는 144행(135 + `_rescan` 9행), Silver는 134행(중복 9행과 결측 1행 제거)이고, `in_spec`이 bool이며 스펙 이탈 행이 2개 이상이다

`13 passed`가 나오면 끝입니다.

## 막히면

- **`ins`를 쓴 asset이 "알 수 없는 인자"라는 오류를 냅니다** → `ins` 딕셔너리의 키와 함수 인자 이름이 정확히 같은지 보세요.
- **multi_asset에서 "output이 없다"는 오류가 납니다** → `yield dg.Output(..., output_name=...)`의 이름이 `outs`의 키(`mes_tools` 등)와 같은지 보세요. `return`이 아니라 `yield`입니다.
- **Gold 쓰기가 스키마 오류로 실패합니다** → 결과를 `_typed`로 맞췄는지 보세요. 이미 다른 스키마로 테이블이 만들어졌다면 `docker compose exec dagster python /lab/scripts/reset_lake.py`로 레이크를 비우고 **Materialize all**을 다시 누릅니다.
- **Silver 행 수가 줄지 않습니다** → `drop_duplicates`의 기준에 `source_file`을 넣지 않았는지 보세요. 파일 이름이 다르면 다른 행으로 봅니다.
- **`in_spec`이 모두 `False`입니다** → 스펙 표의 `recipe_id`를 `recipe`로 바꿨는지, JOIN 기준이 `recipe`인지 보세요.
- 정답: [`lab/solutions/ch05/`](../../solutions/ch05/)

## 더 해 보기

- `bronze/mes_lots`를 정제 없이 그대로 옮기는 `silver/lots`를 만들고, `gold/lot_yield`가 그것을 읽게 바꿔 보세요. "Gold는 Silver만 읽는다" 규칙을 지키는 쪽이 나은가요? 팀의 기준을 이야기해 보세요.
- `gold/cd_spc`에서 Cpk가 1.33보다 낮은 장비/레시피 조합을 찾아보세요.
