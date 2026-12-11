# 9장 Lab: 틀린 데이터가 Silver로 넘어가지 못하게 막기

## 목표

- Bronze 측정 asset 두 개에 blocking asset check를 붙여, 결측이 있는 날짜는 Silver와 Gold로 넘어가지 못하게 합니다.
- 자동화 조건에 `all_deps_blocking_checks_passed()`를 더해, 자동화가 띄우는 run도 막습니다.
- 따로 정의하는 체크(`spec_limits_are_ordered`, 스키마 변경 체크), Gold 수율 체크, Gold freshness policy를 붙입니다.
- 이상 데이터를 넣어 실제로 막히는 모습을 보고, 단위 테스트를 직접 쓰고, VS Code 디버거를 컨테이너에 붙여 봅니다.

```
bronze/cd_measurements ──[cd_values_present: blocking]──▶ silver/cd_measurements ──▶ gold/*
bronze/defects ─────────[defect_class_present: blocking]─▶ silver/defects ─────────▶ gold/*
```

## 시작 상태

8장 Lab을 끝낸 상태에서 시작합니다. 8장을 못 끝냈으면 8장 정답으로 맞추세요.

```powershell
cd lab
docker compose exec dagster bash /lab/scripts/catchup.sh ch08
```

> **앞 장을 건너뛰고 왔다면**: `catchup.sh`는 코드만 맞춥니다. 레이크에는 6장까지의 partition 없는 테이블이, drop 폴더에는 5·6장의 이상 데이터가 남아 있을 수 있습니다. 그러면 run이 실패합니다. 아래 명령으로 레이크와 drop 폴더를 깨끗하게 만들고 MES 테이블을 다시 채운 뒤 시작하세요.
>
> ```powershell
> docker compose exec dagster bash /lab/scripts/fresh_lake.sh
> ```

그다음 UI에서 **Reload**를 누릅니다. UI의 **Automation**에서 `measurement_files_sensor`가 **꺼져 있는지** 확인하세요. 켜져 있으면 이 Lab에서 파일을 바꿀 때마다 run이 저절로 떠서 헷갈립니다.

## 단계

### 1. Bronze 측정 asset에 blocking check 붙이기

`lab/workspace/src/fablab/defs/bronze/measurements.py`를 고칩니다.

1. `bronze_cd_measurements`의 `@dg.asset(...)`에 `check_specs`를 추가합니다.
   - 이름 `cd_values_present`, 대상 `["bronze", "cd_measurements"]`, `blocking=True`, 설명은 "cd_nm 컬럼에 빈 값이 없어야 한다"
2. 함수 본문을 `return` 대신 `yield` 두 번으로 바꿉니다.
   - `cd_nm`이 비어 있는 행 수를 셉니다: `int(df["cd_nm"].isna().sum())`
   - `yield dg.Output(df, metadata={...})`: 기존에 `context.add_output_metadata`로 붙이던 메타데이터를 여기로 옮깁니다.
   - `yield dg.AssetCheckResult(check_name="cd_values_present", passed=..., metadata={"missing_rows": ...})`
   - `context.log.info(...)`에 결측 행 수도 함께 남깁니다.
   - 반환 타입 힌트 `-> pd.DataFrame`은 지웁니다(이제 제너레이터입니다).
3. `bronze_defects`도 같은 방식으로 `defect_class_present` 검사(`defect_class` 컬럼의 빈 값)를 붙입니다.

`dg check defs`로 확인합니다.

### 2. 자동화 조건 고치기

`defs/silver.py`의 `FOLLOW_UPSTREAM`에 `& dg.AutomationCondition.all_deps_blocking_checks_passed()`를 더합니다. Gold는 이 상수를 가져다 쓰므로 고칠 필요가 없습니다.

### 3. 따로 정의하는 체크: checks.py

`defs/checks.py`를 새로 만듭니다.

- `@dg.asset_check(asset=dg.AssetKey(["bronze", "mes_spec_limits"]), ...)`로 `spec_limits_are_ordered`를 만듭니다. 인자 `mes_spec_limits: pd.DataFrame`으로 테이블을 받아, `lsl_nm >= usl_nm`인 행이 없으면 통과입니다. 걸린 행의 `recipe_id` 목록을 `metadata={"bad_recipes": [...]}`로 남깁니다.
- `dg.build_column_schema_change_checks(assets=[...])`로 `silver/cd_measurements`, `silver/defects`의 스키마 변경 체크를 만들어 모듈 변수에 담습니다.

### 4. Gold: 수율 체크와 freshness

`defs/gold.py`를 고칩니다.

- `gold_lot_yield`에 `check_specs=[dg.AssetCheckSpec("yield_in_range", asset=["gold", "lot_yield"], ...)]`를 붙이고(blocking 아님), `yield dg.Output(...)` 다음에 `yield dg.AssetCheckResult(check_name="yield_in_range", passed=bool(out["yield_pct"].between(0, 100).all()))`를 내보냅니다.
- `GOLD` 설정 묶음에 `freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(hours=26), warn_window=timedelta(hours=24))`를 추가합니다. `from datetime import timedelta`가 필요합니다.

`dg check defs`가 통과하면 UI를 Reload합니다. `bronze/cd_measurements`를 클릭하고 **Checks** 탭에서 `cd_values_present`가 보이는지 확인합니다.

### 5. 깨끗한 날짜로 체크 통과 보기

UI **Jobs**에서 `daily_measurement_job`을 열고, 파티션 `2026-12-02`로 실행합니다. run이 끝나면:

- `bronze/cd_measurements`의 Checks 탭에서 `cd_values_present`가 통과(Passed)했는지, 메타데이터 `missing_rows`가 0인지 봅니다.
- run 화면의 이벤트 로그에서 `context.log.info`로 남긴 "파일 15개, 135행, CD 결측 0행" 같은 줄을 찾아봅니다.

### 6. 이상 데이터 넣고 막히는 모습 보기

12-01 날짜의 파일을 이상 데이터가 섞인 파일로 바꿉니다.

```powershell
docker compose exec dagster python -m datagen generate --days 1 --anomalies
```

`daily_measurement_job`을 파티션 `2026-12-01`로 실행하고, run 화면에서 확인합니다.

1. `bronze/cd_measurements` 단계는 materialize됐지만 `cd_values_present`가 실패했습니다. 메타데이터 `missing_rows`는 몇인가요?
2. `silver/cd_measurements`와 Gold 세 asset은 실행되지 않았습니다.
3. `bronze/defects`와 `silver/defects`는 정상으로 끝났습니다. (결함 파일에는 이상 데이터가 없습니다.)

Bronze에는 결측이 그대로 들어갔는지 조회해 봅니다. `source_file` 값을 적어 두세요.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT source_file, site, cd_nm FROM lake.bronze.cd_measurements WHERE drop_date = '2026-12-01' AND cd_nm IS NULL"
```

### 7. 결측 파일만 빼고 다시 실행하기

6단계에서 적어 둔 `source_file`은 컨테이너 경로(`/lab/drop/cdsem/...`)입니다. 호스트에서는 `lab/drop/cdsem/...`에 있는 같은 파일입니다. VS Code나 탐색기에서 이 파일 하나만 지우고, 12-01 파티션을 다시 실행합니다.

이번에는 체크가 모두 통과하고 Silver와 Gold까지 만들어집니다. 남은 이상 데이터가 어떻게 처리됐는지 확인합니다.

- `silver/cd_measurements`의 메타데이터 `dropped_duplicates`: `_rescan` 파일에서 온 중복 행 수입니다.
- 스펙 이탈은 막히지 않고 Silver의 `in_spec=False`로 들어갑니다. Gold에서 해당 웨이퍼가 불합격인지 봅니다.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT lot_id, wafer_id, sites_out_of_spec, passed FROM lake.gold.wafer_quality WHERE drop_date = '2026-12-01' ORDER BY sites_out_of_spec DESC LIMIT 5"
```

### 8. 데이터 되돌리기

drop 폴더를 깨끗한 7일치로 되돌리고 12-01 파티션을 한 번 더 실행합니다. (`_rescan` 파일은 `generate`로 덮어써지지 않으므로 먼저 `reset`으로 비웁니다.)

```powershell
docker compose exec dagster python -m datagen reset
docker compose exec dagster python -m datagen generate
```

UI에서 `daily_measurement_job`을 파티션 `2026-12-01`로 다시 실행하고, 모든 체크가 통과하는지 확인합니다.

### 9. 단위 테스트 쓰기

`lab/workspace/tests/test_units.py`를 만들고, 다음 두 테스트를 직접 써 봅니다. 책의 [단위 테스트 절](../../../book/09-reliability.md#단위-테스트-asset은-결국-함수다)을 참고하세요.

1. `silver_cd_measurements`를 직접 호출하는 테스트: 중복 한 줄, 결측 한 줄, 스펙 이탈 한 줄이 섞인 Bronze DataFrame과 스펙 한계 DataFrame을 만들어 넣고, 중복과 결측이 빠졌는지, 스펙 이탈이 `in_spec=False`인지 확인합니다. context는 `dg.build_asset_context(partition_key="2026-12-01")`로 만듭니다.
2. `bronze_mes_tables`를 가짜 DB로 실행하는 테스트: `MesDatabase`는 아무 접속 정보로 진짜 객체를 만들고, `patch.object(MesDatabase, "query", return_value=...)`로 `query`만 바꿉니다. 출력 다섯 개의 이름과 `query` 호출 횟수(5)를 확인합니다.

컨테이너 셸의 `/lab/workspace`에서 실행합니다.

```bash
pytest tests -q
```

테스트가 통과하면, Silver 코드의 `drop_duplicates` 줄을 잠깐 주석 처리하고 다시 돌려 테스트가 실패하는지 봅니다. 확인했으면 원래대로 돌려놓습니다.

### 10. VS Code 디버거 붙이기

1. VS Code에서 **저장소 루트 폴더**를 엽니다.
2. `lab/workspace/src/fablab/defs/silver.py`의 `df = bronze_cd.dropna(subset=["cd_nm"])` 줄에 중단점을 겁니다.
3. `lab` 폴더의 PowerShell에서 디버그 대기 상태로 실행합니다. 터미널이 멈춘 채 기다리면 정상입니다.

```powershell
docker compose exec dagster bash /lab/scripts/debug_asset.sh silver/cd_measurements 2026-12-01
```

4. VS Code의 **실행 및 디버그**에서 "Dagster 컨테이너에 붙기 (debugpy)"를 고르고 F5를 누릅니다.
5. 중단점에서 멈추면 변수 창에서 `bronze_cd`의 행 수를 보고, F10으로 한 줄씩 넘기며 `df`의 행 수가 어떻게 바뀌는지 봅니다. F5로 끝까지 실행하면 터미널에 materialize 결과가 찍힙니다.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch09
```

채점 테스트가 확인하는 것(앞 장의 테스트도 함께 돕니다):

- 이상 데이터가 있는 날짜를 실행하면 `bronze/cd_measurements`는 materialize되고, `silver/cd_measurements`는 materialize되지 않으며, `cd_values_present`가 실패로 기록된다.
- 깨끗한 데이터로 실행하면 run이 성공하고 모든 체크가 통과한다.
- 체크 `bronze/cd_measurements:cd_values_present`, `bronze/mes_spec_limits:spec_limits_are_ordered`, `gold/lot_yield:yield_in_range`가 있고, `cd_values_present`는 blocking이다.
- Gold 세 asset에 freshness policy가 있다.

`28 passed`가 나오면 끝입니다. 9단계에서 쓴 단위 테스트(`pytest tests -q`)는 채점 대상이 아니지만 통과해야 합니다.

## 막히면

- **run에서 체크 이름을 찾을 수 없다는 오류가 납니다** → `AssetCheckResult`의 `check_name`이 `AssetCheckSpec`의 이름과 글자 하나까지 같은지 보세요.
- **run에서 출력(Output)이 없다는 오류가 나거나 체크 결과가 기록되지 않습니다** → `return df`가 남아 있지 않은지, `yield dg.Output(...)`과 `yield dg.AssetCheckResult(...)`를 둘 다 썼는지 보세요. `yield`가 하나라도 있으면 함수 전체가 제너레이터가 되므로 `return`으로 값을 돌려줄 수 없습니다.
- **6단계에서 Silver가 그대로 실행됩니다** → `AssetCheckSpec`에 `blocking=True`가 있는지, UI에서 Reload했는지 확인하세요.
- **단위 테스트에서 resource 관련 오류가 납니다** → `mes=MagicMock()`처럼 가짜 객체를 그대로 넘기면 Dagster가 거부합니다. `MesDatabase(...)` 진짜 객체를 만들고 `patch.object`로 메서드만 바꾸세요.
- **디버거가 붙었는데 중단점이 안 걸립니다** → VS Code에서 저장소 루트를 열었는지(`pathMappings`), 명령에 `in_process` 설정이 들어 있는지 확인하세요. 중단점이 회색 빈 원으로 보이면 경로 연결이 안 된 것입니다.
- 정답: [`lab/solutions/ch09/`](../../solutions/ch09/src/fablab/defs/checks.py) (단위 테스트는 `lab/solutions/ch09/tests/test_units.py`)

## 더 해 보기

- 늦게 도착한 파일(측정 시각이 drop 날짜보다 하루 이상 이른 행)을 잡는 체크를 `bronze/cd_measurements`에 하나 더 붙여 보세요. blocking으로 할지 말지, 모임에서 근거를 들어 이야기해 봅시다. (채점 테스트는 그대로 통과해야 합니다. 깨끗한 데이터에서는 새 체크도 통과해야 한다는 뜻입니다.)
- 책의 세 번째 단위 테스트(임시 폴더에 `generate_files`로 파일을 만들고 `DropZone`이 그 폴더를 가리키게 하는 테스트)도 써 보세요.
- 디버거 명령의 파티션을 `2026-12-01`로 둔 채, 6단계처럼 이상 데이터를 넣은 상태에서 디버깅해 보세요. `dropna` 줄을 지날 때 행이 몇 개 빠지나요? 끝나면 8단계로 데이터를 되돌립니다.
