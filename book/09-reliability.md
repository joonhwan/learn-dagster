# 9장. 믿을 수 있는 파이프라인: asset check, freshness, 테스트, 디버깅

> 8장에서 파이프라인이 저절로 돌게 만들었다. 저절로 돈다는 건 틀린 데이터도 저절로 Gold까지 흘러간다는 뜻이다. 이 장에서는 데이터를 검사해서 문제가 있으면 하류로 넘어가지 못하게 막고, 데이터가 너무 오래되면 알려 주고, 코드는 단위 테스트와 디버거로 확인하는 방법을 다룬다.

## 이 장에서 배우는 것

- asset check로 데이터 품질 규칙을 asset에 붙이는 두 가지 방법(asset 안에서 함께, asset과 따로)
- `blocking=True`로 검사에 실패한 데이터가 Silver로 넘어가지 못하게 막는 방법, 그리고 자동화 경로에서도 막는 방법(`all_deps_blocking_checks_passed`)
- `FreshnessPolicy`로 "이 데이터는 하루에 한 번은 갱신돼야 한다"를 선언하는 방법(Preview 기능)
- asset 함수를 인프라 없이 직접 호출하는 단위 테스트와 mock, 그리고 채점 테스트가 도는 방식
- `context.log`로 로그를 남기고, 컨테이너 안에서 도는 코드에 VS Code 디버거를 붙이는 방법

## 데이터가 틀렸을 때 어디서 멈출 것인가

장비 파일은 생각보다 자주 틀린다. 이 코스의 데이터 생성기는 `--anomalies` 옵션을 주면 날짜마다 현장에서 실제로 흔한 이상 데이터를 네 가지 섞는다(`lab/datagen/datagen/files.py`).

| 이상 데이터 | 파일에서 보이는 모양 |
|---|---|
| CD 결측 | 웨이퍼 하나의 사이트 5번 CD 값이 비어 있다 |
| 스펙 이탈 | 웨이퍼 하나의 사이트 6, 7번 CD가 목표보다 20nm쯤 크다 |
| 늦게 도착한 파일 | 측정 시각은 하루 전인데 오늘 날짜 폴더에 들어 있다 |
| 재측정 중복 | 같은 내용이 `_rescan`이 붙은 다른 이름으로 한 번 더 들어 있다 |

이런 데이터를 어디서 어떻게 다뤄야 할까? [5장](05-medallion.md)에서 레이어별 책임을 정할 때 이미 답을 정해 두었다.

- **Bronze는 원본 그대로** 둔다. 틀린 파일도 일단 적재한다. 그래야 나중에 "장비가 무엇을 보냈는지" 확인할 수 있다.
- **Silver부터는 믿을 수 있어야** 한다. 결측이 있는 파일로 Silver를 만들면, 그 위의 Gold 수율과 SPC가 모두 틀어진다.

그래서 이 장의 목표는 "Bronze에는 들어가되, 검사에 실패하면 Silver로는 넘어가지 못하게" 만드는 것이다. 이 일을 asset check가 담당한다.

## asset check: 데이터에 붙이는 검사

**asset check**는 asset 하나에 붙는 데이터 품질 검사다. "이 테이블의 `cd_nm` 컬럼에는 빈 값이 없어야 한다" 같은 규칙을 코드로 쓰고, 실행할 때마다 통과·실패 결과를 남긴다. 결과는 UI의 asset 상세 화면에 있는 **Checks** 탭에 쌓인다.

asset check를 만드는 방법은 두 가지다.

| 방법 | 어떻게 | 언제 쓰나 |
|---|---|---|
| asset 안에서 함께 | asset 데코레이터에 `check_specs`를 적고, 함수 안에서 결과를 함께 내보낸다 | 검사에 필요한 값을 asset 함수가 이미 계산하고 있을 때. 데이터를 다시 읽지 않아도 된다 |
| asset과 따로 | `@dg.asset_check` 함수를 따로 만든다 | 남이 만든 asset을 검사할 때, 검사를 asset과 독립적으로 다시 돌리고 싶을 때 |

이 장에서는 둘 다 쓴다. Bronze 측정 테이블과 Gold 수율에는 첫 번째 방법을, MES 스펙 한계와 Silver 스키마에는 두 번째 방법을 쓴다.

## asset 안에서 함께 검사하기: check_specs

Bronze CD 측정 asset(`lab/solutions/ch09/src/fablab/defs/bronze/measurements.py`)이 8장과 어떻게 달라졌는지 보자.

```python
@dg.asset(
    key=["bronze", "cd_measurements"],
    deps=[["source", "cdsem_files"]],
    description="CD-SEM 계측 파일을 원본 그대로 적재한 Bronze 테이블",
    pool=lake_pool("bronze", "cd_measurements"),
    check_specs=[dg.AssetCheckSpec("cd_values_present", asset=["bronze", "cd_measurements"], blocking=True,
                                   description="cd_nm 컬럼에 빈 값이 없어야 한다")],
    **BRONZE,
)
def bronze_cd_measurements(context: dg.AssetExecutionContext, drop_zone: DropZone):
    day = context.partition_key
    files = drop_zone.files("cdsem", day)
    df = load_drop_files(files, parse_cd_file, empty_cd_frame, day)
    missing = int(df["cd_nm"].isna().sum())
    context.log.info(f"{day}: 파일 {len(files)}개, {len(df)}행, CD 결측 {missing}행")
    yield dg.Output(df, metadata={**table_metadata(df), "files": len(files)})
    yield dg.AssetCheckResult(check_name="cd_values_present", passed=missing == 0,
                              metadata={"missing_rows": missing})
```

바뀐 곳은 세 군데다.

### 1. check_specs: 어떤 검사가 있는지 미리 선언한다

`check_specs=[dg.AssetCheckSpec(...)]`는 "이 asset에는 `cd_values_present`라는 검사가 붙는다"는 선언이다. 이름, 대상 asset, 설명을 적는다. 이렇게 미리 선언해 두면 Dagster는 실행하기 전부터 이 검사가 있다는 걸 알고, UI에도 검사 목록을 보여 준다. `blocking=True`는 바로 다음 절에서 설명한다.

### 2. return 대신 yield로 두 가지를 내보낸다

8장까지는 DataFrame을 `return`했다. 이제는 asset 함수가 결과를 **두 개** 내보내야 한다. 하나는 데이터(`dg.Output`), 다른 하나는 검사 결과(`dg.AssetCheckResult`)다. 함수 하나가 값을 여러 개 차례로 내보낼 때는 [0장](00-python-101.md)에서 본 `yield`를 쓴다. C#에서 `IEnumerable<T>`를 `yield return`으로 돌려주는 것과 같다.

- `dg.Output(df, metadata=...)`: 데이터 자체다. IO manager가 이 값을 받아 Iceberg에 쓴다. 전에는 `context.add_output_metadata(...)`로 따로 붙이던 메타데이터를 여기에 함께 넣었다.
- `dg.AssetCheckResult(check_name=..., passed=..., metadata=...)`: 검사 결과다. `passed`가 `False`면 실패다. `metadata`에 몇 행이 비어 있었는지 남겨 두면 UI의 Checks 탭에서 바로 보인다.

함수가 제너레이터가 됐으므로 반환 타입 힌트(`-> pd.DataFrame`)는 뺐다.

### 3. 검사에 필요한 값은 이미 손에 있다

`missing = int(df["cd_nm"].isna().sum())`: `isna()`는 값마다 비어 있는지(True/False)를 돌려주고, `sum()`은 True의 개수를 센다. SQL이라면 `COUNT(*) WHERE cd_nm IS NULL`이다. asset 함수가 이미 DataFrame을 손에 쥐고 있으므로, 데이터를 다시 읽지 않고 바로 검사할 수 있다. 이게 "asset 안에서 함께" 검사하는 방법의 장점이다.

결함 asset(`bronze_defects`)도 같은 모양으로 `defect_class_present` 검사를 붙였다. `defect_class` 컬럼에 빈 값이 없어야 한다는 검사다.

## blocking=True: 하류로 넘어가지 못하게 막기

검사가 실패하면 어떻게 될까? 아무 설정이 없으면 실패 기록만 남고 하류는 그대로 실행된다. `blocking=True`를 붙이면 달라진다. **같은 run 안에서** 이 검사가 실패하면, 이 asset에 의존하는 하류 asset은 실행되지 않는다.

```mermaid
flowchart LR
    F["CD 파일 (결측 포함)"] --> B["bronze/cd_measurements"]
    B --> C{"cd_values_present"}
    C -->|"통과"| S["silver/cd_measurements"]
    C -->|"실패: 하류 실행 안 함"| X["Silver, Gold 건너뜀"]
```

중요한 점이 두 가지 있다.

1. **Bronze 데이터는 이미 기록된다.** 검사는 데이터를 내보낸 뒤에 결과를 내므로, 결측이 들어 있는 Bronze 파티션은 Iceberg에 그대로 저장된다. 원본을 보존한다는 Bronze의 원칙과 맞는다.
2. **Silver는 이전 상태 그대로다.** Silver의 그 날짜 파티션은 새로 만들어지지 않는다. 예전에 깨끗한 데이터로 만든 Silver가 있었다면 그대로 남고, 틀린 데이터가 위에 덮어쓰이지 않는다.

채점 테스트(`lab/tests/suites/s09_quality.py`)가 바로 이 동작을 확인한다.

```python
def test_blocking_check_stops_silver(lab_env):
    generate_files(lab_env["drop"], START, days=1, anomalies=True)
    defs = load_defs()
    assert run(defs, mes_keys(defs)).success
    result = run(defs, DAILY_KEYS, "2026-12-01")
    done = materialized(result)
    assert "bronze/cd_measurements" in done
    assert "silver/cd_measurements" not in done
    failed = [e for e in result.get_asset_check_evaluations() if not e.passed]
    assert any(e.check_name == "cd_values_present" for e in failed)
```

이상 데이터를 넣고 하루치 asset을 한 run으로 돌린 뒤, Bronze는 materialize됐고 Silver는 안 됐으며 `cd_values_present`가 실패했는지 본다.

## 자동화 경로에서도 막기: all_deps_blocking_checks_passed

`blocking=True`는 "같은 run 안에서" 하류를 막는다. 그런데 8장에서 Silver와 Gold에 `eager()`를 붙였다. Bronze가 materialize되면 Declarative Automation이 "상류가 갱신됐다"고 보고 Silver를 **별도의 run으로** 실행할 수 있다. 이 경로는 `blocking=True`만으로는 막히지 않는다.

그래서 9장에서는 [8장](08-automation.md)의 자동화 조건을 고친다. 8장의 조건은 이랬다.

<!-- illustrative -->
```python
# 8장
FOLLOW_UPSTREAM = dg.AutomationCondition.eager()
```

9장에서는 조건 하나를 `&`(그리고)로 더 붙인다(`defs/silver.py`).

```python
# 상류가 갱신되면 따라서 갱신하되, 상류의 blocking check가 실패했으면 기다린다.
FOLLOW_UPSTREAM = dg.AutomationCondition.eager() & dg.AutomationCondition.all_deps_blocking_checks_passed()
```

`all_deps_blocking_checks_passed()`는 "상류 asset의 blocking check가 모두 통과했다"는 조건이다. 둘을 `&`로 묶었으므로, 상류가 갱신됐더라도 blocking check가 실패해 있으면 Silver는 자동으로 실행되지 않고 기다린다. 8장에서 조건을 상수 하나로 만들어 두었기 때문에, Silver와 Gold 모두 이 한 줄만 고치면 된다.

| 경로 | 막는 장치 |
|---|---|
| 같은 run 안에서 Bronze → Silver (sensor가 띄운 job, 수동 실행) | `blocking=True` |
| Bronze가 갱신된 뒤 자동화가 띄우는 별도 run | `all_deps_blocking_checks_passed()` |

두 장치는 서로 대신할 수 없다. 둘 다 있어야 어느 경로로 실행되든 틀린 데이터가 Silver로 넘어가지 않는다.

## asset과 따로 정의하는 체크

이번에는 asset 바깥에 따로 정의하는 체크를 보자. `defs/checks.py`는 새로 만든 파일이다.

```python
"""asset과 따로 정의하는 데이터 품질 체크."""
import dagster as dg
import pandas as pd


@dg.asset_check(asset=dg.AssetKey(["bronze", "mes_spec_limits"]),
                description="모든 레시피의 하한(LSL)이 상한(USL)보다 작아야 한다")
def spec_limits_are_ordered(mes_spec_limits: pd.DataFrame) -> dg.AssetCheckResult:
    bad = mes_spec_limits[mes_spec_limits["lsl_nm"] >= mes_spec_limits["usl_nm"]]
    return dg.AssetCheckResult(passed=bad.empty, metadata={"bad_recipes": bad["recipe_id"].tolist()})
```

- `@dg.asset_check(asset=...)`: 어느 asset을 검사하는지 적는다. 함수 인자(`mes_spec_limits`)로 그 asset의 값이 들어온다. asset에서 상류 값을 받을 때처럼 IO manager가 Iceberg 테이블을 읽어서 넣어 준다.
- `mes_spec_limits[조건]`: 조건에 맞는 행만 고르는 pandas 문법이다. SQL의 `WHERE lsl_nm >= usl_nm`이다.
- `passed=bad.empty`: 걸린 행이 없으면 통과다. 걸린 레시피 이름은 메타데이터로 남긴다.

MES의 스펙 한계는 사람이 입력하는 값이라 하한과 상한을 바꿔 넣는 실수가 생길 수 있다. 그런 실수가 있으면 Silver의 `in_spec` 판정이 모두 틀어지므로 미리 검사해 둔다. 이 체크는 `blocking`이 아니어서 실패해도 하류를 막지는 않는다. 대신 Checks 탭에 실패가 기록된다. MES Bronze를 materialize하는 run에 함께 포함되고, UI의 Checks 탭에서 이 체크만 따로 실행할 수도 있다.

### 스키마가 바뀌면 알려 주는 체크

같은 파일의 아래쪽에는 Dagster가 미리 만들어 둔 체크를 쓴다.

```python
# 이전 실행과 비교해 컬럼이 사라지거나 타입이 바뀌면 알려 주는 체크
schema_change_checks = dg.build_column_schema_change_checks(
    assets=[dg.AssetKey(["silver", "cd_measurements"]), dg.AssetKey(["silver", "defects"])]
)
```

`build_column_schema_change_checks`는 asset의 `dagster/column_schema` 메타데이터를 직전 materialize와 비교하는 체크를 만들어 준다. [6장](06-lineage.md)에서 `table_metadata()`로 모든 asset에 컬럼 스키마를 붙여 두었기 때문에 쓸 수 있는 기능이다. 누군가 Silver 코드를 고치다가 컬럼을 빼먹거나 타입을 바꾸면, 하류의 Gold나 BI 대시보드가 깨지기 전에 여기서 먼저 알 수 있다.

장비 소프트웨어가 업데이트되면서 파일 형식이 조용히 바뀌는 일은 현장에서 드물지 않다. 이런 체크는 그런 변화를 가장 먼저 알려 주는 장치가 된다.

## 하류를 막지 않는 체크: 수율 범위

Gold 수율 asset에도 체크를 붙였다(`defs/gold.py`).

```python
@dg.asset(
    key=["gold", "lot_yield"],
    ins={"wafers": dg.AssetIn(key=["gold", "wafer_quality"]), "lots": dg.AssetIn(key=["bronze", "mes_lots"])},
    pool=lake_pool("gold", "lot_yield"),
    description="로트별 측정 웨이퍼 수, 합격 웨이퍼 수, 인라인 수율(%)",
    check_specs=[dg.AssetCheckSpec("yield_in_range", asset=["gold", "lot_yield"],
                                   description="수율은 0~100% 사이여야 한다")],
    **GOLD,
)
def gold_lot_yield(context: dg.AssetExecutionContext, wafers: pd.DataFrame, lots: pd.DataFrame):
    df = wafers.groupby(["drop_date", "lot_id"], as_index=False).agg(
        wafers_measured=("wafer_id", "count"),
        wafers_passed=("passed", "sum"),
    )
    df["yield_pct"] = 100.0 * df["wafers_passed"] / df["wafers_measured"]
    df = df.merge(lots[["lot_id", "product"]], on="lot_id", how="left")
    out = _typed(df, LOT_YIELD_TYPES)
    yield dg.Output(out, metadata={
        **table_metadata(out),
        **column_lineage({"yield_pct": [("gold/wafer_quality", "passed")],
                          "product": [("bronze/mes_lots", "product")]}),
    })
    yield dg.AssetCheckResult(check_name="yield_in_range", passed=bool(out["yield_pct"].between(0, 100).all()))
```

`yield_in_range`에는 `blocking=True`가 없다. Gold는 마지막 레이어라서 막을 하류가 없기 때문이다. 이 체크는 "계산 로직에 버그가 생겨 수율이 120%가 나오는" 상황을 잡기 위한 것이다. `between(0, 100).all()`은 모든 값이 0 이상 100 이하인지 확인한다.

`bool(...)`로 한 번 감싼 이유도 짚고 넘어가자. pandas의 `.all()`은 Python의 `bool`이 아니라 numpy의 불리언 타입(`numpy.bool_`)을 돌려준다. `passed`는 `bool` 타입으로 선언된 인자라서, Python의 `bool`로 바꿔 넘기는 편이 안전하다. C#에서 `SqlBoolean`을 `bool`로 바꿔 넘기는 것과 비슷한 일이다.

## 이상 데이터는 각각 어디서 잡히나

네 가지 이상 데이터가 이 파이프라인에서 실제로 어떻게 처리되는지 코드를 따라가 보면 다음과 같다.

| 이상 데이터 | 처리되는 곳 | 결과 |
|---|---|---|
| CD 결측 | Bronze의 `cd_values_present` (blocking) | 그 날짜의 Silver와 Gold가 만들어지지 않는다 |
| 스펙 이탈 | Silver에서 `in_spec=False`로 표시 | 검사 실패가 아니다. Gold에서 그 웨이퍼가 불합격으로 잡혀 수율이 내려간다 |
| 재측정 중복(`_rescan`) | Silver의 `drop_duplicates` | 중복 행이 빠진다. Silver 메타데이터 `dropped_duplicates`에 개수가 남는다 |
| 늦게 도착한 파일 | 아무 데서도 안 잡힌다 | 측정 시각이 하루 전인 행이 오늘 파티션에 들어간다 |

스펙 이탈을 체크로 막지 않은 건 의도한 설계다. 스펙을 벗어난 측정값은 "데이터가 틀린" 게 아니라 "공정이 틀린" 것이다. 그런 값을 막아 버리면 수율 지표에서 불량이 사라지는 더 나쁜 일이 생긴다.

늦게 도착한 파일은 지금 아무도 잡지 않는다. 이걸 어떻게 다룰지는 Lab의 "더 해 보기"와 모임 토론 거리로 남겨 둔다. 측정 시각과 drop 날짜의 차이를 검사하는 체크를 만들 수도 있고, 파티션 기준을 측정 시각으로 바꾸는 방법도 있다. 각각 무엇을 얻고 무엇을 잃는지 이야기해 보자.

## Freshness policy: 데이터가 너무 오래되면 알려 준다 (Preview)

asset check는 "데이터의 내용"을 검사한다. 그런데 내용은 멀쩡해도 **데이터가 오래된** 문제가 있다. sensor가 꺼져 있었거나, 장비 파일 서버가 멈춰서 새 파일이 안 들어왔다면, Gold 테이블은 틀린 데 없이 어제 상태로 멈춰 있다. 대시보드를 보는 사람은 그게 오늘 데이터인 줄 안다.

**Freshness policy**는 "이 asset은 이 시간 안에 갱신돼야 한다"를 선언한다. Gold 설정 묶음(`defs/gold.py`)에 추가했다.

```python
GOLD = dict(
    group_name="gold",
    partitions_def=daily_partitions,
    metadata={"partition_expr": "drop_date"},
    kinds={"iceberg", "pandas"},
    owners=["team:fab-data"],
    tags={"layer": "gold"},
    automation_condition=FOLLOW_UPSTREAM,
    # 하루에 한 번은 갱신돼야 한다. 24시간이 지나면 경고, 26시간이 지나면 실패로 본다.
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(hours=26),
                                                    warn_window=timedelta(hours=24)),
)
```

- `FreshnessPolicy.time_window(...)`: 마지막으로 갱신된 뒤 시간이 얼마나 지났는지로 판단한다.
- `warn_window=timedelta(hours=24)`: 24시간이 지나면 경고(warn) 상태가 된다. `timedelta`는 C#의 `TimeSpan`이다.
- `fail_window=timedelta(hours=26)`: 26시간이 지나면 실패(fail) 상태가 된다. 하루 주기에 두 시간 여유를 준 것이다.

freshness 상태는 UI의 asset 목록과 상세 화면에 표시된다. 실습 환경에서 sensor를 꺼 두고 하루가 지나면 Gold asset이 경고, 실패 상태로 바뀌는 것을 볼 수 있다.

**주의: 이 API는 Preview 단계다.** Preview는 정식 기능이 되기 전이라 이름이나 동작이 바뀔 수 있다는 뜻이다. 예전 버전에서는 `dagster.yaml`에서 따로 켜야 했지만, 이 코스가 쓰는 Dagster 1.13.33에서는 기본으로 켜져 있어서 설정 없이 동작한다. 버전을 올릴 때는 릴리스 노트에서 이 API가 바뀌지 않았는지 꼭 확인하자.

## context.log: run 로그 남기기

Bronze asset의 이 줄을 다시 보자.

<!-- illustrative -->
```python
context.log.info(f"{day}: 파일 {len(files)}개, {len(df)}행, CD 결측 {missing}행")
```

`context.log`는 Dagster의 구조화된 로거다. 여기로 남긴 로그는 run 화면의 이벤트 로그에 단계(step) 이름, 시각과 함께 남고, 레벨로 걸러 볼 수 있다. .NET의 `ILogger<T>`와 쓰는 법이 거의 같다.

| 메서드 | 쓰는 때 |
|---|---|
| `context.log.debug(...)` | 개발 중에만 보고 싶은 자세한 값 |
| `context.log.info(...)` | 처리한 파일 수, 행 수 같은 진행 상황 |
| `context.log.warning(...)` | 처리는 계속하지만 사람이 알아야 할 일 (8장 sensor의 "파티션 범위 밖 날짜") |
| `context.log.error(...)` | 실패 원인 |

`print()`를 써도 사라지지는 않는다. 표준 출력은 run 화면의 compute log(stdout) 탭에 따로 모인다. 하지만 레벨도 없고 이벤트 로그에 섞이지 않아서 나중에 찾기 어렵다. 운영할 코드에는 `context.log`를 쓰자.

## 단위 테스트: asset은 결국 함수다

asset check는 **데이터**를 검사한다. 이제 **코드**를 검사할 차례다. Silver의 중복 제거 로직을 고쳤을 때, 매번 컨테이너에서 전체 파이프라인을 돌려 확인하면 느리고 번거롭다.

다행히 Dagster asset은 결국 Python 함수다. `@dg.asset`이 붙은 함수도 그냥 호출할 수 있다. 입력 DataFrame을 직접 만들어 넣고 결과를 확인하면, Postgres도 Iceberg도 없이 로직만 검사할 수 있다. 9장에서 직접 쓰는 테스트는 `tests/test_units.py`에 있다(`lab/solutions/ch09/tests/test_units.py`).

### 1. 입력을 직접 넘기기

```python
def cd_row(site: int, cd: float | None, measured_at: str = "2026-12-01 08:00:00") -> dict:
    return {
        "drop_date": pd.Timestamp("2026-12-01"), "tool": "CDSEM-01", "recipe": "CD_M1_45NM",
        "lot_id": "L1", "wafer_id": "L1-W01", "measured_at": pd.Timestamp(measured_at), "site": site,
        "x_mm": 0.0, "y_mm": 0.0, "cd_nm": cd, "source_file": "a.csv",
    }


def test_silver_drops_missing_and_duplicates_and_flags_spec():
    bronze = pd.DataFrame([
        cd_row(1, 45.0),
        cd_row(1, 45.0),          # 재측정 파일에서 온 중복
        cd_row(2, None),          # 결측
        cd_row(3, 49.5),          # 스펙(42~48) 이탈
    ])
    limits = pd.DataFrame([{"recipe_id": "CD_M1_45NM", "lsl_nm": 42.0, "usl_nm": 48.0}])

    out = silver_cd_measurements(dg.build_asset_context(partition_key="2026-12-01"), bronze, limits)

    assert out["site"].tolist() == [1, 3]
    assert out["in_spec"].tolist() == [True, False]
```

- `cd_row(...)`: 테스트 입력으로 넣을 행 하나를 만드는 도우미 함수다. 테스트마다 컬럼 열한 개를 다 쓰지 않으려고 만들었다. `float | None`은 TS의 `number | null`과 같은 타입 힌트다.
- 입력에 중복, 결측, 스펙 이탈을 한 줄씩 일부러 넣었다. 테스트 하나로 Silver의 세 가지 책임을 모두 확인한다.
- `dg.build_asset_context(partition_key="2026-12-01")`: 실행 중에 Dagster가 넣어 주는 `context`를 테스트에서 직접 만든다. 파티션 asset이라 파티션 키를 줬다.
- `silver_cd_measurements(context, bronze, limits)`: asset 함수를 그냥 호출한다. 상류 값(`bronze_cd`, `spec_limits`)은 IO manager 대신 우리가 넣는다.
- 결과: 중복과 결측이 빠져 사이트 1, 3만 남고, 3번은 스펙 이탈(`False`)로 표시돼야 한다.

### 2. resource를 가짜로 바꾸기(mock)

MES Bronze asset은 Postgres에 쿼리를 보낸다. 테스트에서 진짜 DB에 붙으면 느리고, DB가 없으면 테스트가 깨진다. 그래서 `MesDatabase.query()`만 가짜로 바꾼다.

```python
def test_bronze_mes_reads_every_table_with_fake_db():
    # 진짜 DB에 붙지 않도록 MesDatabase.query()만 가짜로 바꾼다(patch).
    # with 블록 안에서는 어떤 SQL이 와도 한 줄짜리 표를 돌려준다.
    mes = MesDatabase(host="unused", port=5432, dbname="unused", user="unused", password="unused")
    with patch.object(MesDatabase, "query", return_value=pd.DataFrame({"id": [1]})) as fake_query:
        outputs = list(bronze_mes_tables(context=dg.build_asset_context(), mes=mes))

    assert {o.output_name for o in outputs} == {"mes_tools", "mes_recipes", "mes_spec_limits", "mes_lots", "mes_wafers"}
    assert fake_query.call_count == 5
```

- `patch.object(MesDatabase, "query", return_value=...)`: Python 표준 라이브러리 `unittest.mock`의 기능이다. `with` 블록 안에서만 `MesDatabase` 클래스의 `query` 메서드를 가짜로 바꾸고, 블록을 나가면 원래대로 돌려놓는다. C#의 Moq로 치면 `mock.Setup(m => m.Query(It.IsAny<string>())).Returns(...)`, TS의 Jest로 치면 `jest.spyOn(MesDatabase.prototype, "query").mockReturnValue(...)`에 해당한다. `with`는 0장에서 본 C#의 `using`과 같은 구조다.
- `MesDatabase(host="unused", ...)`: resource 객체는 진짜로 만든다. 접속 정보는 아무 값이나 넣는다. `query()`가 가짜로 바뀌어 있으므로 실제로 접속하지 않는다.
- `list(bronze_mes_tables(...))`: multi_asset은 `yield`로 `Output`을 다섯 번 내보내는 제너레이터다. `list(...)`로 모두 꺼낸다. C#에서 `IEnumerable`에 `.ToList()`를 부르는 것과 같다.
- `fake_query.call_count == 5`: 가짜 메서드가 다섯 번(테이블 수만큼) 불렸는지 확인한다.

**왜 `MagicMock()`을 그냥 넘기지 않을까?** mock 라이브러리에는 무엇이든 흉내 내는 `MagicMock` 객체가 있다. 처음에는 `mes=MagicMock()`처럼 넘기고 싶어진다. 하지만 Dagster는 asset을 직접 호출할 때도 resource 인자가 진짜 resource 객체인지 확인하고, 아무 객체나 넘기면 거부한다. 그래서 resource는 진짜로 만들고, 그 안의 메서드 하나만 바꾸는 방식을 쓴다.

### 3. 임시 폴더로 파일 읽기 검사

```python
def test_bronze_cd_reads_only_its_partition(tmp_path):
    generate_files(tmp_path, start=date(2026, 12, 1), days=2, seed=1)
    drop_zone = DropZone(root=str(tmp_path))

    results = list(bronze_cd_measurements(dg.build_asset_context(partition_key="2026-12-02"), drop_zone))
    output = next(r for r in results if isinstance(r, dg.Output))
    check = next(r for r in results if isinstance(r, dg.AssetCheckResult))

    assert set(output.value["drop_date"].dt.strftime("%Y-%m-%d")) == {"2026-12-02"}
    assert check.passed  # 이상 데이터를 섞지 않았으므로 결측이 없다
```

- `tmp_path`: pytest가 테스트마다 만들어 주는 임시 폴더다. 인자 이름만 적으면 pytest가 넣어 준다. 이것도 이름으로 주입하는 방식이라 Dagster와 닮았다.
- `generate_files(...)`: 데이터 생성기를 라이브러리로 불러 이틀치 파일을 임시 폴더에 만든다.
- `DropZone(root=str(tmp_path))`: 이번에는 resource를 가짜로 바꿀 필요가 없다. 진짜 `DropZone`이 임시 폴더를 가리키게 하면 된다. resource를 설정값으로 바꿀 수 있게 만들어 둔 3장의 설계가 여기서 쓸모를 보인다.
- `next(r for r in results if isinstance(r, dg.Output))`: 결과 목록에서 `Output`인 것 하나를 꺼낸다. C#의 `results.OfType<Output>().First()`다.
- 확인하는 것: 12-02 파티션으로 실행했으면 12-02 파일만 읽어야 하고, 깨끗한 데이터이니 체크는 통과해야 한다.

(이 테스트는 9장 상태에서만 동작한다. 10장에서 Bronze 측정 asset을 Component로 바꾸면 `bronze_cd_measurements` 함수가 없어지므로 이 테스트도 빠진다.)

테스트는 컨테이너의 `/lab/workspace`에서 실행한다.

<!-- illustrative -->
```bash
pytest tests -q
```

### 채점 테스트는 어떻게 다른가

`test.sh`로 돌리는 채점 테스트(`lab/tests/`)는 단위 테스트보다 한 단계 크다. asset 하나를 직접 호출하는 대신, 진짜 Definitions를 불러서 여러 asset을 run 하나로 실행한다. 대신 학생이 실습 중인 레이크하우스를 건드리지 않도록 저장소를 모두 임시로 바꾼다(`lab/tests/conftest.py`).

```python
@pytest.fixture
def lab_env(tmp_path, monkeypatch, mes_test_db):
    """테스트용 환경 변수: 임시 drop 폴더, 임시 Iceberg 카탈로그, mes_test DB."""
    from pyiceberg.catalog import load_catalog

    drop = tmp_path / "drop"
    drop.mkdir()
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    monkeypatch.setenv("FABLAB_DROP_DIR", str(drop))
    monkeypatch.setenv("FABLAB_CATALOG_URI", f"sqlite:///{tmp_path}/catalog.db")
    monkeypatch.setenv("FABLAB_WAREHOUSE", f"file://{warehouse}")
    monkeypatch.setenv("MES_DB", mes_test_db)
```

- `monkeypatch.setenv(...)`: 테스트 동안만 환경 변수를 바꾼다. resource와 IO manager가 환경 변수에서 설정을 읽도록 3, 4장에서 만들어 두었으므로, 환경 변수만 바꾸면 코드 수정 없이 저장소가 바뀐다.
- Iceberg 카탈로그는 Lakekeeper 대신 임시 SQLite 파일을, 데이터 파일은 RustFS 대신 임시 폴더를 쓴다. `lib/lake.py`의 `catalog_properties_from_env()`가 URI가 `http`로 시작하지 않으면 SQL 카탈로그를 쓰도록 만들어 둔 이유가 이것이다.
- MES는 같은 Postgres 서버의 별도 DB(`mes_test`)를 쓴다.

실행은 `lab/tests/helpers.py`의 `run()`이 한다.

```python
def run(defs: dg.Definitions, selection: list[str], partition: str | None = None,
        run_config: dict | None = None) -> dg.ExecuteInProcessResult:
    job = defs.resolve_implicit_global_asset_job_def()
    return job.execute_in_process(
        asset_selection=[key(s) for s in selection],
        partition_key=partition,
        run_config=run_config,
        instance=dg.DagsterInstance.ephemeral(),
        raise_on_error=False,
    )
```

- `execute_in_process(...)`: 프로세스 하나 안에서 run을 끝까지 실행하고 결과 객체를 돌려준다. daemon이나 webserver가 필요 없다.
- `instance=dg.DagsterInstance.ephemeral()`: 실행 기록을 Postgres가 아니라 메모리에만 남기는 임시 인스턴스다. 테스트가 끝나면 사라진다.
- `raise_on_error=False`: 단계가 실패해도 예외를 던지지 않고 결과 객체로 돌려준다. 그래서 위의 blocking 테스트처럼 "실패했는지"를 검사할 수 있다.

정리하면, 단위 테스트는 "함수 하나의 로직"을, 채점 테스트는 "실제 정의가 함께 맞물려 도는지"를 확인한다. 두 층을 함께 두면 빠른 피드백과 통합 확인을 모두 얻는다.

## 컨테이너 안의 코드를 VS Code로 디버깅하기

테스트로도 원인을 못 찾을 때는 중단점을 걸고 한 줄씩 따라가야 한다. 문제는 코드가 Windows가 아니라 **컨테이너 안의 Python**에서 돈다는 점이다. 이럴 때는 원격 디버깅을 쓴다. 컨테이너 안에서 디버그 서버(debugpy)를 띄우고, Windows의 VS Code가 그 서버에 붙는다. Visual Studio에서 원격 프로세스에 "Attach to Process" 하는 것과 같은 방식이다.

```mermaid
flowchart LR
    V["VS Code (Windows)"] -->|"localhost:5678 attach"| P["debugpy (컨테이너)"]
    P --> D["dagster asset materialize"]
    D --> A["silver/cd_measurements 함수"]
```

### 1. 컨테이너에서 디버그 대기 상태로 실행하기

`lab` 폴더의 PowerShell에서 실행한다.

```powershell
docker compose exec dagster bash /lab/scripts/debug_asset.sh silver/cd_measurements 2026-12-01
```

`debug_asset.sh`는 긴 명령 하나를 감싼 스크립트다. 이 명령을 PowerShell에서 직접 치면 JSON 안의 큰따옴표가 PowerShell의 따옴표와 겹쳐서 깨진다(PowerShell은 `\"`를 이스케이프로 보지 않는다). 그래서 스크립트로 묶었다. 스크립트가 실제로 실행하는 명령은 이렇다.

```bash
python -m debugpy --listen 0.0.0.0:5678 --wait-for-client \
  -m dagster asset materialize -m fablab.definitions -a defs \
  --select silver/cd_measurements --partition 2026-12-01 \
  --config-json '{"execution": {"config": {"in_process": {}}}}'
```

길지만 나눠 보면 단순하다.

- `python -m debugpy --listen 0.0.0.0:5678 --wait-for-client`: 5678 포트에서 디버거 연결을 기다린다. `--wait-for-client` 때문에 VS Code가 붙을 때까지 실행을 시작하지 않는다. compose 파일에서 `dagster` 서비스의 5678 포트를 호스트(127.0.0.1)로만 열어 두었다. 디버거가 붙으면 아무 코드나 실행할 수 있으므로, 같은 네트워크의 다른 PC에는 열지 않는다.
- `-m dagster asset materialize -m fablab.definitions -a defs`: debugpy가 이어서 실행할 프로그램이다. `dagster` CLI를 Python 모듈(`-m dagster`)로 실행해서, debugpy가 띄운 프로세스 안에서 바로 돌게 한다.
- `--select silver/cd_measurements --partition 2026-12-01`: Silver CD asset 하나, 12-01 파티션만 실행한다. 상류(Bronze)는 이미 레이크하우스에 있는 값을 읽는다.
- `--config-json '{"execution": {"config": {"in_process": {}}}}'`: 실행기(executor)를 `in_process`로 바꾼다.

마지막 옵션이 중요하다. Dagster의 기본 실행기는 단계(step)마다 **하위 프로세스**를 새로 띄운다. debugpy는 처음 띄운 프로세스에 붙어 있으므로, 하위 프로세스에서 도는 asset 함수의 중단점은 걸리지 않을 수 있다. `in_process` 실행기는 모든 단계를 한 프로세스 안에서 차례로 실행하므로 중단점이 확실히 걸린다. 실행기는 11장에서 다시 다룬다.

### 2. VS Code에서 붙기

저장소에는 붙기 설정이 미리 들어 있다(`.vscode/launch.json`).

```json
{
  "name": "Dagster 컨테이너에 붙기 (debugpy)",
  "type": "debugpy",
  "request": "attach",
  "connect": { "host": "localhost", "port": 5678 },
  "pathMappings": [
    { "localRoot": "${workspaceFolder}/lab/workspace", "remoteRoot": "/lab/workspace" }
  ],
  "justMyCode": true
}
```

- `connect`: 호스트의 5678 포트로 붙는다.
- `pathMappings`: Windows의 `lab/workspace`와 컨테이너의 `/lab/workspace`가 같은 폴더라고 알려 준다. 이게 없으면 VS Code에서 건 중단점이 컨테이너의 어느 파일인지 몰라서 걸리지 않는다.
- `justMyCode: true`: 우리 코드에서만 멈춘다. Dagster나 pandas 내부로 따라 들어가지 않는다.

순서는 다음과 같다.

1. VS Code에서 저장소 루트 폴더를 연다(`launch.json`의 `${workspaceFolder}`가 저장소 루트를 가리켜야 한다).
2. `lab/workspace/src/fablab/defs/silver.py`의 `df = bronze_cd.dropna(subset=["cd_nm"])` 줄에 중단점을 건다.
3. 위의 PowerShell 명령을 실행한다. 터미널이 멈춘 채로 기다린다.
4. VS Code의 **실행 및 디버그**에서 "Dagster 컨테이너에 붙기 (debugpy)"를 고르고 F5를 누른다.
5. 중단점에서 멈추면 변수 창에서 `bronze_cd`의 행 수를 보고, 한 줄씩 넘기면서 `df`가 어떻게 줄어드는지 본다.

이 방식은 실제 레이크하우스에 asset을 materialize한다는 점을 기억하자. 디버깅 중에 코드를 고쳐 틀린 값을 쓰면 그 파티션이 그대로 덮어쓰인다. 다시 실행해서 고치면 되지만, 운영 환경에서는 이렇게 하지 않는다.

## 정리

- Bronze는 원본을 보존하고, Silver부터는 믿을 수 있어야 한다. 이 경계를 asset check가 지킨다.
- asset check는 asset 안에서 함께(`check_specs` + `yield AssetCheckResult`) 또는 asset과 따로(`@dg.asset_check`) 만든다. `build_column_schema_change_checks`처럼 미리 만들어진 체크도 있다.
- `blocking=True`는 같은 run 안에서 하류를 막고, `all_deps_blocking_checks_passed()`는 자동화가 띄우는 별도 run을 막는다. 둘 다 있어야 한다.
- 모든 이상 데이터를 막는 게 답은 아니다. 스펙 이탈은 공정의 신호라서 통과시키고 Gold에 반영한다.
- `FreshnessPolicy.time_window`로 "하루에 한 번은 갱신"을 선언한다. Preview 기능이고, 1.13.33에서는 설정 없이 켜져 있다.
- asset은 함수다. `build_asset_context`로 context를 만들고, 입력을 직접 넘기고, resource 메서드는 `patch.object`로 바꿔 단위 테스트한다.
- 로그는 `context.log`로 남기고, 컨테이너 안의 코드는 debugpy + `in_process` 실행기 + VS Code attach로 디버깅한다.

## 더 읽을거리

- Dagster 문서: [Asset checks](https://dagster.io/docs/guides/test/asset-checks)
- Dagster 문서: [Unit testing assets and ops](https://dagster.io/docs/guides/test/unit-testing-assets-and-ops)
- Dagster 문서: [Freshness policies](https://dagster.io/docs/guides/observe/asset-freshness-policies)
- Dagster 문서: [Logging](https://dagster.io/docs/guides/log-debug/logging)
- Dagster 문서: [Declarative Automation](https://dagster.io/docs/guides/automate/declarative-automation)
- Dagster University: [Testing with Dagster](https://github.com/dagster-io/project-dagster-university) — 저장소의 testing 과정, Lesson 3~6(단위 테스트, mock, 통합 테스트)

## Lab

[9장 Lab: 틀린 데이터가 Silver로 넘어가지 못하게 막기](../lab/exercises/ch09/README.md)
