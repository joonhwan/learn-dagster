# 5장. 메달리온 파이프라인

> Bronze 위에 Silver와 Gold를 쌓는다. 레이어마다 맡는 일을 정하고, Dagster의 key prefix와 group, Iceberg의 namespace를 같은 이름으로 맞춘다. MES 테이블 다섯 개는 `multi_asset` 하나로 가져오고, Gold에서는 웨이퍼 품질, 로트 수율, CD 공정 능력(Cpk)을 계산한다.

## 이 장에서 배우는 것

- Bronze, Silver, Gold 레이어가 각각 맡는 일과 그 경계를 정하는 기준
- key prefix, `group_name`, `kinds`로 레이어를 Dagster 안에서 드러내는 방법
- `dg.multi_asset`과 `outs`로 함수 하나에서 asset 여러 개를 만드는 방법
- `ins=`와 `dg.AssetIn`으로 prefix가 붙은 asset에 의존하는 방법
- Gold 테이블의 스키마를 고정하는 이유(`_typed`)와 write mode(overwrite, append, upsert)의 개념

## 레이어를 나누는 이유

4장에서 Bronze를 만들었다. 이제 이 원본으로 현장에서 볼 지표를 만들어야 한다. 함수 하나에서 파일을 읽고, 정제하고, 집계까지 한 번에 할 수도 있다. 하지만 그렇게 만들면 다음 질문에 답하기 어렵다.

- 수율 숫자가 이상할 때, 원본이 이상한 건가 정제 규칙이 이상한 건가?
- 정제 규칙 하나를 고쳤을 때, 처음부터 장비 파일을 다시 읽어야 하나?
- 다른 팀이 "정제된 CD 측정값"만 가져다 쓰고 싶으면 어디를 보면 되나?

**메달리온 아키텍처**는 데이터를 세 단계로 나눠 쌓아서 이 질문들에 답한다. 각 단계는 앞 단계만 읽고, 맡은 일만 한다.

| 레이어 | Iceberg namespace / Dagster key prefix | 하는 일 | 우리 테이블 |
|---|---|---|---|
| Bronze | `bronze` | 측정 파일과 MES 테이블을 원본 그대로 적재. 원본 파일 경로와 적재 시각 컬럼을 덧붙임 | `cd_measurements`, `defects`, `mes_*` 5개 |
| Silver | `silver` | 스키마 정리, 타입 변환, 중복 제거, 단위 통일, 웨이퍼/로트/레시피 컨텍스트와 조인 | `cd_measurements`, `defects` |
| Gold | `gold` | 로트별 수율, 웨이퍼별 결함 밀도, 장비/레시피별 SPC 통계 | `wafer_quality`, `lot_yield`, `cd_spc` |

경계를 정하는 기준을 한 줄씩 적으면 이렇다.

- **Bronze**: "장비가 보낸 그대로인가?" 값을 하나라도 바꾸면 Bronze가 아니다.
- **Silver**: "믿고 써도 되는 행 단위 데이터인가?" 행의 의미는 Bronze와 같지만(측정 하나 = 행 하나), 결측과 중복이 정리되고 판정에 필요한 기준 정보가 붙어 있다.
- **Gold**: "질문 하나에 바로 답하는 표인가?" 웨이퍼별, 로트별, 장비별처럼 질문에 맞게 집계한다. 행 하나가 측정 하나가 아니다.

```mermaid
flowchart LR
    subgraph B["bronze"]
        B1["cd_measurements"]
        B2["defects"]
        B3["mes_spec_limits"]
        B4["mes_lots"]
        B5["mes_tools, mes_recipes, mes_wafers"]
    end
    subgraph S["silver"]
        S1["cd_measurements"]
        S2["defects"]
    end
    subgraph G["gold"]
        G1["wafer_quality"]
        G2["lot_yield"]
        G3["cd_spc"]
    end
    B1 --> S1
    B3 --> S1
    B2 --> S2
    S1 --> G1
    S2 --> G1
    G1 --> G2
    B4 --> G2
    S1 --> G3
```

`bronze`와 `silver`에 같은 이름의 테이블(`cd_measurements`)이 있다는 점을 눈여겨보자. namespace가 다르니 서로 다른 테이블이고, Dagster에서도 key가 `bronze/cd_measurements`와 `silver/cd_measurements`로 다르다. 이름을 레이어마다 새로 짓지 않아도 되는 것이 key prefix의 장점이다.

## Dagster에서 레이어 드러내기

레이어를 나누는 장치는 세 가지다. 셋 다 이 장에서 쓴다.

| 장치 | 예 | 하는 일 |
|---|---|---|
| key prefix | `key=["silver", "cd_measurements"]` | asset을 구별하는 이름. IO manager가 이걸 Iceberg namespace로 쓴다(4장) |
| `group_name` | `group_name="silver"` | UI에서 asset을 묶어 보여 주는 단위. 그래프에서 상자로 묶이고, 왼쪽 목록에서 그룹별로 볼 수 있다 |
| `kinds` | `kinds={"iceberg", "pandas"}` | asset이 무엇으로 만들어지고 어디에 저장되는지 아이콘으로 보여 준다 |

key prefix와 group을 같은 이름으로 맞추는 것이 이 코스의 규칙이다. 그러면 UI에서 본 그룹 이름, asset key, SQL의 namespace가 모두 같아진다.

레이어마다 공통 설정은 딕셔너리 하나에 모아 둔다. 4장의 `BRONZE`에 `group_name`이 추가됐다.

```python
BRONZE = dict(
    group_name="bronze",
    kinds={"iceberg", "pandas"},
)
```

Silver와 Gold도 같은 모양의 `SILVER`, `GOLD`를 둔다. 6장과 7장에서 owner, tag, 파티션 같은 설정이 늘어나도 이 딕셔너리 한 곳만 고치면 된다.

## MES 테이블 다섯 개: multi_asset

4장에서는 MES의 `lots` 테이블 하나만 가져왔다. Silver에는 스펙 한계(`spec_limits`)가 필요하고, 나중을 생각하면 장비, 레시피, 웨이퍼 정보도 Bronze에 있어야 한다. 테이블 다섯 개를 asset 다섯 개로 따로 쓰면 거의 같은 코드가 다섯 번 반복된다.

`dg.multi_asset`을 쓰면 **함수 하나에서 asset 여러 개**를 만들 수 있다. `defs/bronze/mes.py`의 정답 코드다.

```python
MES_TABLES = ["tools", "recipes", "spec_limits", "lots", "wafers"]


def _bronze_out(table: str) -> dg.AssetOut:
    return dg.AssetOut(
        key=["bronze", f"mes_{table}"],
        description=f"MES {table} 테이블의 Bronze 사본",
        group_name="bronze",
        kinds={"iceberg", "pandas"},
    )


# outs: 이 함수 하나가 만들어 내는 asset 5개
@dg.multi_asset(outs={f"mes_{t}": _bronze_out(t) for t in MES_TABLES})
def bronze_mes_tables(context: dg.AssetExecutionContext, mes: MesDatabase):
    for table in MES_TABLES:
        df = mes.query(f"SELECT * FROM {table}")
        context.log.info(f"{table}: {len(df)}행")
        yield dg.Output(df, output_name=f"mes_{table}")
```

천천히 읽어 보자.

- `outs={...}`: 이 함수가 만들어 낼 출력들이다. 딕셔너리의 키(`mes_tools`, `mes_lots` 등)는 **출력 이름**이고, 값(`dg.AssetOut`)에 그 출력이 될 asset의 key, 설명, 그룹을 적는다. `{f"mes_{t}": ... for t in MES_TABLES}`는 [0장](00-python-101.md)의 딕셔너리 컴프리헨션이다. C#이라면 `MES_TABLES.ToDictionary(t => $"mes_{t}", t => BronzeOut(t))`다.
- `_bronze_out(table)`: `AssetOut`을 만드는 도우미 함수다. 이름 앞의 밑줄(`_`)은 "이 모듈 안에서만 쓴다"는 파이썬 관례다. C#의 `private`처럼 막아 주지는 않고, 약속일 뿐이다.
- `yield dg.Output(df, output_name=...)`: `return` 대신 `yield`를 쓴다. 0장에서 본 C#의 `yield return`과 같다. 테이블 하나를 읽을 때마다 결과를 하나씩 내보내고, Dagster는 `output_name`을 보고 어느 asset의 값인지 알아낸다. IO manager는 출력마다 따로 불려서 각각의 Iceberg 테이블에 쓴다.

이렇게 묶으면 MES에 한 번 접속해서 다섯 테이블을 차례로 복사하고, run 하나에 다섯 asset의 materialize가 함께 기록된다. 대신 이 multi_asset은 다섯 테이블을 언제나 함께 만든다. 테이블 하나만 골라 다시 만들고 싶다면 `can_subset=True`를 주고 함수 안에서 선택된 출력만 내보내도록 고쳐야 한다. 공식 문서의 [multi-asset 절](https://dagster.io/docs/guides/build/assets/defining-assets#multi-asset)을 참고한다. MES 테이블은 작아서 우리는 묶음으로 두었다.

UI 그래프에서는 다섯 asset이 따로따로 보인다. 함수가 하나라는 사실은 asset을 클릭했을 때 나오는 정보(같은 op에서 만들어짐)로 알 수 있다.

### `SELECT * FROM {table}`은 안전한가

f-string으로 SQL을 만들면 SQL 인젝션이 걱정될 수 있다. 여기서 `table`은 코드에 적어 둔 `MES_TABLES` 목록에서만 오고 사용자 입력이 섞이지 않으므로 문제가 없다. 사용자가 고른 값으로 SQL을 만들어야 한다면 반드시 파라미터 바인딩을 쓴다.

## Silver: 믿고 쓸 수 있는 행 만들기

### 의존성을 key로 지정하기: `ins`와 `AssetIn`

2장에서는 인자 이름이 곧 상류 asset의 이름이었다. 그런데 이제 상류의 key는 `bronze/cd_measurements`처럼 prefix가 붙어 있다. 파이썬 인자 이름에는 `/`를 쓸 수 없고, `cd_measurements`라는 이름은 Bronze와 Silver 양쪽에 있어서 이름만으로는 어느 쪽인지 정할 수도 없다.

그래서 `ins=`로 "이 인자에는 이 key의 asset을 넣어 달라"고 직접 적는다.

```python
@dg.asset(
    key=["silver", "cd_measurements"],
    ins={
        "bronze_cd": dg.AssetIn(key=["bronze", "cd_measurements"]),
        "spec_limits": dg.AssetIn(key=["bronze", "mes_spec_limits"]),
    },
    description="CD 측정값 정제: 결측 제거, 재측정(_rescan) 중복 제거, 스펙 한계와 합격 여부 추가",
    **SILVER,
)
```

`ins`의 키(`bronze_cd`, `spec_limits`)는 함수의 인자 이름과 같아야 한다. 인자 이름은 자유롭게 짓고, 실제로 연결할 asset은 `AssetIn(key=...)`로 정하는 방식이다. ASP.NET Core에서 같은 인터페이스의 구현이 여럿일 때 이름 있는 등록(keyed service)으로 골라 주입하는 것과 비슷하다.

### 정제 규칙

```python
def silver_cd_measurements(context: dg.AssetExecutionContext, bronze_cd: pd.DataFrame,
                           spec_limits: pd.DataFrame) -> pd.DataFrame:
    df = bronze_cd.dropna(subset=["cd_nm"])
    df = df.drop_duplicates(subset=["lot_id", "wafer_id", "site", "measured_at"])

    limits = spec_limits.rename(columns={"recipe_id": "recipe"})[["recipe", "lsl_nm", "usl_nm"]]
    df = df.merge(limits, on="recipe", how="left")
    df["in_spec"] = df["cd_nm"].between(df["lsl_nm"], df["usl_nm"]).astype(bool)
    out = df[CD_COLUMNS].reset_index(drop=True)
    return out
```

한 줄씩 SQL로 바꿔 읽으면 이렇다.

| pandas | 하는 일 | SQL로 쓰면 |
|---|---|---|
| `dropna(subset=["cd_nm"])` | CD 값이 비어 있는 행을 지운다 | `WHERE cd_nm IS NOT NULL` |
| `drop_duplicates(subset=[...])` | 같은 웨이퍼, 같은 사이트, 같은 측정 시각의 행은 하나만 남긴다 | `ROW_NUMBER() OVER (PARTITION BY ...) = 1` |
| `rename(...)[[...]]` | MES의 `recipe_id`를 측정 데이터의 `recipe`와 이름을 맞추고 필요한 컬럼만 고른다 | `SELECT recipe_id AS recipe, lsl_nm, usl_nm` |
| `merge(..., how="left")` | 레시피별 스펙 하한(LSL), 상한(USL)을 붙인다 | `LEFT JOIN spec_limits USING (recipe)` |
| `between(...)` | 스펙 안이면 `True` | `cd_nm BETWEEN lsl_nm AND usl_nm` |
| `df[CD_COLUMNS]` | 컬럼 순서를 정해 둔 목록대로 고른다 | `SELECT drop_date, tool, ...` |

중복 제거 규칙은 실제 현장 상황에서 나왔다. 장비가 같은 웨이퍼를 다시 측정하거나 파일을 다시 보내면, 같은 내용이 `..._W03_rescan.csv` 같은 다른 이름으로 drop 폴더에 또 들어온다. 파일 이름이 다르니 Bronze에는 두 벌이 그대로 들어간다(원본 그대로가 Bronze의 원칙이다). Silver에서 "같은 웨이퍼, 같은 사이트, 같은 측정 시각이면 같은 측정"이라는 기준으로 하나만 남긴다. 기준 컬럼에 `source_file`을 넣지 않은 것이 핵심이다. 파일 이름이 달라도 같은 측정이면 중복으로 본다.

`drop_duplicates`는 기본으로 처음 나온 행을 남긴다. 두 파일의 측정값은 같으므로 어느 쪽 행이 남든 결과 값은 같다. 다만 `source_file`은 둘 중 하나가 남는데, 원래 파일 쪽이 남는다고 장담하지는 않는다(Iceberg 테이블을 읽어 올 때 행 순서가 보장되지 않기 때문이다). 어느 파일을 남길지 중요하다면 정렬 기준을 직접 정한 뒤 중복을 지운다.

`.astype(bool)`을 굳이 붙인 이유는 비교 결과의 타입을 확실히 하려는 것이다. 스펙을 못 찾은 행처럼 비교할 수 없는 값이 섞여도 컬럼 타입이 흔들리지 않게 한다.

결함 Silver는 더 단순하다.

```python
def silver_defects(context: dg.AssetExecutionContext, bronze_defects: pd.DataFrame) -> pd.DataFrame:
    df = bronze_defects.drop_duplicates(subset=["lot_id", "wafer_id", "defect_id"]).copy()
    df["defect_class"] = df["defect_class"].str.upper().str.strip()
    df["is_killer"] = (df["size_um"] >= KILLER_SIZE_UM).astype(bool)
    out = df[DEFECT_COLUMNS].reset_index(drop=True)
    return out
```

- 결함 분류 이름을 대문자로 바꾸고 앞뒤 공백을 지운다. 장비나 레시피에 따라 `particle`, `PARTICLE ` 처럼 다르게 적혀 오는 경우를 대비한 표준화다.
- 크기가 0.3um 이상인 결함을 치명 결함(killer)으로 표시한다(`KILLER_SIZE_UM = 0.3`).
- `.copy()`는 pandas에서 원본 표의 일부를 고칠 때 나는 경고를 피하려는 관용구다. 걸러 낸 결과를 새 표로 확실히 복사한 뒤 컬럼을 추가한다.

## Gold: 질문에 답하는 표

### 스키마를 고정하는 `_typed`

Gold 코드 맨 위에는 테이블마다 컬럼 이름과 타입을 적은 딕셔너리가 있다.

```python
WAFER_QUALITY_TYPES = {"drop_date": "datetime64[us]", "lot_id": "string", "wafer_id": "string",
                       "recipe": "string", "cd_mean": "float64", "cd_std": "float64",
                       "sites_out_of_spec": "int64", "defect_count": "int64", "killer_defects": "int64",
                       "defect_density_cm2": "float64", "passed": "bool"}
```

그리고 asset이 결과를 돌려주기 직전에 이 타입으로 맞춘다.

```python
def _typed(df: pd.DataFrame, types: dict[str, str]) -> pd.DataFrame:
    """행이 없는 날에도 스키마가 흔들리지 않도록 컬럼 순서와 타입을 고정한다."""
    if df.empty:
        return pd.DataFrame({c: pd.Series(dtype=t) for c, t in types.items()})
    return df[list(types)].astype(types).reset_index(drop=True)
```

왜 이런 수고를 할까? pandas는 계산 과정에 따라 같은 컬럼의 타입을 바꿔 버린다. 2장에서 `defect_count`가 LEFT JOIN 뒤에 `8.0`(실수)이 된 것을 기억할 것이다. 결측이 하나도 없는 날에는 정수, 하나라도 있는 날에는 실수가 되는 식이다. 행이 하나도 없는 날에는 타입이 아예 `object`가 되기도 한다.

pickle 파일이라면 상관없었지만, Iceberg 테이블은 스키마가 정해진 테이블이다. 어제는 `int64`로 만든 컬럼에 오늘 `float64`를 쓰려고 하면 스키마가 바뀐 것으로 보고 쓰기가 실패한다. `dagster-iceberg`는 기본으로 스키마가 바뀌면 오류를 낸다. 스키마 변경을 허용하는 설정도 있지만, 데이터 상황에 따라 스키마가 흔들리는 것은 우리가 원하는 동작이 아니다. 그래서 Gold의 "계약"을 코드에 적어 두고 매번 그 계약대로 맞춘다. TS로 치면 API 응답에 인터페이스를 정해 두는 것과 같다.

Silver의 `df[CD_COLUMNS]`나 Bronze의 `empty_cd_frame()`도 같은 목적이다. 레이어마다 스키마를 지키는 방법이 조금씩 다를 뿐이다.

### wafer_quality: 웨이퍼별 품질

```python
def gold_wafer_quality(context: dg.AssetExecutionContext, cd: pd.DataFrame, defects: pd.DataFrame) -> pd.DataFrame:
    keys = ["drop_date", "lot_id", "wafer_id"]
    cd_stats = cd.groupby(keys + ["recipe"], as_index=False).agg(
        cd_mean=("cd_nm", "mean"),
        cd_std=("cd_nm", "std"),
        sites_out_of_spec=("in_spec", lambda s: int((~s.astype(bool)).sum())),
    )
    defect_stats = defects.groupby(["lot_id", "wafer_id"], as_index=False).agg(
        defect_count=("defect_id", "count"),
        killer_defects=("is_killer", "sum"),
    )
    df = cd_stats.merge(defect_stats, on=["lot_id", "wafer_id"], how="left")
    df[["defect_count", "killer_defects"]] = df[["defect_count", "killer_defects"]].fillna(0)
    df["defect_density_cm2"] = df["defect_count"] / WAFER_AREA_CM2
    df["passed"] = (df["sites_out_of_spec"] == 0) & (df["killer_defects"] <= MAX_KILLER_DEFECTS)
    out = _typed(df, WAFER_QUALITY_TYPES)
    return out
```

- `lambda s: int((~s.astype(bool)).sum())`: 0장의 람다다. `~`는 불리언 반전이므로 "스펙을 벗어난(`in_spec`이 `False`인) 사이트 수"를 센다. C#이라면 `s => s.Count(x => !x)`다.
- `defect_density_cm2`: 결함 수를 300mm 웨이퍼 면적(`WAFER_AREA_CM2 = math.pi * 15.0**2`, 약 707cm²)으로 나눈 결함 밀도다.
- `passed`: 스펙 이탈 사이트가 하나도 없고 치명 결함이 2개 이하(`MAX_KILLER_DEFECTS = 2`)면 합격이다. `&`는 pandas에서 컬럼끼리 AND를 할 때 쓴다(`and`가 아니다).

### lot_yield: 로트 수율

```python
@dg.asset(
    key=["gold", "lot_yield"],
    ins={"wafers": dg.AssetIn(key=["gold", "wafer_quality"]), "lots": dg.AssetIn(key=["bronze", "mes_lots"])},
    description="로트별 측정 웨이퍼 수, 합격 웨이퍼 수, 인라인 수율(%)",
    **GOLD,
)
def gold_lot_yield(context: dg.AssetExecutionContext, wafers: pd.DataFrame, lots: pd.DataFrame) -> pd.DataFrame:
    df = wafers.groupby(["drop_date", "lot_id"], as_index=False).agg(
        wafers_measured=("wafer_id", "count"),
        wafers_passed=("passed", "sum"),
    )
    df["yield_pct"] = 100.0 * df["wafers_passed"] / df["wafers_measured"]
    df = df.merge(lots[["lot_id", "product"]], on="lot_id", how="left")
    out = _typed(df, LOT_YIELD_TYPES)
    return out
```

Gold가 다른 Gold(`wafer_quality`)를 읽는 것도 자연스럽다. 집계를 한 번 더 올리는 것이다. 눈여겨볼 곳은 제품명을 가져오려고 **Bronze의 `mes_lots`를 직접** 읽는다는 점이다. MES 테이블은 이미 깨끗한 기준 정보라서 정제할 것이 없기 때문에, 따로 Silver를 만들지 않았다. 레이어를 건너뛰는 것이 규칙 위반인지는 팀이 정할 문제다. "Gold는 Silver만 읽는다"를 엄격히 지키고 싶다면 `silver/lots`를 하나 만들어 두면 된다.

### cd_spc: 장비·레시피별 공정 능력

```python
def gold_cd_spc(context: dg.AssetExecutionContext, cd: pd.DataFrame) -> pd.DataFrame:
    df = cd.groupby(["drop_date", "tool", "recipe"], as_index=False).agg(
        n=("cd_nm", "count"),
        cd_mean=("cd_nm", "mean"),
        cd_std=("cd_nm", "std"),
        lsl_nm=("lsl_nm", "first"),
        usl_nm=("usl_nm", "first"),
    )
    # Cpk: 평균이 가까운 쪽 스펙 한계까지 표준편차 3개가 몇 번 들어가는지
    df["cpk"] = (pd.concat([df["usl_nm"] - df["cd_mean"], df["cd_mean"] - df["lsl_nm"]], axis=1).min(axis=1)
                 / (3 * df["cd_std"]))
    out = _typed(df, CD_SPC_TYPES)
    return out
```

Cpk는 공정이 스펙 안에서 얼마나 여유 있게 돌고 있는지를 나타내는 지표다.

```
Cpk = min(USL - 평균, 평균 - LSL) / (3 × 표준편차)
```

평균이 스펙 가운데에 있고 산포가 작을수록 커진다. 현장에서는 보통 1.33 이상이면 안정적이라고 본다. 날짜, 장비, 레시피별로 계산하므로 "CDSEM-02가 GATE 레시피에서 요즘 산포가 커졌다" 같은 변화를 볼 수 있다.

## write mode: overwrite, append, upsert

> 이 절은 개념만 다룬다. 실습에서는 다루지 않음. 우리 코드는 모두 기본값인 overwrite를 쓴다.

`dagster-iceberg` IO manager가 테이블에 쓰는 방식은 세 가지다.

| write mode | 동작 | 어울리는 곳 |
|---|---|---|
| `overwrite` (기본) | 테이블 전체를 새 결과로 바꾼다. 파티션된 asset이면 materialize한 파티션만 바꾼다(7장) | 매번 전체를 다시 계산하는 Silver, Gold |
| `append` | 기존 행을 두고 새 행을 덧붙인다 | 이벤트 로그처럼 계속 쌓이기만 하는 데이터 |
| `upsert` | 기준 컬럼(`join_cols`)이 같은 행은 고치고, 없는 행은 넣는다 | MES 기준 정보처럼 일부만 바뀌는 데이터 |

asset의 metadata로 정한다.

<!-- illustrative -->
```python
@dg.asset(
    key=["bronze", "tool_events"],
    metadata={"write_mode": "append"},
)
def bronze_tool_events() -> pd.DataFrame: ...


@dg.asset(
    key=["bronze", "mes_lots"],
    metadata={
        "write_mode": "upsert",
        "upsert_options": {"join_cols": ["lot_id"]},
    },
)
def bronze_mes_lots() -> pd.DataFrame: ...
```

append와 upsert는 편해 보이지만 조심할 점이 있다. append는 같은 run을 두 번 돌리면 행이 두 벌이 된다. 실패한 run을 다시 돌리는 일은 생각보다 자주 일어난다. 그래서 이 코스는 "다시 돌려도 결과가 같은" overwrite를 기본으로 쓰고, 7장에서 파티션 단위 overwrite로 범위를 좁혀서 효율을 챙긴다. 자세한 옵션은 공식 문서의 [Iceberg 사용법](https://dagster.io/docs/integrations/libraries/iceberg/usage)에 있다.

## 완성된 그래프

UI 왼쪽 메뉴의 **Lineage**(Global asset lineage 화면)에서 보면 그룹 세 개(bronze, silver, gold)가 상자로 묶여 보인다. 왼쪽 목록에서 그룹 하나를 골라 그 레이어만 볼 수도 있다.

전체를 materialize하는 순서는 Dagster가 의존성을 보고 정한다. **Materialize all**을 누르면 Bronze, Silver, Gold 순으로 실행된다. 2장에서 말한 "상류가 바뀌면 하류가 오래된 상태"라는 표시도 그대로 동작한다. Bronze만 다시 materialize하면 Silver와 Gold에 상류가 바뀌었다는 표시가 붙는다.

## 정리

- 메달리온은 Bronze(원본 그대로), Silver(믿고 쓸 행), Gold(질문에 답하는 집계)로 나눠 쌓는 방식이다. 각 레이어는 앞 레이어만 읽고 맡은 일만 한다.
- key prefix, `group_name`, Iceberg namespace를 같은 이름으로 맞춘다. 레이어별 공통 설정은 `BRONZE`/`SILVER`/`GOLD` 딕셔너리에 모은다.
- `dg.multi_asset(outs=...)`는 함수 하나에서 asset 여러 개를 만든다. `yield dg.Output(..., output_name=...)`으로 출력을 하나씩 내보낸다.
- prefix가 붙은 상류는 `ins={"인자": dg.AssetIn(key=[...])}`로 연결한다.
- Silver는 결측, `_rescan` 중복을 지우고 스펙 한계와 `in_spec`을 붙인다. Gold는 웨이퍼 품질, 로트 수율, Cpk를 계산한다.
- Iceberg 스키마를 흔들리지 않게 하려고 `_typed`로 컬럼 순서와 타입을 고정한다.
- write mode는 overwrite(기본), append, upsert가 있다. 실습은 overwrite만 쓴다.

## 더 읽을거리

- Dagster 문서: [Defining assets](https://dagster.io/docs/guides/build/assets/defining-assets) (multi-asset 포함)
- Dagster 문서: [Passing data between assets](https://dagster.io/docs/guides/build/assets/passing-data-between-assets)
- Dagster 문서: [Iceberg 사용법](https://dagster.io/docs/integrations/libraries/iceberg/usage) (write mode, 스키마 변경)
- Databricks 용어집: [Medallion architecture](https://www.databricks.com/glossary/medallion-architecture)
- Dagster University: [Dagster & ETL](https://courses.dagster.io/courses/dagster-etl)

## Lab

[5장 Lab: Silver와 Gold 만들기](../lab/exercises/ch05/README.md)
