# 6장. 데이터 계보

> 지금 그래프는 Bronze에서 시작한다. 그 앞의 장비 파일과 MES 테이블을 external asset으로 그래프에 올리고, 테이블마다 스키마, 행 수, 컬럼 단위 계보를 메타데이터로 붙인다. 그다음 "Gold 값이 이상하다"는 질문에서 출발해 원천 파일 하나까지 거슬러 올라가 본다.

## 이 장에서 배우는 것

- Dagster가 만들지 않는 원천 데이터를 `dg.AssetSpec`으로 external asset으로 등록하는 방법
- `deps=`와 `internal_asset_deps`로 원천과 Bronze를 정확하게 잇는 방법
- `dagster/column_schema`, `dagster/row_count`, `dagster/column_lineage` 메타데이터를 붙이는 방법
- owner와 tag로 "누가 책임지는 데이터인가"를 기록하는 방법
- asset selection 문법으로 상류·하류를 골라 영향도를 분석하는 방법

## 계보가 왜 필요한가

현장에서 이런 연락을 받았다고 해 보자. "어제 L2026120302 로트 수율이 60%로 나왔는데, 실제로는 문제가 없었대요. 데이터가 이상한 것 같아요."

이 질문에 답하려면 거꾸로 따라가야 한다. 수율은 어느 테이블에서 계산했나? 그 테이블의 합격 여부는 어떤 컬럼에서 나왔나? 그 컬럼은 어느 장비의 어느 파일에서 왔나? 그 파일과 스펙 기준은 누가 관리하나?

**데이터 계보(lineage)** 는 이 질문들에 답하는 지도다. 2장부터 Dagster가 의존성으로 그려 준 그래프가 계보의 뼈대였다. 이 장에서는 그 뼈대에 세 가지를 더한다.

1. **출발점**: 장비 파일과 MES 테이블. 지금 그래프는 Bronze에서 끊겨 있다.
2. **테이블 정보**: 각 asset의 컬럼과 타입, 행 수.
3. **컬럼 단위 연결**: "이 컬럼은 저 테이블의 저 컬럼에서 왔다".

그리고 owner와 tag로 "이 데이터는 누구에게 물어보면 되는가"를 적어 둔다.

## 원천을 external asset으로 등록하기

### AssetSpec: 만들지는 않지만 그래프에 보이는 asset

장비 파일과 MES 테이블은 Dagster가 만드는 데이터가 아니다. 장비가 파일을 떨어뜨리고, MES 시스템이 테이블을 채운다. 그래도 그래프에는 보이게 하고 싶다. 이런 데이터를 **external asset**이라고 부른다.

external asset은 `@dg.asset` 함수 없이 `dg.AssetSpec`으로 "이런 데이터가 있다"는 명세만 적는다. 새로 생긴 `defs/sources.py`다.

```python
MES_TABLES = ["tools", "recipes", "spec_limits", "lots", "wafers"]

cdsem_files = dg.AssetSpec(
    key=["source", "cdsem_files"],
    description="CD-SEM 계측 장비가 drop/cdsem/<장비>/<날짜>/ 에 떨어뜨리는 CSV 파일",
    group_name="sources",
    kinds={"file"},
    owners=["team:equipment"],
    metadata={"path": "lab/drop/cdsem", "format": "# KEY=VALUE 헤더 + CSV 표"},
)
```

- `key=["source", "cdsem_files"]`: 원천은 모두 `source/` prefix로 시작한다. Iceberg 테이블이 아니므로 IO manager와 상관없는 이름이다.
- `group_name="sources"`: UI에서 원천끼리 묶어 보이게 한다.
- `kinds={"file"}`: 파일이라는 아이콘. MES 테이블에는 `{"postgres"}`를 쓴다.
- `owners=["team:equipment"]`: 이 데이터를 책임지는 팀. 장비 파일 형식이 바뀌면 장비 담당 팀에 물어보면 된다는 뜻이다.
- `metadata`: 자유롭게 적는 정보. 파일 위치와 형식을 적어 두면 처음 보는 사람도 원천이 어떻게 생겼는지 안다.

MES 테이블 다섯 개는 리스트 컴프리헨션([0장](00-python-101.md) 참고)으로 한 번에 만든다.

```python
mes_tables = [
    dg.AssetSpec(
        key=["source", "mes", table],
        description=f"MES DB의 {table} 테이블",
        group_name="sources",
        kinds={"postgres"},
        owners=["team:mes"],
    )
    for table in MES_TABLES
]
```

key가 세 단계(`source/mes/spec_limits`)다. key는 몇 단계든 쓸 수 있고, 원천 시스템별로 묶고 싶을 때 이렇게 한 단계를 더 둔다. `load_from_defs_folder`는 모듈에 있는 `AssetSpec` 객체와 그 리스트를 찾아서 정의에 넣는다.

`MES_TABLES` 목록도 5장의 `bronze/mes.py`에서 이 파일로 옮겼다. 원천 테이블 목록은 원천을 설명하는 파일에 두고, `bronze/mes.py`는 `from fablab.defs.sources import MES_TABLES`로 가져다 쓴다. 테이블이 하나 늘면 이 목록 한 곳만 고치면 원천 asset과 Bronze asset이 함께 늘어난다.

UI에서 external asset을 클릭하면 **Materialize** 버튼이 없다. Dagster는 이 데이터를 만드는 방법을 모르기 때문이다. 원천이 언제 바뀌었는지 Dagster에 알려 주는 방법(observation)도 있지만 이 코스에서는 다루지 않는다. 공식 문서의 [External assets](https://dagster.io/docs/guides/build/assets/external-assets)를 참고한다.

### deps: 값은 받지 않고 순서와 계보만 잇기

이제 Bronze가 원천에 의존한다고 알려 준다. `defs/bronze/measurements.py`의 asset에 `deps=` 한 줄이 생겼다.

```python
@dg.asset(
    key=["bronze", "cd_measurements"],
    deps=[["source", "cdsem_files"]],
    description="CD-SEM 계측 파일을 원본 그대로 적재한 Bronze 테이블",
    **BRONZE,
)
```

5장의 `ins=`와 무엇이 다를까?

| | `ins=` | `deps=` |
|---|---|---|
| 계보 그래프에 연결선 | 생긴다 | 생긴다 |
| 실행 순서 | 상류가 먼저 | 상류가 먼저 |
| 값 전달 | IO manager가 상류를 읽어 **인자로 넣어 준다** | **넣어 주지 않는다** |

`bronze/cd_measurements`는 파일을 `DropZone` resource로 직접 읽는다. 원천 asset의 "값"을 IO manager로 받을 일이 없고, 받을 방법도 없다(external asset에는 IO manager가 쓴 값이 없다). 그래서 연결선만 긋는 `deps`를 쓴다. 리스트 안의 리스트(`[["source", "cdsem_files"]]`)는 key 하나를 경로 목록으로 적은 것이다. `dg.AssetKey(["source", "cdsem_files"])`로 써도 같다.

`deps`는 Dagster 밖의 원천뿐 아니라, 다른 asset이 만든 테이블을 SQL로 직접 읽는 경우처럼 "의존하지만 값은 내가 알아서 읽는" 상황에 두루 쓴다.

### internal_asset_deps: multi_asset의 계보를 정확하게

MES Bronze는 multi_asset이라서 한 가지를 더 챙겨야 한다.

```python
# outs: 이 함수 하나가 만들어 내는 asset 5개
# internal_asset_deps: 각 asset이 어느 원천 테이블에서 왔는지(계보) 알려 준다
@dg.multi_asset(
    outs={f"mes_{t}": _bronze_out(t) for t in MES_TABLES},
    deps=[["source", "mes", t] for t in MES_TABLES],
    internal_asset_deps={f"mes_{t}": {dg.AssetKey(["source", "mes", t])} for t in MES_TABLES},
)
```

`deps`만 쓰면 Dagster는 "이 함수는 원천 다섯 개에 의존하고 asset 다섯 개를 만든다"까지만 안다. 어느 출력이 어느 원천에서 왔는지는 모르므로, 출력 하나하나가 원천 다섯 개 모두에 의존한다고 본다. 그래프에 선이 25개 그어지고, `bronze/mes_lots`의 상류에 `source/mes/tools`까지 나오는 엉뚱한 계보가 된다.

`internal_asset_deps`는 출력 이름마다 실제 상류를 적어 준다. `{"mes_lots": {AssetKey(["source", "mes", "lots"])}, ...}` 모양이다. 값 쪽이 집합(`{...}`)인 이유는 출력 하나가 여러 상류에 의존할 수 있기 때문이다. 이제 그래프에는 원천과 Bronze가 1:1로 이어진다.

```mermaid
flowchart LR
    subgraph sources
        F1["source/cdsem_files"]
        F2["source/inspection_files"]
        M1["source/mes/spec_limits"]
        M2["source/mes/lots"]
    end
    F1 --> B1["bronze/cd_measurements"]
    F2 --> B2["bronze/defects"]
    M1 --> B3["bronze/mes_spec_limits"]
    M2 --> B4["bronze/mes_lots"]
    B1 --> S1["silver/cd_measurements"]
    B3 --> S1
    B2 --> S2["silver/defects"]
    S1 --> G1["gold/wafer_quality"]
    S2 --> G1
    G1 --> G2["gold/lot_yield"]
    B4 --> G2
    S1 --> G3["gold/cd_spc"]
```

(그림에서는 MES 테이블 중 두 개만 그렸다. 실제 그래프에는 다섯 개가 모두 보인다.)

## 메타데이터: 테이블 정보와 컬럼 계보

### Dagster가 알아보는 메타데이터 키

materialize할 때 asset에 메타데이터를 붙이면 UI의 asset 화면에 보인다. 키 이름은 자유롭게 지을 수 있지만, `dagster/`로 시작하는 몇몇 키는 Dagster가 의미를 알고 특별하게 보여 준다.

| 키 | 값 | UI에서 |
|---|---|---|
| `dagster/column_schema` | `dg.TableSchema` | asset 화면에 컬럼 이름과 타입 표로 보인다 |
| `dagster/row_count` | 정수 | 행 수로 보인다. 숫자 메타데이터라서 materialize할 때마다 값이 쌓이고, 시간에 따른 변화를 그래프로 볼 수 있다 |
| `dagster/column_lineage` | `dg.TableColumnLineage` | 컬럼마다 어느 상류 컬럼에서 왔는지 |

이 메타데이터를 만드는 도우미를 `lib/metadata.py`에 모았다.

```python
def table_metadata(df: pd.DataFrame) -> dict:
    """표의 스키마와 행 수. Dagster UI의 asset 페이지에 그대로 보인다."""
    return {
        "dagster/column_schema": dg.TableSchema(
            columns=[dg.TableColumn(name=str(c), type=str(t)) for c, t in df.dtypes.items()]
        ),
        "dagster/row_count": len(df),
    }
```

DataFrame의 `dtypes`(컬럼 이름과 타입)를 돌면서 `TableColumn`을 만든다. `df.dtypes.items()`는 C#의 `Dictionary`를 `foreach`로 도는 것처럼 (컬럼 이름, 타입) 쌍을 준다.

```python
def column_lineage(deps: dict[str, list[tuple[str, str]]]) -> dict:
    """컬럼 단위 계보. {"내 컬럼": [("상류 asset key", "상류 컬럼"), ...]} 모양으로 적는다."""
    return {
        "dagster/column_lineage": dg.TableColumnLineage(
            deps_by_column={
                column: [dg.TableColumnDep(asset_key=dg.AssetKey.from_user_string(a), column_name=c) for a, c in ups]
                for column, ups in deps.items()
            }
        )
    }
```

Dagster의 `TableColumnLineage`는 객체를 여러 겹 만들어야 해서 그대로 쓰면 asset 코드가 길어진다. 이 도우미는 `{"내 컬럼": [("상류 key", "상류 컬럼")]}` 모양의 간단한 딕셔너리를 받아서 Dagster 객체로 바꿔 준다. `tuple[str, str]`은 C#의 `(string, string)` 튜플과 같다. `AssetKey.from_user_string("silver/cd_measurements")`는 UI에서 보이는 `/` 구분 문자열을 key로 바꾼다.

### asset에 붙이기

asset 함수 안에서 `context.add_output_metadata(...)`를 부르면 이번 materialize 결과에 메타데이터가 붙는다. Bronze에는 스키마와 행 수, 그리고 읽은 파일 수를 붙인다.

```python
def bronze_cd_measurements(context: dg.AssetExecutionContext, drop_zone: DropZone) -> pd.DataFrame:
    files = drop_zone.all_files("cdsem")
    df = load_drop_files(files, parse_cd_file, empty_cd_frame)
    context.log.info(f"파일 {len(files)}개, {len(df)}행")
    context.add_output_metadata({**table_metadata(df), "files": len(files)})
    return df
```

`{**table_metadata(df), "files": len(files)}`는 딕셔너리 두 개를 합친다. TS의 `{...tableMetadata(df), files: files.length}`와 같다. `files`처럼 `dagster/`로 시작하지 않는 키도 UI에 그대로 보인다.

multi_asset은 출력이 여러 개라서 `context.add_output_metadata` 대신 `dg.Output`에 직접 메타데이터를 넣는다.

```python
        yield dg.Output(df, output_name=f"mes_{table}", metadata=table_metadata(df))
```

Silver에는 컬럼 계보와 함께 "정제 규칙이 몇 행을 지웠나"를 남긴다.

```python
    context.add_output_metadata({
        **table_metadata(out),
        **column_lineage({
            "cd_nm": [("bronze/cd_measurements", "cd_nm")],
            "lsl_nm": [("bronze/mes_spec_limits", "lsl_nm")],
            "usl_nm": [("bronze/mes_spec_limits", "usl_nm")],
            "in_spec": [("bronze/cd_measurements", "cd_nm"), ("bronze/mes_spec_limits", "lsl_nm"),
                        ("bronze/mes_spec_limits", "usl_nm")],
        }),
        "dropped_missing": dropped_missing,
        "dropped_duplicates": dropped_duplicates,
    })
```

`in_spec`은 측정값 하나와 스펙 한계 두 개로 계산하므로 상류 컬럼이 세 개다. `dropped_missing`, `dropped_duplicates`는 함수 앞부분에서 각 단계 전후의 행 수 차이로 계산한다. 이 숫자가 갑자기 늘면 장비 쪽에 문제가 생겼다는 신호일 수 있다. 9장에서 이런 신호를 asset check로 바꾼다.

Gold도 같은 방식이다. `gold/wafer_quality`는 다음과 같다.

```python
    context.add_output_metadata({
        **table_metadata(out),
        **column_lineage({
            "cd_mean": [("silver/cd_measurements", "cd_nm")],
            "sites_out_of_spec": [("silver/cd_measurements", "in_spec")],
            "killer_defects": [("silver/defects", "is_killer")],
            "passed": [("silver/cd_measurements", "in_spec"), ("silver/defects", "is_killer")],
        }),
    })
```

컬럼 계보는 **손으로 적는 것**이라는 점을 기억하자. Dagster가 pandas 코드를 분석해서 알아내는 것이 아니다. 계산 로직을 고치면 이 메타데이터도 함께 고쳐야 한다. dbt 같은 SQL 도구와 함께 쓰면 SQL을 분석해 컬럼 계보를 자동으로 채워 주기도 하지만, 우리처럼 pandas로 계산할 때는 직접 적는다.

### OSS에서 컬럼 계보가 보이는 모습

> 컬럼 계보를 그래프로 보여 주는 화면은 **Dagster+(유료 클라우드)에만** 있다. 우리가 쓰는 오픈소스(OSS) Dagster에서는 `dagster/column_lineage` 메타데이터가 asset 화면에 **JSON 형태로** 보일 뿐, 컬럼 단위 그래프는 그려지지 않는다.

그래도 메타데이터를 붙여 둘 가치는 있다. JSON이라도 "이 컬럼은 어디서 왔나"를 asset 화면에서 바로 읽을 수 있고, 나중에 Dagster+로 옮기거나 다른 카탈로그 도구로 메타데이터를 내보낼 때 그대로 쓸 수 있다. 채점 테스트도 이 메타데이터가 붙어 있는지 확인한다.

## owner와 tag

레이어별 공통 설정에 두 줄이 늘었다.

```python
GOLD = dict(
    group_name="gold",
    kinds={"iceberg", "pandas"},
    owners=["team:fab-data"],
    tags={"layer": "gold"},
)
```

- **owners**: 이 asset을 책임지는 사람이나 팀이다. `team:이름` 모양으로 팀을 적거나 사람의 이메일을 적는다. 원천은 `team:equipment`, `team:mes`이고, Bronze부터 Gold까지는 우리 팀 `team:fab-data`다. 문제가 생겼을 때 누구에게 연락할지가 그래프에 적혀 있는 셈이다.
- **tags**: 자유로운 키-값 꼬리표다. 우리는 `layer` 태그로 레이어를 적었다.

group, kinds, tags가 비슷해 보여서 헷갈릴 수 있다. 다음처럼 구분한다.

| 장치 | 개수 | 쓰임 |
|---|---|---|
| `group_name` | asset 하나에 **하나** | UI에서 묶어 보여 주는 단위 |
| `kinds` | 여러 개 | 기술 스택(무엇으로, 어디에) |
| `tags` | 여러 개(키-값) | 그 밖의 분류. 검색과 선택에 쓴다 |

`layer` 태그는 group과 내용이 겹친다. 그래도 둔 이유는 group을 다른 기준(예: 공정 영역별)으로 바꾸고 싶어질 때를 대비한 것이다. 태그는 여러 개 붙일 수 있어서 기준을 더 늘리기 쉽다.

## asset selection으로 영향도 분석하기

그래프가 커지면 전체를 눈으로 보기 어렵다. **asset selection 문법**을 쓰면 조건에 맞는 asset만 골라 볼 수 있다. UI의 **Lineage** 화면(Global asset lineage) 위쪽 입력창과 **Catalog** 화면에도, CLI의 `--assets` 옵션에도 같은 문법을 쓴다.

### 기본 문법

| 문법 | 뜻 |
|---|---|
| `key:"gold/lot_yield"` | key가 정확히 이것인 asset |
| `+key:"gold/lot_yield"` | 그 asset과 **모든** 상류 |
| `1+key:"gold/lot_yield"` | 그 asset과 **한 단계** 위 상류 |
| `key:"source/mes/spec_limits"+` | 그 asset과 모든 하류 |
| `owner:"team:equipment"` | owner가 이 팀인 asset |
| `tag:"layer"="silver"` | 태그 값이 일치하는 asset |
| `group:"gold"` | 그룹이 일치하는 asset |
| `kind:"iceberg"` | kind가 일치하는 asset |
| `A and B`, `A or B`, `not A` | 조건 조합 |
| `roots(...)`, `sinks(...)` | 선택 안에서 상류가 없는 것, 하류가 없는 것 |

`+`의 위치가 방향이다. 왼쪽에 붙으면 상류, 오른쪽에 붙으면 하류다. 숫자 없이 `+`만 쓰면 끝까지 따라가고, 숫자를 붙이면(`1+`, `+2`) 그 단계까지만 따라간다.

> 공식 문서의 문법 레퍼런스에 따르면 숫자 없는 `+`는 "모든 단계"이고, 한 단계만 원하면 `1+`처럼 숫자를 붙인다. 2장에서 `+wafer_overview`를 "한 단계 위 상류"라고 설명했는데, 이 장부터는 레퍼런스대로 `key:`를 붙이고 단계 수가 중요하면 숫자를 명시하는 습관을 들인다.

### CLI로 골라 보기

컨테이너 셸(`docker compose exec dagster bash`)의 `/lab/workspace`에서 `dg list defs`에 `--assets`를 주면 고른 asset만 목록으로 나온다. 선택 문법 안에 큰따옴표가 들어가므로, 바깥은 작은따옴표로 감싼다. PowerShell에서 `docker compose exec`로 바로 넘기면 따옴표가 깨지기 쉬우니 컨테이너 셸 안에서 실행한다.

<!-- illustrative -->
```bash
# lot_yield는 무엇에서 만들어지나 (모든 상류)
dg list defs --assets '+key:"gold/lot_yield"'

# 스펙 기준표가 바뀌면 무엇을 다시 만들어야 하나 (모든 하류)
dg list defs --assets 'key:"source/mes/spec_limits"+'

# 장비팀이 관리하는 원천에서 영향을 받는 Gold 테이블
dg list defs --assets 'owner:"team:equipment"+ and group:"gold"'

# 원천들 (상류가 없는 asset)
dg list defs --assets 'roots(*)'
```

같은 문법을 `dg launch --assets`에 주면 고른 asset만 materialize한다. 예를 들어 스펙 기준표가 바뀌었다면 그 하류를 모두 다시 만들어야 한다. 그런데 `bronze/mes_spec_limits`는 MES 테이블 5개를 함께 만드는 `multi_asset`의 출력 하나라서 혼자 실행할 수 없다(`'key:"bronze/mes_spec_limits"+'`를 주면 "multi_asset의 일부만 고를 수 없다"는 `DagsterInvalidSubsetError`가 난다). 그래서 와일드카드로 MES 출력 5개를 모두 고르고 그 하류를 붙인다.

```bash
dg launch --assets 'key:"bronze/mes_*"+'
```

위 `dg list defs` 명령들과 이 명령은 실습 환경(6장 정답 상태)에서 실행해 확인했다.

## 시나리오: Gold 값이 이상할 때 원천까지 거슬러 올라가기

처음의 질문으로 돌아가자. "어떤 로트 수율이 이상하게 낮다." 5장 Lab에서 만든 이상 데이터(`--anomalies`)가 있다면 실제로 따라 해 볼 수 있다.

```mermaid
flowchart RL
    G2["gold/lot_yield.yield_pct"] -->|"passed"| G1["gold/wafer_quality.passed"]
    G1 -->|"in_spec"| S1["silver/cd_measurements.in_spec"]
    G1 -->|"is_killer"| S2["silver/defects.is_killer"]
    S1 -->|"cd_nm"| B1["bronze/cd_measurements.cd_nm"]
    S1 -->|"lsl_nm, usl_nm"| B3["bronze/mes_spec_limits"]
    B1 --> F1["source/cdsem_files (team:equipment)"]
    B3 --> M1["source/mes/spec_limits (team:mes)"]
```

**1단계: 어디서 왔나 (테이블 계보).** UI에서 `+key:"gold/lot_yield"`로 상류를 모두 고른다. 수율은 `gold/wafer_quality`에서, 그것은 Silver 두 테이블에서, 다시 Bronze와 원천에서 온다는 경로가 한 화면에 나온다.

**2단계: 어느 컬럼에서 왔나 (컬럼 계보).** `gold/lot_yield`의 최근 materialize 메타데이터에서 `dagster/column_lineage`를 본다. `yield_pct`는 `gold/wafer_quality`의 `passed`에서 왔다. `wafer_quality`의 메타데이터를 보면 `passed`는 Silver의 `in_spec`과 `is_killer`에서 왔다.

**3단계: 어느 웨이퍼인가 (데이터 확인).** 계보가 알려 준 컬럼을 SQL로 확인한다.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT drop_date, lot_id, wafer_id, sites_out_of_spec, killer_defects FROM lake.gold.wafer_quality WHERE NOT passed"
```

`sites_out_of_spec`이 0보다 크면 CD 쪽 문제, `killer_defects`가 2보다 크면 결함 쪽 문제다.

**4단계: 어느 파일인가 (원천 확인).** Silver에는 `source_file` 컬럼이 살아 있다. 4장에서 Bronze에 붙인 적재 정보가 여기서 쓸모를 보인다.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT source_file, site, cd_nm, lsl_nm, usl_nm FROM lake.silver.cd_measurements WHERE NOT in_spec"
```

이제 어느 장비의 어느 날짜, 어느 파일이 스펙을 벗어난 값을 보냈는지 알 수 있다. 파일 경로에 장비 이름이 들어 있다.

**5단계: 누구에게 물어보나 (owner).** `source/cdsem_files`의 owner는 `team:equipment`다. 측정값 자체가 이상하면 장비팀에, 스펙 한계가 이상하면 `source/mes/spec_limits`의 owner인 `team:mes`에 확인을 요청한다.

반대 방향도 해 보자. MES팀이 "다음 주에 CD_GATE_28NM 레시피의 스펙 한계를 바꾼다"고 알려 왔다. `key:"source/mes/spec_limits"+`로 하류를 고르면 `bronze/mes_spec_limits`, `silver/cd_measurements`, Gold 세 테이블이 모두 영향을 받는다는 것을 미리 알 수 있다. 이것이 **영향도 분석**이다.

## 정리

- Dagster가 만들지 않는 원천은 `dg.AssetSpec`으로 external asset을 등록한다. 그래프에는 보이지만 materialize할 수 없다.
- `deps=`는 값 전달 없이 실행 순서와 계보만 잇는다. multi_asset에서는 `internal_asset_deps`로 출력마다 실제 상류를 적어야 계보가 정확해진다.
- `dagster/column_schema`, `dagster/row_count`, `dagster/column_lineage` 메타데이터를 `lib/metadata.py` 도우미로 붙인다. 컬럼 계보는 손으로 적는다.
- 컬럼 계보 그래프 화면은 Dagster+ 전용이다. OSS에서는 메타데이터가 JSON으로 보인다.
- owners는 책임자, tags는 자유로운 분류다. 원천에도 owner를 붙여 두면 문제가 생겼을 때 연락할 곳이 그래프에 남는다.
- asset selection(`key:`, `+`, `owner:`, `tag:`, `group:`, `kind:`)으로 상류·하류를 골라 영향도를 분석한다.

## 더 읽을거리

- Dagster 문서: [External assets](https://dagster.io/docs/guides/build/assets/external-assets)
- Dagster 문서: [Asset metadata](https://dagster.io/docs/guides/build/assets/metadata-and-tags), [Table metadata](https://dagster.io/docs/guides/build/assets/metadata-and-tags/table-metadata), [Column-level lineage](https://dagster.io/docs/guides/build/assets/metadata-and-tags/column-level-lineage)
- Dagster 문서: [Asset selection syntax](https://dagster.io/docs/guides/build/assets/asset-selection-syntax), [문법 레퍼런스](https://dagster.io/docs/guides/build/assets/asset-selection-syntax/reference), [예시](https://dagster.io/docs/guides/build/assets/asset-selection-syntax/examples)
- Dagster University: [Dagster Essentials](https://courses.dagster.io/courses/dagster-essentials)

## Lab

[6장 Lab: 원천부터 Gold까지 계보 잇기](../lab/exercises/ch06/README.md)
