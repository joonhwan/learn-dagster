# 7장. Partitions와 Backfill

> 지금까지는 materialize할 때마다 drop 폴더 전체를 다시 읽었다. 이 장에서는 데이터를 날짜별 partition으로 나눠서 하루치만 읽고, 하루치만 다시 쓴다. 같은 날을 몇 번 다시 돌려도 결과가 같은 파이프라인을 만들고, 여러 날을 한꺼번에 채우는 backfill과 그때 생기는 Iceberg 커밋 충돌까지 다룬다.

## 이 장에서 배우는 것

- `DailyPartitionsDefinition`으로 asset을 날짜별 partition으로 나누는 방법과 `context.partition_key`
- `dagster-iceberg`의 `partition_expr`: 그 partition만 덮어써서 재실행해도 결과가 같게(멱등) 만드는 방법
- 레이어 사이의 partition 연결(같은 날짜끼리, 그리고 partition이 없는 MES 테이블)
- UI와 CLI로 backfill하는 방법
- 테이블마다 concurrency pool을 두는 이유: 같은 Iceberg 테이블에 동시에 커밋하면 충돌한다
- 정적 partition과 다차원 partition(날짜 × 장비)의 개념

## 전체를 매번 다시 읽으면 생기는 문제

6장까지의 Bronze는 `drop_zone.all_files("cdsem")`으로 drop 폴더 전체를 읽고 테이블 전체를 덮어썼다. 7일치 실습 데이터에서는 문제가 없지만, 실제 팹이라면 곧 한계가 온다.

- **느려진다.** 오늘 들어온 파일 몇백 개를 적재하려고 1년치 파일 수십만 개를 다시 읽는다.
- **다시 돌리기 어렵다.** "12월 3일 파일만 잘못 들어와서 다시 적재하고 싶다"는 요청에, 전체를 다시 돌리는 방법밖에 없다.
- **무엇이 언제 적재됐는지 모른다.** asset 하나에 materialize 기록이 하나뿐이라, 날짜별로 적재 상태를 볼 수 없다.

**partition**은 asset 하나를 여러 조각으로 나눠서, 조각마다 따로 materialize하고 상태를 추적하게 해 준다. 우리는 날짜로 나눈다. 장비 파일은 날짜별 폴더로 떨어지고, 현장의 질문도 대부분 "어제", "지난주"처럼 날짜로 시작하기 때문이다.

## DailyPartitionsDefinition

partition 정의는 여러 파일에서 함께 쓰므로 `src/fablab/partitions.py`에 따로 두었다.

```python
"""파티션 정의. 측정 파일은 장비가 떨어뜨린 날짜(drop 폴더의 날짜)로 나눈다."""
import dagster as dg

# end_offset=1: 오늘 날짜 파티션도 미리 열어 둔다(오늘 도착하는 파일을 바로 적재하려고).
daily_partitions = dg.DailyPartitionsDefinition(start_date="2026-12-01", end_offset=1)
```

- `start_date="2026-12-01"`: 첫 partition. 실습 데이터의 첫날이다.
- partition key는 `"2026-12-01"` 같은 문자열이다. 마지막 partition은 기본으로 "이미 끝난 날", 즉 어제까지다. 하루가 다 지나야 그날 데이터가 다 모인다고 보기 때문이다.
- `end_offset=1`: 마지막 partition을 하루 뒤로 늘려서 **오늘** partition도 열어 둔다. 장비 파일은 하루 종일 들어오므로, 오늘 들어온 파일을 오늘 바로 적재할 수 있게 하려는 것이다. 8장에서 sensor가 새 파일을 감지하면 오늘 partition을 실행한다.

partition 목록은 실제 시계를 기준으로 계산된다. 실습 데이터는 2026-12-01부터 7일치뿐이지만, UI에는 12월 1일부터 오늘까지 partition이 모두 보인다. 데이터가 없는 날의 partition을 실행하면 행이 없는 빈 테이블 조각이 만들어진다. 4장의 `empty_cd_frame()`과 5장의 `_typed`가 바로 이런 날을 위해 있었다. 파일이 없는 날에도 스키마는 같은 빈 표를 쓰므로 테이블이 깨지지 않는다.

## asset을 partition으로 나누기

레이어별 공통 설정에 두 줄을 더한다. Bronze의 `BRONZE`다.

```python
BRONZE = dict(
    group_name="bronze",
    partitions_def=daily_partitions,
    metadata={"partition_expr": "drop_date"},
    kinds={"iceberg", "pandas"},
    owners=["team:fab-data"],
    tags={"layer": "bronze"},
)
```

`partitions_def`는 Dagster에게 "이 asset은 날짜별로 나뉜다"고 알려 준다. `metadata={"partition_expr": "drop_date"}`는 IO manager에게 "partition 값은 테이블의 `drop_date` 컬럼에 들어 있다"고 알려 준다. 둘의 역할은 뒤에서 자세히 본다.

`SILVER`, `GOLD`에도 같은 두 줄이 들어간다. 세 레이어가 모두 같은 `daily_partitions`를 쓴다.

### context.partition_key: 지금 몇 일을 처리하나

partition된 asset을 실행하면 Dagster가 "이번에 처리할 partition"을 `context.partition_key`로 알려 준다.

```python
def bronze_cd_measurements(context: dg.AssetExecutionContext, drop_zone: DropZone) -> pd.DataFrame:
    day = context.partition_key
    files = drop_zone.files("cdsem", day)
    df = load_drop_files(files, parse_cd_file, empty_cd_frame, day)
    context.log.info(f"{day}: 파일 {len(files)}개, {len(df)}행")
    context.add_output_metadata({**table_metadata(df), "files": len(files)})
    return df
```

`drop_zone.files("cdsem", day)`는 3장에서 만들어 두고 지금까지 쓰지 않던 메서드다. `cdsem/*/<day>/*` 모양의 파일, 즉 그날 폴더의 파일만 찾는다. 이제 asset은 하루치만 읽는다.

`load_drop_files`도 조금 바뀌었다.

```python
def load_drop_files(files: list[Path], parse: Callable[[Path], pd.DataFrame],
                    empty: Callable[[], pd.DataFrame], day: str) -> pd.DataFrame:
    """파일들을 읽어 표 하나로 합치고, 적재 정보(drop_date, ingested_at) 컬럼을 붙인다."""
    frames = [parse(p) for p in files]
    df = pd.concat(frames, ignore_index=True) if frames else empty()
    df["drop_date"] = pd.Series(pd.Timestamp(day), index=df.index, dtype="datetime64[us]")
    df["ingested_at"] = pd.Series(pd.Timestamp.now().floor("s"), index=df.index, dtype="datetime64[us]")
    return df
```

4장에서는 `drop_date`를 파일 경로의 폴더 이름에서 읽었다. 이제는 partition key(`day`)를 그대로 넣는다. 결과는 같지만, 이렇게 하면 "이 partition으로 쓴 행은 모두 `drop_date`가 partition 날짜와 같다"는 것이 코드로 보장된다. 다음 절에서 볼 `partition_expr`가 바로 이 컬럼을 기준으로 동작하므로 이 보장이 중요하다. 빈 표에도 `drop_date` 컬럼이 생기는 것도 덤이다.

### 왜 측정 시각이 아니라 drop 날짜인가

날짜로 나눈다고 할 때 기준은 두 가지가 될 수 있다. 측정한 시각(`measured_at`)과 파일이 도착한 날(`drop_date`)이다. 우리는 도착한 날을 골랐다.

이상 데이터(`--anomalies`)에는 "측정 시각은 어제인데 오늘 폴더에 늦게 도착한 파일"이 섞여 있다. 측정 시각으로 나누면, 오늘 도착한 파일 때문에 이미 끝난 어제 partition을 다시 돌려야 한다. 어제 partition을 언제 다시 돌려야 하는지 알려면 모든 파일의 측정 시각을 다 열어 봐야 한다.

도착한 날로 나누면 규칙이 단순하다. **파일 하나는 정확히 한 partition에 속하고, 그 partition은 폴더 이름만 보면 안다.** 늦게 온 파일은 늦게 온 날의 partition에 들어간다. "측정일 기준" 분석이 필요하면 Gold에서 `measured_at`으로 다시 묶으면 된다. Bronze의 partition은 적재 단위이고, 분석 단위와 꼭 같을 필요는 없다.

## partition_expr: 그 partition만 덮어쓰기

`partition_expr`가 없으면 IO manager는 테이블의 어느 컬럼이 partition 값인지 모른다. 하루치 DataFrame을 받아도 "어느 부분을 바꿔야 하는지" 알 수 없으니, 테이블 전체를 덮어쓰는 것과 다를 바 없게 된다. 12월 2일을 실행하면 12월 1일 데이터가 사라지는 식이다(라이브러리 버전에 따라 아예 오류로 막을 수도 있다).

`metadata={"partition_expr": "drop_date"}`를 주면 `dagster-iceberg`는 다르게 동작한다.

1. **테이블을 만들 때** `drop_date` 컬럼을 기준으로 Iceberg partition 테이블을 만든다.
2. **쓸 때** 이번 run의 partition(예: `drop_date = 2026-12-02`)에 해당하는 데이터만 새 결과로 바꾼다. 다른 날짜의 데이터는 그대로 둔다.
3. **하류가 읽을 때** 같은 조건으로 걸러서 그 partition의 행만 넘겨준다.

공식 문서는 이 동작을 "partition된 asset은 materialize한 partition만 덮어쓴다"고 설명한다. 그래서 같은 날을 몇 번 다시 돌려도 테이블에는 그날치 한 벌만 남는다. 이렇게 **몇 번 실행해도 결과가 같은 성질**을 멱등성(idempotency)이라고 한다. 실습 환경의 스모크 테스트(`lab/scripts/smoke_iceberg.py`)도 같은 날을 두 번 써서 행 수가 늘지 않는지 확인한다.

```mermaid
flowchart LR
    R["run: 2026-12-02 재실행"] --> IO["IO manager"]
    IO -->|"drop_date = 12-02만 교체"| T
    subgraph T["bronze.cd_measurements"]
        P1["12-01 (그대로)"]
        P2["12-02 (새 결과)"]
        P3["12-03 (그대로)"]
    end
```

5장의 write mode 표에서 overwrite가 "partition된 asset이면 그 partition만 바꾼다"고 했던 것이 이것이다. 실패한 run을 다시 돌리거나, 파서를 고쳐서 특정 날을 다시 적재할 때 걱정할 것이 없다. append였다면 다시 돌릴 때마다 행이 두 벌, 세 벌로 늘어났을 것이다.

### 파티션 스펙이 바뀌면 레이크를 비워야 한다

6장까지 만든 Iceberg 테이블은 partition이 없는 테이블이다. 같은 이름의 테이블에 partition 테이블로 쓰려고 하면 `dagster-iceberg`는 기본으로 오류를 낸다. partition 스펙이 바뀌는 것을 실수로 보고 막는 것이다. 설정으로 허용할 수도 있지만, 실습에서는 깨끗하게 지우고 새로 만든다.

```powershell
docker compose exec dagster python /lab/scripts/reset_lake.py
```

`reset_lake.py`는 `bronze`, `silver`, `gold` namespace의 테이블을 모두 지우고 namespace만 남긴다. 6장 → 7장으로 넘어갈 때, 그리고 반대로 7장 스냅샷에서 6장 이전 스냅샷으로 돌아갈 때 **반드시** 실행한다.

## 레이어 사이의 partition 연결

Silver와 Gold도 Bronze와 같은 `daily_partitions`를 쓴다. 그러면 Dagster는 기본으로 **같은 날짜끼리** 연결한다. `silver/cd_measurements`의 12월 3일 partition은 `bronze/cd_measurements`의 12월 3일 partition을 읽는다. 코드를 하나도 바꾸지 않아도 Silver 함수의 `bronze_cd` 인자에는 그날치 행만 들어온다.

MES 테이블은 다르다. `bronze/mes_*`에는 partition이 없다. 로트, 레시피, 스펙 한계는 날짜로 나뉘는 데이터가 아니라 그때그때의 기준 정보이기 때문이다. partition된 asset이 partition 없는 asset에 의존하면, 하류의 **모든** partition이 상류 테이블 **전체**를 읽는다. 그래서 `silver/cd_measurements`의 어느 날짜 partition이든 `bronze/mes_spec_limits` 전체를 받아서 레시피별 스펙을 붙인다.

```mermaid
flowchart LR
    subgraph daily["날짜별 partition"]
        B1["bronze/cd_measurements 12-03"] --> S1["silver/cd_measurements 12-03"]
        S1 --> G1["gold/wafer_quality 12-03"]
        G1 --> G2["gold/lot_yield 12-03"]
    end
    M1["bronze/mes_spec_limits (전체)"] --> S1
    M2["bronze/mes_lots (전체)"] --> G2
```

그래서 materialize하는 순서에 주의한다. MES Bronze는 partition 없이 한 번 materialize해 두고, 그다음 날짜 partition들을 채운다. 채점 테스트도 이 순서로 실행한다.

같은 날짜끼리가 아니라 다른 모양으로 연결하고 싶을 때는 `partition_mapping`을 쓴다. 예를 들어 "최근 7일치 Silver로 Gold를 계산"하고 싶다면 이런 식이다. 이 코드는 개념 설명이고 실습에서는 쓰지 않는다.

<!-- illustrative -->
```python
@dg.asset(
    key=["gold", "cd_spc_7d"],
    ins={"cd": dg.AssetIn(
        key=["silver", "cd_measurements"],
        partition_mapping=dg.TimeWindowPartitionMapping(start_offset=-6),
    )},
    partitions_def=daily_partitions,
)
def gold_cd_spc_7d(cd: pd.DataFrame) -> pd.DataFrame: ...
```

## backfill: 여러 partition을 한꺼번에

partition으로 나누면 "12월 1일부터 7일까지 모두 채워 줘" 같은 요청이 필요해진다. 여러 partition을 한꺼번에 materialize하는 것을 **backfill**이라고 한다.

### UI에서

1. **Catalog**에서 partition된 asset을 열면 partition 상태 막대가 보인다. 칸 하나가 partition 하나이고, materialize된 날은 색이 칠해진다.
2. asset을 선택하고 **Materialize**를 누르면 partition을 고르는 창이 뜬다. 날짜 범위를 고를 수 있다.
3. 범위를 고르고 실행하면 backfill이 시작된다. 진행 상황은 **Runs** 화면에서 backfill과 그 안의 run을 열어 본다.

Bronze, Silver, Gold를 함께 골라 backfill하면 Dagster가 날짜별로 의존성 순서를 지켜 실행한다.

### CLI에서

CLI로는 partition 하나씩 실행한다.

```bash
dg launch --assets 'key:"bronze/cd_measurements" or key:"bronze/defects"' --partition 2026-12-03
```

`dg launch`에는 `--partition-range 2026-12-01...2026-12-07` 옵션도 있다. 하지만 실습 환경에서 실행해 보면 "CLI로 partition 범위를 실행하려면 고른 asset이 모두 `BackfillPolicy.single_run()`이어야 한다"는 오류가 난다. single_run은 여러 partition을 run 하나에서 한꺼번에 처리하는 정책인데, 우리 asset은 partition마다 run 하나(기본값)를 쓰기 때문이다. 그래서 여러 날짜는 UI의 backfill로 실행한다.

## 동시에 쓰면 생기는 문제: 테이블별 concurrency pool

### 409 커밋 충돌

backfill을 하면 여러 partition이 **동시에** 실행된다. 12월 1일 run과 12월 2일 run이 같은 시각에 `bronze.cd_measurements` 테이블에 쓰려고 한다. 둘은 서로 다른 partition을 쓰지만, Iceberg 입장에서는 같은 테이블에 커밋하는 것이다.

4장에서 본 것처럼 Iceberg 커밋은 "내가 읽었던 metadata가 아직 최신이면 포인터를 바꾼다"는 방식이다. 두 run이 같은 metadata를 보고 동시에 커밋하면, 먼저 들어온 쪽만 성공하고 나중 쪽은 "그 사이에 테이블이 바뀌었다"는 충돌로 실패한다. REST 카탈로그는 이 충돌을 HTTP 409(Conflict)로 알려 준다. 실습 환경을 만들면서 실제로 backfill을 돌렸을 때 이 409 오류로 run이 실패했다.

### 해결: 테이블마다 pool 하나, 동시 실행 1

Dagster의 **concurrency pool**은 "이 pool에 속한 작업은 동시에 N개까지만 실행한다"는 제한이다. 테이블마다 pool을 하나씩 두고, pool당 동시 실행을 1로 묶으면 같은 테이블에 쓰는 작업은 차례대로 실행된다. 서로 다른 테이블에 쓰는 작업은 여전히 동시에 실행된다.

pool 이름은 `lib/lake.py`의 함수가 만든다.

```python
def lake_pool(*key: str) -> str:
    """Iceberg 테이블 하나에 해당하는 concurrency pool 이름.

    Iceberg는 같은 테이블에 두 작업이 동시에 커밋하면 한쪽이 충돌(409)로 실패한다.
    테이블마다 pool을 하나씩 두고 dagster.yaml에서 pool당 동시 실행을 1로 묶으면,
    backfill처럼 여러 파티션을 한꺼번에 돌려도 같은 테이블 쓰기는 차례대로 진행된다.
    """
    return "lake__" + "__".join(key)
```

`*key`는 인자를 몇 개든 받는 가변 인자다([0장](00-python-101.md)의 `*args` 참고). C#의 `params string[] key`, TS의 `...key: string[]`와 같다. `lake_pool("bronze", "cd_measurements")`는 `"lake__bronze__cd_measurements"`를 돌려준다.

asset마다 `pool=`로 지정한다.

```python
@dg.asset(
    key=["silver", "cd_measurements"],
    ins={
        "bronze_cd": dg.AssetIn(key=["bronze", "cd_measurements"]),
        "spec_limits": dg.AssetIn(key=["bronze", "mes_spec_limits"]),
    },
    pool=lake_pool("silver", "cd_measurements"),
    description="CD 측정값 정제: 결측 제거, 재측정(_rescan) 중복 제거, 스펙 한계와 합격 여부 추가",
    **SILVER,
)
```

pool은 공통 설정 딕셔너리에 넣지 않고 asset마다 따로 적는다. 테이블마다 이름이 달라야 하기 때문이다.

MES multi_asset은 조금 다르다.

```python
@dg.multi_asset(
    outs={f"mes_{t}": _bronze_out(t) for t in MES_TABLES},
    deps=[["source", "mes", t] for t in MES_TABLES],
    internal_asset_deps={f"mes_{t}": {dg.AssetKey(["source", "mes", t])} for t in MES_TABLES},
    pool=lake_pool("bronze", "mes"),
)
```

pool은 실행 단위(op)마다 걸린다. multi_asset은 함수 하나가 테이블 다섯 개를 쓰는 실행 단위 하나이므로 pool도 `lake__bronze__mes` 하나다. "테이블마다 pool 하나"라는 규칙의 예외인데, 이 함수가 동시에 두 번 실행되지만 않으면 다섯 테이블 모두 안전하다.

동시 실행 한도는 Dagster 인스턴스 설정 파일 `lab/docker/dagster/dagster.yaml`에 있다.

```yaml
concurrency:
  pools:
    default_limit: 1
```

`default_limit: 1`은 따로 한도를 정하지 않은 pool은 모두 동시에 하나만 실행한다는 뜻이다. 테이블 pool을 하나하나 설정하지 않아도 된다.

### pool은 미리 만들어 둔다

pool은 처음 쓰일 때 자동으로 생긴다. 그런데 backfill처럼 여러 run이 **동시에 처음** 같은 pool을 쓰면, Dagster 내부에서 같은 pool 행을 두 번 넣으려다 실패할 수 있다. 그래서 1장에서 실행한 `start.sh`가 `lab/scripts/init_pools.sh`로 코스에서 쓰는 pool 8개를 미리 만들어 두었다. 스크립트 안에서는 pool마다 `dagster instance concurrency set <pool> 1`을 실행한다. 새 테이블을 추가하면 이 목록에도 pool 이름을 추가해야 한다.

```mermaid
flowchart LR
    subgraph BF["backfill 12-01 ~ 12-03"]
        R1["run 12-01"]
        R2["run 12-02"]
        R3["run 12-03"]
    end
    R1 --> P["pool lake__bronze__cd_measurements (한도 1)"]
    R2 --> P
    R3 --> P
    P -->|"한 번에 하나씩 커밋"| T["bronze.cd_measurements"]
```

pool에 막혀 기다리는 step은 run 화면에서 대기 상태로 보인다. pool 목록과 한도는 **Deployment > Concurrency** 탭에서 볼 수 있다. 11장에서 운영 배포를 다룰 때 run 단위 동시성과 함께 다시 본다.

## 정적 partition과 다차원 partition

> 이 절은 개념과 코드 예시만 다룬다. 실습에서는 다루지 않음. 우리 실습은 `DailyPartitionsDefinition`만 쓴다.

### 정적 partition

날짜가 아닌 고정된 목록으로 나눌 수도 있다. 예를 들어 장비별로 나누려면 `StaticPartitionsDefinition`을 쓴다.

<!-- illustrative -->
```python
tool_partitions = dg.StaticPartitionsDefinition(["CDSEM-01", "CDSEM-02", "INSP-01", "INSP-02"])


@dg.asset(
    key=["bronze", "tool_status"],
    partitions_def=tool_partitions,
    metadata={"partition_expr": "tool"},
)
def bronze_tool_status(context: dg.AssetExecutionContext) -> pd.DataFrame:
    tool = context.partition_key  # "CDSEM-01" 같은 장비 이름
    ...
```

장비가 자주 늘고 줄면 목록을 코드에 적어 두기 어렵다. 그럴 때는 실행 중에 partition을 추가할 수 있는 `DynamicPartitionsDefinition`도 있다.

### 다차원 partition: 날짜 × 장비

날짜와 장비를 함께 기준으로 나누면, "12월 3일의 CDSEM-02만 다시 적재" 같은 일을 할 수 있다. `MultiPartitionsDefinition`에 차원 두 개를 준다. `dagster-iceberg`에서는 `partition_expr`를 차원별 컬럼을 적은 딕셔너리로 준다.

<!-- illustrative -->
```python
date_tool_partitions = dg.MultiPartitionsDefinition({
    "date": dg.DailyPartitionsDefinition(start_date="2026-12-01"),
    "tool": dg.StaticPartitionsDefinition(["CDSEM-01", "CDSEM-02"]),
})


@dg.asset(
    key=["bronze", "cd_by_tool"],
    partitions_def=date_tool_partitions,
    metadata={"partition_expr": {"date": "drop_date", "tool": "tool"}},
)
def bronze_cd_by_tool(context: dg.AssetExecutionContext, drop_zone: DropZone) -> pd.DataFrame:
    keys = context.partition_key.keys_by_dimension  # {"date": "2026-12-03", "tool": "CDSEM-02"}
    ...
```

편해 보이지만 partition 개수가 날짜 수 × 장비 수로 늘어난다. 장비 40대를 1년 돌리면 partition이 14,600개가 된다. UI의 상태 막대가 2차원 격자로 바뀌고, backfill할 때 run 수도 그만큼 늘어난다. 우리 현장에서 "장비 하나만 다시 적재"가 정말 자주 필요한지 먼저 따져 보고 고르는 것이 좋다. 날짜 partition 하나만으로도 하루치 전체를 다시 돌리면 해결되는 경우가 많다.

## 정리

- partition은 asset을 조각으로 나눠 조각마다 materialize하고 상태를 추적하게 한다. 우리는 `DailyPartitionsDefinition(start_date="2026-12-01", end_offset=1)`로 drop 날짜별로 나눈다.
- asset 안에서는 `context.partition_key`로 처리할 날짜를 받아 그날 파일만 읽는다. partition은 측정 시각이 아니라 도착한 날 기준이라, 파일 하나가 정확히 한 partition에 속한다.
- `partition_expr` 메타데이터를 주면 `dagster-iceberg`가 그 partition만 덮어쓴다. 같은 날을 다시 돌려도 결과가 같다(멱등).
- 파티션 스펙이 바뀌면 테이블에 쓸 수 없으므로 `reset_lake.py`로 레이크를 비운다.
- 같은 partition 정의끼리는 같은 날짜로 연결된다. partition 없는 MES 테이블은 모든 날짜 partition이 전체를 읽는다.
- backfill은 여러 partition을 한꺼번에 실행한다. 같은 Iceberg 테이블에 동시에 커밋하면 409 충돌이 나므로, 테이블마다 pool(`lake__<ns>__<table>`)을 두고 `dagster.yaml`에서 한도를 1로 묶는다.
- 정적 partition과 다차원 partition도 있지만, partition 수가 빠르게 늘어난다는 점을 따져 보고 쓴다.

## 더 읽을거리

- Dagster 문서: [Partitioning assets](https://dagster.io/docs/guides/build/partitions-and-backfills/partitioning-assets)
- Dagster 문서: [Defining dependencies between partitioned assets](https://dagster.io/docs/guides/build/partitions-and-backfills/defining-dependencies-between-partitioned-assets)
- Dagster 문서: [Backfilling data](https://dagster.io/docs/guides/build/partitions-and-backfills/backfilling-data)
- Dagster 문서: [Managing concurrency](https://dagster.io/docs/guides/operate/managing-concurrency)
- Dagster 문서: [Iceberg 사용법](https://dagster.io/docs/integrations/libraries/iceberg/usage) (partition_expr, 다차원 partition)
- Dagster University: [Dagster Essentials](https://courses.dagster.io/courses/dagster-essentials) — Partitions와 backfill 레슨

## Lab

[7장 Lab: 날짜별 partition과 backfill](../lab/exercises/ch07/README.md)
