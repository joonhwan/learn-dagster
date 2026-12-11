# 4장. IO Manager와 Iceberg: Bronze

> asset 코드는 그대로 두고 저장하는 곳만 바꾼다. IO manager를 Iceberg로 바꾸면 `return df` 한 줄이 레이크하우스 테이블에 쓰는 동작이 된다. 측정 파일과 MES 데이터를 원본 그대로 담는 Bronze 레이어를 만들고, DuckDB로 SQL 조회까지 해 본다.

## 이 장에서 배우는 것

- IO manager가 하는 일: asset 코드에서 "어디에 저장하나"를 떼어 내는 방법
- Iceberg의 기본 개념: 테이블 포맷, 카탈로그, 메타데이터와 스냅샷, warehouse
- REST 카탈로그를 쓰는 이유와 실습 스택(RustFS, Lakekeeper, Postgres)의 구성
- `dagster-iceberg`의 `PandasIcebergIOManager`를 등록하고, asset key로 테이블 위치를 정하는 방법
- Bronze 레이어의 원칙(원본 그대로 + 적재 정보 컬럼)과 DuckDB로 결과를 조회하는 방법

## 3장까지는 어디에 저장했나

2장에서 asset이 돌려준 값은 IO manager가 저장한다고 했다. 3장까지는 따로 지정하지 않았으니 Dagster의 기본 IO manager가 일했다. 기본 IO manager는 값을 pickle 파일로 만들어 컨테이너 안의 `/opt/dagster/storage/storage/<asset key>`에 둔다.

pickle은 공부할 때는 편하지만 실무에서 쓰기에는 한계가 뚜렷하다.

- **Python만 읽을 수 있다.** 같은 데이터를 BI 도구나 SQL로 보고 싶어도 열 방법이 없다.
- **표의 모양을 모른다.** 파일 안에 무엇이 들었는지는 열어 봐야 안다. 컬럼, 타입, 행 수를 밖에서 알 수 없다.
- **이력이 없다.** 다시 materialize하면 파일을 덮어쓴다. 어제 값으로 돌아갈 방법이 없다.
- **로컬 디스크에 묶여 있다.** 컨테이너가 바뀌면 데이터도 사라진다.

우리 팀이 실제로 만들 것은 장비 파일과 MES 데이터를 모아 두는 **레이크하우스**다. 그래서 이 장에서는 저장 위치를 Iceberg 테이블로 바꾼다. 중요한 점은 asset 코드의 모양이 거의 바뀌지 않는다는 것이다. 바뀌는 쪽은 IO manager다.

## IO manager: "무엇"과 "어디"를 나누기

IO manager는 두 가지 일을 맡는다.

1. **저장(handle_output)**: asset 함수가 `return`한 값을 받아서 어딘가에 쓴다.
2. **읽기(load_input)**: 하류 asset이 이 asset을 인자로 받을 때, 저장해 둔 값을 읽어서 넘겨준다.

<!-- illustrative -->
```python
import dagster as dg


class MyIOManager(dg.ConfigurableIOManager):
    def handle_output(self, context: dg.OutputContext, obj) -> None:
        ...  # obj(asset이 돌려준 값)를 context.asset_key에 맞는 위치에 저장

    def load_input(self, context: dg.InputContext):
        ...  # context.asset_key에 해당하는 값을 읽어서 돌려준다
```

위 코드는 모양만 보여 주려는 예시다. 우리는 IO manager를 직접 만들지 않고 `dagster-iceberg` 패키지가 제공하는 것을 쓴다. 그래도 이 두 메서드를 머릿속에 두면 IO manager가 무엇인지 분명해진다. asset 함수는 DataFrame을 만들어서 돌려주기만 하고, 그 DataFrame이 Parquet 파일이 되든 Iceberg 테이블이 되든 상관하지 않는다.

C# 개발자라면 Repository 패턴을 떠올리면 된다. 서비스 코드는 `repository.Save(order)`만 부르고, 그 뒤에 SQL Server가 있는지 파일이 있는지는 Repository 구현이 정한다. Dagster에서는 그 Repository 역할을 IO manager가 하고, 연결은 DI처럼 resource 이름(`io_manager`)으로 한다.

```mermaid
sequenceDiagram
    participant D as Dagster
    participant A as asset 함수
    participant IO as IO manager
    participant L as Iceberg 테이블
    D->>A: 실행
    A-->>D: return DataFrame
    D->>IO: handle_output(DataFrame)
    IO->>L: 테이블에 쓰기(커밋)
    Note over D,L: 하류 asset을 실행할 때
    D->>IO: load_input()
    IO->>L: 테이블 읽기
    IO-->>D: DataFrame
```

이렇게 나눠 두면 좋은 점이 세 가지다.

- **저장소를 바꿔도 asset 코드를 고치지 않는다.** 이 장에서 바로 경험한다.
- **테스트가 쉽다.** 채점 테스트는 같은 IO manager에 임시 SQLite 카탈로그를 연결해서 돌린다. 학생이 실습하는 레이크하우스는 건드리지 않는다.
- **asset 함수가 얇아진다.** 연결 문자열, 버킷 이름, 커밋 처리 같은 코드가 asset 함수 안에 섞이지 않는다.

## Iceberg 기초

### 파일 포맷과 테이블 포맷

Parquet은 **파일 포맷**이다. 표 하나를 컬럼 단위로 압축해서 파일 하나에 담는다. 분석에 쓰기에는 아주 좋지만, 파일이 여러 개 모이면 곤란한 질문이 생긴다. "지금 이 테이블에 속한 파일은 어느 것들인가?", "누가 쓰는 도중에 읽으면 반쯤 쓴 파일이 보이지 않나?", "컬럼 하나를 추가하면 옛날 파일은 어떻게 하나?"

Apache Iceberg는 이런 질문에 답하는 **테이블 포맷**이다. 데이터는 여전히 Parquet 파일에 있고, Iceberg는 그 위에 "어떤 파일들이 이 테이블의 현재 상태인가"를 적은 메타데이터를 둔다. 그래서 오브젝트 스토리지(S3)에 흩어진 파일 묶음을 데이터베이스 테이블처럼 다룰 수 있다.

### git에 빗대어 보기

개발자에게는 git에 빗대는 것이 가장 이해하기 쉽다.

| git | Iceberg | 하는 일 |
|---|---|---|
| blob | 데이터 파일(Parquet) | 실제 값 |
| tree, commit | 매니페스트, 스냅샷 | "이 시점의 테이블은 이 파일들로 이루어진다" |
| `HEAD`가 가리키는 커밋 | 현재 metadata 파일 | 테이블의 최신 상태 |
| refs를 관리하는 서버 | **카탈로그** | 테이블 이름 → 현재 metadata 파일 위치 |
| `git log` | 스냅샷 이력 | 과거 상태로 돌아가 읽기(time travel) |

테이블에 데이터를 쓰면 새 데이터 파일과 새 스냅샷이 생기고, 마지막에 카탈로그가 "이 테이블의 현재 metadata는 이제 이 파일이다"라고 포인터를 바꾼다. 이 포인터 교체가 원자적(atomic)으로 일어나기 때문에, 읽는 쪽은 항상 완성된 스냅샷만 본다. 쓰다 만 상태는 보이지 않는다.

```mermaid
flowchart TB
    C["카탈로그: bronze.cd_measurements"] --> M["metadata 파일 (현재)"]
    M --> S1["스냅샷 1"]
    M --> S2["스냅샷 2 (현재)"]
    S2 --> ML["매니페스트 목록"]
    ML --> MF["매니페스트"]
    MF --> P1["data 파일 1 (Parquet)"]
    MF --> P2["data 파일 2 (Parquet)"]
```

용어를 정리해 두자.

- **warehouse**: Iceberg 테이블들이 실제로 저장되는 곳. 실습에서는 S3 호환 스토리지의 `warehouse` 버킷이다.
- **namespace**: 테이블을 묶는 단위. 데이터베이스의 스키마와 같다. 우리는 `bronze`, `silver`, `gold` 세 개를 쓴다.
- **카탈로그**: namespace와 테이블 목록, 그리고 각 테이블의 현재 metadata 위치를 관리하는 서비스.
- **스냅샷**: 테이블에 커밋할 때마다 생기는 "그 시점의 테이블 상태".

### 왜 REST 카탈로그인가

카탈로그에는 여러 종류가 있다. Hive Metastore, AWS Glue, 관계형 DB에 저장하는 SQL 카탈로그, 그리고 HTTP API로 통신하는 **REST 카탈로그**다.

REST 카탈로그는 Iceberg 프로젝트가 정한 표준 HTTP API다. 이 API만 지키면 카탈로그 서버가 무엇으로 만들어졌든 Spark, Trino, DuckDB, PyIceberg 같은 엔진이 모두 같은 방식으로 붙는다. 우리 실습에서도 Dagster(PyIceberg)가 쓰고 DuckDB가 읽는데, 둘 다 같은 REST 주소 하나만 알면 된다. 커밋할 때 "내가 본 버전이 아직 최신인가"를 확인하는 일도 카탈로그 서버가 맡는다. 이 확인 덕분에 두 작업이 같은 테이블에 동시에 써도 테이블이 깨지지 않는다(대신 한쪽이 실패한다. 7장에서 다시 다룬다).

## 실습 스택: RustFS, Lakekeeper, Postgres

1장에서 띄운 컨테이너 중 레이크하우스를 이루는 것은 다음과 같다.

| 서비스 | 역할 | 주소 |
|---|---|---|
| `rustfs` | S3 호환 오브젝트 스토리지. Parquet 파일과 metadata 파일이 여기 저장된다 | API 9000, 콘솔 http://localhost:9001 |
| `iceberg-rest` | Iceberg REST 카탈로그(Lakekeeper v0.15.3) | http://iceberg-rest:8181/catalog (호스트에서는 8181) |
| `postgres` | Lakekeeper가 카탈로그 정보(테이블 목록, metadata 위치)를 저장하는 DB. MES DB와 Dagster 실행 기록도 같은 서버의 다른 DB에 있다 | 5432 |
| `s3-init`, `catalog-init` | 버킷을 만들고, Lakekeeper에 warehouse를 등록하고 끝나는 보조 컨테이너 | — |

```mermaid
flowchart LR
    subgraph DG["dagster 컨테이너"]
        A["asset 함수"] --> IO["PandasIcebergIOManager"]
        Q["lake_sql.py (DuckDB)"]
    end
    IO -->|"REST API: 테이블 찾기, 커밋"| K["Lakekeeper (iceberg-rest)"]
    Q -->|"REST API"| K
    K --> PG["Postgres (lakekeeper DB)"]
    IO -->|"S3 API: Parquet 쓰기"| S["RustFS (warehouse 버킷)"]
    Q -->|"S3 API: Parquet 읽기"| S
```

그림에서 두 갈래를 구분해 보자. **카탈로그와는 메타데이터만** 주고받고, **실제 데이터 파일은 S3로 직접** 읽고 쓴다. 카탈로그가 데이터를 중계하지 않기 때문에 데이터가 커져도 카탈로그가 병목이 되지 않는다.

### 설계 문서와 다른 두 가지

처음 설계에서는 오브젝트 스토리지로 MinIO, 카탈로그로 Iceberg 프로젝트가 테스트에 쓰라고 만든 이미지(iceberg-rest-fixture)를 쓰려고 했다. 실습 환경을 만들면서 두 가지를 바꿨다.

- **MinIO → RustFS**: MinIO의 공식 커뮤니티 Docker 이미지를 더 이상 받을 수 없게 되어, S3 호환인 RustFS를 쓴다. 우리 코드는 S3 API만 쓰므로 MinIO나 AWS S3로 바꿔도 접속 정보만 바꾸면 그대로 동작한다.
- **iceberg-rest-fixture → Lakekeeper**: fixture 이미지는 카탈로그 정보를 SQLite에 저장한다. 여러 run이 같은 시각에 커밋하면 SQLite가 잠금 오류(`SQLITE_BUSY`)를 내서 materialize가 실패했다. 그래서 Postgres에 저장하는 실무형 REST 카탈로그인 Lakekeeper로 바꿨다.

Lakekeeper는 처음 띄울 때 한 번 초기화(bootstrap)하고 warehouse를 등록해야 한다. `catalog-init` 컨테이너가 `lab/docker/lakekeeper/bootstrap.sh`를 실행해서 이 일을 한다. 핵심은 warehouse 등록 부분이다.

```bash
curl -s -X POST "$CAT/management/v1/warehouse" \
  -H "Content-Type: application/json" \
  -d '{
    "warehouse-name": "fablab",
    "storage-profile": {
      "type": "s3",
      "bucket": "warehouse",
      "key-prefix": "lake",
      "endpoint": "http://rustfs:9000",
```

`fablab`이라는 이름의 warehouse를 만들고, 그 데이터는 RustFS의 `warehouse` 버킷 아래 `lake/` 경로에 두라고 등록한다. Dagster와 DuckDB는 이 warehouse 이름(`fablab`)으로 카탈로그에 접속한다.

### namespace는 미리 만들어 둔다

`dagster-iceberg` IO manager는 테이블은 처음 쓸 때 만들어 주지만 namespace는 만들어 주지 않는다. 그래서 1장에서 실행한 `start.sh`가 `lab/scripts/init_lake.py`로 `bronze`, `silver`, `gold` namespace를 미리 만들어 두었다.

```python
catalog = load_catalog("lake", **props)
for ns in ("bronze", "silver", "gold"):
    catalog.create_namespace_if_not_exists(ns)
print("namespace 준비 완료:", [".".join(n) for n in catalog.list_namespaces()])
```

실무에서도 namespace는 데이터 플랫폼 쪽에서 권한과 함께 미리 준비해 두는 경우가 많다. 파이프라인 코드가 아무 namespace나 만들 수 있으면 관리가 어려워지기 때문이다.

## lib/lake.py: 카탈로그 연결과 IO manager

이 장의 정답 코드는 `lab/solutions/ch04/`에 있다. 새로 생긴 파일 중 하나가 `src/fablab/lib/lake.py`다. 레이크하우스 연결 설정을 Dagster 정의와 떼어서 여기 모아 두었다.

### 카탈로그 접속 정보

```python
def catalog_properties_from_env() -> dict[str, str]:
    """환경 변수로 Iceberg 카탈로그 접속 정보를 만든다.

    - FABLAB_CATALOG_URI가 http로 시작하면 REST 카탈로그(실습 환경)
    - 그 밖에는 SQL 카탈로그(테스트에서 쓰는 임시 SQLite)
    """
    uri = os.environ["FABLAB_CATALOG_URI"]
    if uri.startswith("http"):
        return {
            "type": "rest",
            "uri": uri,
            "warehouse": os.environ["FABLAB_WAREHOUSE"],
            "s3.endpoint": os.environ["FABLAB_S3_ENDPOINT"],
            "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
            "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "s3.region": os.environ.get("AWS_REGION", "us-east-1"),
            "s3.path-style-access": "true",
        }
    return {"type": "sql", "uri": uri, "warehouse": os.environ["FABLAB_WAREHOUSE"]}
```

PyIceberg는 카탈로그 접속 정보를 문자열 딕셔너리로 받는다. 값은 모두 compose 파일이 컨테이너에 넣어 준 환경 변수에서 온다(`FABLAB_CATALOG_URI=http://iceberg-rest:8181/catalog`, `FABLAB_WAREHOUSE=fablab`, `FABLAB_S3_ENDPOINT=http://rustfs:9000` 등).

- `s3.path-style-access`: 버킷 이름을 도메인이 아니라 경로에 넣는 방식(`http://rustfs:9000/warehouse/...`)으로 접속하라는 뜻이다. RustFS나 MinIO 같은 자체 호스팅 S3에서는 보통 이 방식을 쓴다.
- 마지막 줄의 SQL 카탈로그는 채점 테스트를 위한 분기다. 테스트는 `FABLAB_CATALOG_URI`를 `sqlite:///...`로 바꿔서 임시 폴더에 SQLite 카탈로그를 만들어 쓴다. 같은 코드가 환경 변수만 바뀌어 다른 카탈로그에 붙는 셈이다.

`os.environ["X"]`는 C#의 `Environment.GetEnvironmentVariable("X")`와 비슷하지만, 값이 없으면 `null`을 주지 않고 `KeyError` 예외를 낸다. 설정이 빠졌을 때 조용히 넘어가지 않고 바로 실패하게 하려고 일부러 이렇게 썼다. 기본값이 있어도 되는 `AWS_REGION`만 `.get(..., 기본값)`으로 읽는다.

3장에서는 resource 설정에 `dg.EnvVar`를 썼는데 여기서는 왜 `os.environ`을 직접 읽을까? 카탈로그 접속 정보는 딕셔너리 하나로 묶여서 IO manager에 들어가고, 테스트와 실습 환경을 분기하는 로직도 있어서 평범한 함수로 두는 편이 단순했다. 대신 이 함수 한 곳에서만 환경 변수를 읽도록 모아 두었다.

### IO manager 만들기

```python
def make_iceberg_io_manager(properties: dict[str, str]) -> PandasIcebergIOManager:
    """asset이 돌려준 DataFrame을 Iceberg 테이블로 저장하는 IO manager.

    asset key가 ["bronze", "cd_measurements"]면 bronze namespace의 cd_measurements 테이블이 된다.
    namespace를 여기서 지정하면 key prefix보다 우선하므로 일부러 비워 둔다.
    """
    return PandasIcebergIOManager(
        name="lake",
        config=IcebergCatalogConfig(properties=properties),
    )
```

`PandasIcebergIOManager`는 asset이 돌려준 pandas DataFrame을 Iceberg 테이블에 쓰고, 하류 asset에는 테이블을 읽어 DataFrame으로 넘겨준다. `name="lake"`는 카탈로그에 붙이는 이름이다.

여기서 가장 중요한 결정은 **namespace를 지정하지 않은 것**이다. IO manager에 `namespace="bronze"`처럼 고정값을 주면 모든 asset이 그 namespace로 들어간다. 우리는 Bronze, Silver, Gold를 서로 다른 namespace에 두고 싶으므로 namespace를 비워 두고, asset key의 앞부분(prefix)이 namespace를 정하게 했다.

| asset key | Iceberg 테이블 |
|---|---|
| `["bronze", "cd_measurements"]` | `bronze.cd_measurements` |
| `["bronze", "mes_lots"]` | `bronze.mes_lots` |
| `["silver", "cd_measurements"]` (5장) | `silver.cd_measurements` |

이렇게 하면 Dagster의 asset key와 Iceberg의 테이블 이름이 같은 체계를 따른다. UI에서 `bronze/cd_measurements`를 보면 SQL에서 `bronze.cd_measurements`를 조회하면 된다는 것을 바로 알 수 있다.

### resource로 등록하기

IO manager도 resource다. 3장의 `resources()` 함수에 한 줄을 추가한다.

```python
@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(
        resources={
            "mes": MesDatabase(
                host=dg.EnvVar("MES_HOST"),
                port=dg.EnvVar.int("MES_PORT"),
                dbname=dg.EnvVar("MES_DB"),
                user=dg.EnvVar("MES_USER"),
                password=dg.EnvVar("MES_PASSWORD"),
            ),
            "drop_zone": DropZone(root=dg.EnvVar("FABLAB_DROP_DIR")),
            "io_manager": make_iceberg_io_manager(catalog_properties_from_env()),
        }
    )
```

`io_manager`라는 이름은 특별하다. Dagster는 asset마다 따로 지정하지 않으면 이 이름의 resource를 IO manager로 쓴다. 그래서 이 한 줄로 프로젝트의 모든 asset이 Iceberg에 저장된다. asset마다 다른 IO manager를 쓰고 싶으면 `@dg.asset(io_manager_key="...")`로 고를 수 있지만, 우리 코스에서는 모두 Iceberg에 둔다.

## Bronze 레이어

### Bronze의 원칙

5장에서 레이어를 자세히 나누지만, 이 장에서 만드는 Bronze의 원칙은 미리 정해 두자.

1. **원본 그대로 담는다.** 값을 고치거나, 행을 지우거나, 다른 표와 조인하지 않는다. 결측값도 중복 파일도 그대로 둔다.
2. **적재 정보 컬럼을 덧붙인다.** 원본에 없던 정보 중 "언제, 어디서 왔나"만 붙인다.
   - `source_file`: 이 행이 나온 원본 파일 경로. 파서가 붙인다.
   - `drop_date`: 파일이 떨어진 drop 폴더의 날짜(`<종류>/<장비>/<YYYY-MM-DD>/<파일>`).
   - `ingested_at`: 레이크하우스에 적재한 시각.
3. **파일이 없어도 스키마는 지킨다.** 읽을 파일이 하나도 없으면 행은 없지만 컬럼과 타입은 갖춘 빈 표를 쓴다.

원본을 그대로 두는 이유는 나중에 정제 규칙이 바뀌어도 다시 계산할 수 있게 하려는 것이다. Silver에서 "결측은 지운다"는 규칙을 "결측은 보간한다"로 바꾸고 싶어질 때, Bronze에 원본이 남아 있으면 장비 파일을 다시 모으지 않아도 된다. 적재 정보 컬럼은 6장에서 "이 이상한 값이 어느 파일에서 왔나"를 추적할 때 결정적인 단서가 된다.

### 측정 파일 Bronze

3장의 `defs/measurements.py`는 이 장에서 지운다. 그 자리에 `defs/bronze/` 폴더를 만들고 측정 파일과 MES를 나눠 담는다. `defs/` 아래에 하위 폴더를 만들어도 `load_from_defs_folder`가 모두 찾아 준다. 폴더에는 빈 `__init__.py`를 하나 둔다([0장](00-python-101.md)에서 본 패키지 표시).

`defs/bronze/measurements.py`의 위쪽이다.

```python
BRONZE = dict(
    kinds={"iceberg", "pandas"},
)


def load_drop_files(files: list[Path], parse: Callable[[Path], pd.DataFrame],
                    empty: Callable[[], pd.DataFrame]) -> pd.DataFrame:
    """파일들을 읽어 표 하나로 합치고, 적재 정보(drop_date, ingested_at) 컬럼을 붙인다.

    drop_date는 파일이 떨어진 폴더의 날짜(<종류>/<장비>/<YYYY-MM-DD>/<파일>)다.
    """
    frames = []
    for path in files:
        df = parse(path)
        df["drop_date"] = pd.Timestamp(path.parent.name)
        frames.append(df)
    df = pd.concat(frames, ignore_index=True) if frames else empty()
    df["drop_date"] = df.get("drop_date", pd.Series(index=df.index, dtype="datetime64[us]")).astype("datetime64[us]")
    df["ingested_at"] = pd.Series(pd.Timestamp.now().floor("s"), index=df.index, dtype="datetime64[us]")
    return df
```

- `BRONZE = dict(kinds=...)`: Bronze asset들이 함께 쓸 데코레이터 인자를 딕셔너리에 모아 둔다. 지금은 하나뿐이지만 5~7장에서 그룹, 파티션, owner가 계속 늘어난다.
- `Callable[[Path], pd.DataFrame]`: "Path를 받아 DataFrame을 돌려주는 함수"라는 타입 힌트다. C#의 `Func<Path, DataFrame>`, TS의 `(p: Path) => DataFrame`과 같다. CD 파일과 결함 파일은 파서만 다르고 나머지 처리가 같아서, 파서 함수를 인자로 받게 했다.
- `pd.Timestamp(path.parent.name)`: 파일 경로의 부모 폴더 이름(`2026-12-01`)을 날짜로 바꾼다.
- `... if frames else empty()`: 0장의 조건식이다. C#의 `frames.Any() ? Concat(frames) : Empty()`와 같다. 파일이 하나도 없으면 `empty_cd_frame()` 같은 함수로 빈 표를 만든다.
- `df.get("drop_date", ...)`: 빈 표에는 `drop_date` 컬럼이 없으므로, 없으면 빈 날짜 컬럼을 대신 쓴다.

타입을 `datetime64[us]`(마이크로초)로 맞추는 이유가 있다. pandas는 날짜를 기본으로 나노초 단위로 다루는데, Iceberg(v2)의 timestamp는 마이크로초 단위다. 미리 맞춰 두면 쓸 때 정밀도 문제로 오류가 나지 않는다. `ingested_at`을 초 단위로 자른(`floor("s")`) 것은 사람이 읽기 좋게 하려는 것이다.

빈 표를 만드는 함수는 처음부터 `lib/parsers.py`에 들어 있었다.

```python
def empty_cd_frame() -> pd.DataFrame:
    """행은 없지만 컬럼과 타입은 갖춘 CD 표. 파일이 없는 날에도 같은 스키마를 쓰려고 둔다."""
    return pd.DataFrame({c: pd.Series(dtype=t) for c, t in _CD_DTYPES.items()})
```

Iceberg 테이블은 스키마가 정해진 테이블이다. 파일이 없는 날 컬럼도 없는 빈 DataFrame을 쓰면 스키마가 어긋나서 실패한다. 이 장에서는 drop 폴더 전체를 읽으니 빈 표가 나올 일이 거의 없지만, 7장에서 날짜별로 나눠 읽기 시작하면 파일이 없는 날이 실제로 생긴다.

이제 asset이다.

```python
@dg.asset(
    key=["bronze", "cd_measurements"],
    description="CD-SEM 계측 파일을 원본 그대로 적재한 Bronze 테이블",
    **BRONZE,
)
def bronze_cd_measurements(context: dg.AssetExecutionContext, drop_zone: DropZone) -> pd.DataFrame:
    files = drop_zone.all_files("cdsem")
    df = load_drop_files(files, parse_cd_file, empty_cd_frame)
    context.log.info(f"파일 {len(files)}개, {len(df)}행")
    return df
```

- `key=["bronze", "cd_measurements"]`: 2장에서는 함수 이름이 곧 asset key였다. `key=`를 주면 함수 이름과 상관없이 key를 정할 수 있다. 목록으로 주면 여러 단계의 key가 되고, UI에서는 `bronze/cd_measurements`로 보인다. 함수 이름을 `bronze_cd_measurements`로 둔 것은 파이썬 모듈 안에서 이름이 겹치지 않게 하려는 것뿐이다.
- `**BRONZE`: 딕셔너리를 펼쳐서 키워드 인자로 넘긴다. `**BRONZE`는 `kinds={"iceberg", "pandas"}`를 직접 쓴 것과 같다. TS의 객체 spread(`{...BRONZE}`)와 비슷하다(0장의 `**kwargs` 절 참고).
- `kinds`: UI에서 asset 옆에 보이는 아이콘이다. 이 asset이 Iceberg 테이블이고 pandas로 만든다는 것을 그래프만 보고 알 수 있다.
- `context.log.info(...)`: run 로그에 메시지를 남긴다. 첫 번째 인자 `context`는 상류 asset이 아니라, Dagster가 이번 실행의 정보(로그, run ID, 나중에 배울 partition 등)를 담아 넣어 주는 자리다.
- `drop_zone: DropZone`: 3장의 resource다.

마지막 `return df`는 2장의 `cd_files`와 똑같은 모양이다. 달라진 것은 이 값을 받는 IO manager뿐이다. 이 DataFrame은 이제 `bronze.cd_measurements` Iceberg 테이블이 된다. 테이블이 없으면 IO manager가 DataFrame의 컬럼과 타입을 보고 새로 만든다.

결함 Bronze도 같은 모양이다.

```python
@dg.asset(
    key=["bronze", "defects"],
    description="결함 검사 파일을 원본 그대로 적재한 Bronze 테이블",
    **BRONZE,
)
def bronze_defects(context: dg.AssetExecutionContext, drop_zone: DropZone) -> pd.DataFrame:
    files = drop_zone.all_files("inspection")
    df = load_drop_files(files, parse_klarf_file, empty_klarf_frame)
    return df
```

### MES Bronze

`defs/bronze/mes.py`에는 MES의 `lots` 테이블을 그대로 복사하는 asset 하나를 둔다. 5장에서 MES 테이블 다섯 개로 늘린다.

```python
@dg.asset(
    key=["bronze", "mes_lots"],
    description="MES lots 테이블의 Bronze 사본",
    kinds={"iceberg", "pandas"},
)
def bronze_mes_lots(context: dg.AssetExecutionContext, mes: MesDatabase) -> pd.DataFrame:
    df = mes.query("SELECT * FROM lots")
    context.log.info(f"lots: {len(df)}행")
    return df
```

3장의 `mes_lots`는 필요한 컬럼만 골라 읽었다(`SELECT lot_id, product, recipe_id`). Bronze에서는 `SELECT *`로 바꿨다. 지금 당장 쓰지 않는 컬럼(`start_at`)도 원본 그대로 남겨 두는 것이 Bronze의 원칙이기 때문이다.

### 바뀐 그래프

3장의 asset(`cd_files`, `cd_measurements`, `defects`, `mes_lots`, `wafer_overview`)은 모두 사라지고, 서로 연결되지 않은 Bronze asset 세 개만 남는다.

```mermaid
flowchart LR
    DZ["drop 폴더 (DropZone)"] -.-> B1["bronze/cd_measurements"]
    DZ -.-> B2["bronze/defects"]
    MES["MES DB (MesDatabase)"] -.-> B3["bronze/mes_lots"]
```

점선은 asset 사이의 의존성이 아니라 resource를 쓴다는 뜻이다. Dagster 그래프에는 아직 원천(drop 폴더, MES DB)이 보이지 않는다. 6장에서 원천을 external asset으로 등록해 그래프에 올린다. 웨이퍼별 요약 같은 계산은 5장에서 Silver와 Gold로 다시 만든다.

## DuckDB로 조회하기

Iceberg에 쓴 테이블은 Dagster 밖에서 SQL로 읽을 수 있다. 실습 환경에는 DuckDB로 레이크하우스를 조회하는 스크립트 `lab/scripts/lake_sql.py`가 있다. 핵심은 두 단계다.

```python
con.sql(f"""
    ATTACH '{os.environ["FABLAB_WAREHOUSE"]}' AS lake
    (TYPE iceberg, ENDPOINT '{os.environ["FABLAB_CATALOG_URI"]}', AUTHORIZATION_TYPE 'none')
""")
```

바로 위에서 S3 접속 정보(secret)를 등록하고, 여기서 REST 카탈로그를 `lake`라는 이름의 데이터베이스로 붙인다. 그래서 SQL에서는 `lake.<namespace>.<테이블>`로 부른다. Dagster와 DuckDB가 같은 카탈로그를 보고 있다는 점이 핵심이다. Dagster가 커밋한 최신 스냅샷을 DuckDB가 그대로 읽는다.

`lab` 폴더에서 PowerShell로 실행한다.

```powershell
# 인자 없이 실행하면 테이블 목록
docker compose exec dagster python /lab/scripts/lake_sql.py

# SQL 실행
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT count(*) FROM lake.bronze.cd_measurements"
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT drop_date, tool, count(*) AS n FROM lake.bronze.cd_measurements GROUP BY 1, 2 ORDER BY 1, 2"
```

기본 실습 데이터(7일 × 로트 3개 × 웨이퍼 5장 × 사이트 9곳)라면 `bronze.cd_measurements`는 945행이다.

## 스냅샷 살펴보기

Bronze asset을 한 번 더 materialize해 보자. 기본 write mode는 overwrite라서 테이블 내용은 새 결과로 바뀌고 행 수도 그대로다. 하지만 Iceberg 안에서는 이전 상태가 지워지지 않고 **새 스냅샷이 이력에 추가**된다. 테이블의 현재 포인터만 새 스냅샷으로 옮겨 간 것이다. 한 번 materialize할 때 스냅샷이 정확히 몇 개 생기는지는 IO manager가 커밋하는 방식에 따라 다르니, "이력이 늘어난다" 정도로 이해하면 된다.

스냅샷 이력은 PyIceberg로 볼 수 있다. 컨테이너 셸(`docker compose exec dagster bash`)에서 `python`을 실행하고 다음을 입력해 본다. 더 많은 기능은 [PyIceberg API 문서](https://py.iceberg.apache.org/api/)에 있다.

<!-- illustrative -->
```python
import sys
sys.path.insert(0, "/lab/scripts")
from init_lake import catalog          # init_lake.py가 만든 카탈로그 객체를 재사용한다

table = catalog.load_table("bronze.cd_measurements")
for entry in table.history():           # 스냅샷 이력 (snapshot_id, timestamp_ms)
    print(entry.snapshot_id, entry.timestamp_ms)
print(table.metadata_location)          # 현재 metadata 파일 위치 (S3 경로)
```

`table.history()`는 실습 환경의 스모크 테스트(`lab/scripts/smoke_iceberg.py`)에서도 스냅샷 수를 세는 데 쓴다.

파일 쪽에서도 확인할 수 있다. RustFS 콘솔(http://localhost:9001, `fabadmin` / `fabadmin123`)에 들어가 `warehouse` 버킷의 `lake/` 아래를 따라가면 테이블마다 `metadata/` 폴더(JSON, Avro 파일)와 `data/` 폴더(Parquet 파일)가 보인다. 중간 폴더 이름은 Lakekeeper가 정하므로 테이블 이름과 다를 수 있다. materialize를 반복하면 `metadata/` 안의 파일이 늘어나는 것을 볼 수 있다.

옛 스냅샷이 남아 있으면 과거 시점의 테이블을 읽는 time travel이 가능하다. 대신 저장 공간을 계속 차지하므로 운영에서는 오래된 스냅샷을 정리(expire)하는 작업을 주기적으로 돌린다. 이 코스에서는 다루지 않는다.

## 다른 IO manager들

`dagster-iceberg`에는 DataFrame 라이브러리별로 IO manager가 있다.

- **PyArrow** IO manager: Arrow 테이블을 주고받는다. 별도 추가 설치 없이 쓸 수 있는 기본형이다.
- **Pandas** IO manager: 우리가 쓰는 것. 팀원 모두에게 익숙한 pandas로 코드를 쓰려고 골랐다.
- **Polars** IO manager 등: 다른 DataFrame 라이브러리에 맞춘 IO manager도 있다. 큰 데이터를 빠르게 다루고 싶을 때 고려할 만하다.

어느 것을 쓰든 asset 함수는 "해당 라이브러리의 표를 돌려준다"는 점만 다르고 구조는 같다. 공식 문서의 [Iceberg 통합](https://dagster.io/docs/integrations/libraries/iceberg) 페이지에 목록이 있다.

## 정리

- IO manager는 asset이 돌려준 값을 저장하고, 하류 asset에 다시 읽어 넘겨준다. asset은 "무엇을", IO manager는 "어디에"를 맡는다.
- Iceberg는 Parquet 파일 묶음을 테이블처럼 다루게 해 주는 테이블 포맷이다. 카탈로그가 테이블의 현재 metadata를 가리키고, 쓸 때마다 스냅샷 이력이 쌓인다.
- REST 카탈로그는 표준 HTTP API라서 Dagster(PyIceberg)와 DuckDB가 같은 카탈로그를 함께 쓴다. 실습은 RustFS + Lakekeeper + Postgres 조합이다.
- `make_iceberg_io_manager`에 namespace를 주지 않았기 때문에 asset key의 prefix(`bronze`)가 namespace가 된다. namespace는 `init_lake.py`가 미리 만든다.
- Bronze는 원본 그대로 + `source_file`, `drop_date`, `ingested_at`. 파일이 없어도 스키마를 갖춘 빈 표를 쓴다.
- `lake_sql.py`로 SQL 조회, PyIceberg로 스냅샷 이력을 볼 수 있다.

## 더 읽을거리

- Dagster 문서: [I/O managers](https://dagster.io/docs/guides/build/io-managers)
- Dagster 문서: [Iceberg 통합](https://dagster.io/docs/integrations/libraries/iceberg), [Iceberg 사용법](https://dagster.io/docs/integrations/libraries/iceberg/usage)
- Apache Iceberg: [Table spec](https://iceberg.apache.org/spec/)
- Lakekeeper: [문서](https://docs.lakekeeper.io/)
- DuckDB: [Iceberg extension](https://duckdb.org/docs/stable/core_extensions/iceberg/overview)
- Dagster University: [Dagster & ETL](https://courses.dagster.io/courses/dagster-etl)

## Lab

[4장 Lab: Bronze 테이블을 Iceberg에 적재하기](../lab/exercises/ch04/README.md)
