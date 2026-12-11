# 3장. Resources와 Config

> 2장에서 asset 안에 직접 적었던 폴더 경로와 앞으로 필요한 DB 접속 정보를 resource로 빼낸다. 접속 정보는 환경 변수에서 읽고, 실행할 때마다 바뀌는 값(장비, 날짜)은 run config로 받는다. 그 결과 같은 코드가 개발 환경, 테스트, 운영에서 설정만 바꿔 돌아가게 된다.

## 이 장에서 배우는 것

- `dg.ConfigurableResource`로 외부 시스템 연결(MES DB, drop 폴더)을 클래스 하나로 만드는 방법
- `dg.EnvVar`로 접속 정보를 환경 변수에서 읽는 방법과, `os.environ`을 직접 읽으면 안 되는 이유
- `@dg.definitions` 함수로 resource를 등록하고, asset 인자로 주입받는 방법
- `dg.Config`로 실행할 때마다 값을 받는 방법(UI Launchpad, `dg launch --config-json`)
- 같은 코드를 환경마다 다른 설정으로 돌리는 방법

## 2장 코드의 불편한 점

2장의 asset은 측정 파일 폴더를 이렇게 찾았다.

<!-- illustrative -->
```python
def drop_dir() -> Path:
    # 3장에서 resource로 바꾸기 전까지는 환경 변수를 직접 읽는다.
    return Path(os.environ.get("FABLAB_DROP_DIR", "/lab/drop"))
```

동작은 하지만 파이프라인이 커지면 불편한 점이 드러난다.

- **바깥 세계와 연결되는 지점이 코드 곳곳에 흩어진다.** 이번 장에서 MES DB까지 붙이면 접속 정보(호스트, 포트, 사용자, 비밀번호)를 읽는 코드가 asset마다 생긴다.
- **UI에서 보이지 않는다.** 어떤 asset이 어떤 외부 시스템을 쓰는지 코드를 열어 봐야 안다.
- **테스트하기 어렵다.** 다른 폴더나 테스트 DB를 쓰게 하려면 환경 변수를 바꾸거나 코드를 고쳐야 한다. DB를 가짜로 바꾸기는 더 어렵다.
- **실행할 때 고를 수가 없다.** "오늘은 CDSEM-01 장비 파일만 다시 읽고 싶다" 같은 요청에 답하려면 코드를 고쳐야 한다.

Dagster는 이 문제를 두 가지 도구로 나눠 푼다. **resource**는 외부 시스템과의 연결이고, **config**는 실행할 때마다 바꿀 수 있는 값이다.

| | resource | run config |
|---|---|---|
| 무엇인가 | 외부 시스템 연결 (DB, 폴더, API 클라이언트) | 이번 실행에만 쓰는 선택값 |
| 언제 정해지나 | 배포 환경마다 한 번 (개발, 테스트, 운영) | run을 시작할 때마다 |
| 예 | MES DB 접속 정보, drop 폴더 위치 | 장비 `CDSEM-01`만, 날짜 `2026-12-02`만 |
| C#에 빗대면 | DI 컨테이너에 등록한 서비스 + `IOptions<T>` | 메서드 호출 인자, 명령행 옵션 |

## resource: 외부 시스템 연결을 클래스 하나로

### MES DB resource

이 장의 정답 코드(`lab/solutions/ch03/src/fablab/defs/resources.py`)를 위에서부터 읽어 보자. 먼저 MES DB(Postgres)에 연결하는 resource다.

```python
"""외부 시스템 연결(resource) 정의."""
from __future__ import annotations

from pathlib import Path

import dagster as dg
import pandas as pd
import psycopg


class MesDatabase(dg.ConfigurableResource):
    """가상 MES/측정 DB(Postgres)."""

    host: str
    port: int = 5432
    dbname: str
    user: str
    password: str

    def query(self, sql: str) -> pd.DataFrame:
        with psycopg.connect(host=self.host, port=self.port, dbname=self.dbname,
                             user=self.user, password=self.password) as conn:
            cur = conn.execute(sql)
            columns = [d.name for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=columns)
```

- `class MesDatabase(dg.ConfigurableResource)`: 괄호 안이 부모 클래스다. C#의 `class MesDatabase : ConfigurableResource`.
- `host: str`, `port: int = 5432`, ...: 이 resource가 필요로 하는 **설정값**이다. [0장](00-python-101.md#pydantic-타입을-검사하고-변환해-주는-모델)에서 본 대로 `dg.ConfigurableResource`는 pydantic 모델이라서, 필드를 타입과 함께 선언하기만 하면 생성자와 타입 검사가 자동으로 생긴다. `port`처럼 기본값이 있는 필드는 생략할 수 있다.
- `query`: 이 resource가 제공하는 **기능**이다. SQL을 실행해서 결과를 DataFrame으로 돌려준다. asset은 접속 정보를 몰라도 `mes.query("SELECT ...")`만 부르면 된다.
- `with psycopg.connect(...) as conn:`: [0장의 `with`](00-python-101.md#with-c의-using)다. 블록이 끝나면 DB 연결이 닫힌다. C#의 `using var conn = new NpgsqlConnection(...)`과 같다.
- `cur.description`: 결과 컬럼의 정보 목록이다. 컬럼 이름만 뽑아(`d.name`) DataFrame의 컬럼 이름으로 쓴다.

C# 개발자라면 "설정 클래스(`MesOptions`)와 그 설정을 쓰는 서비스(`MesRepository`)를 한 클래스로 합친 것"이라고 보면 된다. 설정값을 필드로 받고, 그 설정으로 외부 시스템을 다루는 메서드를 제공한다.

맨 위의 `from __future__ import annotations`는 타입 힌트를 나중에 해석하라는 Python 지시문이다. 이 장의 내용과는 관계가 없으니 "파일 맨 위에 붙어 있는 관례적인 줄" 정도로 넘어가도 된다.

### drop 폴더 resource

두 번째 resource는 측정 파일이 떨어지는 폴더다.

```python
class DropZone(dg.ConfigurableResource):
    """장비가 측정 파일을 떨어뜨리는 폴더. 구조: <root>/<종류>/<장비>/<YYYY-MM-DD>/<파일>"""

    root: str

    def files(self, kind: str, day: str) -> list[Path]:
        return sorted(p for p in Path(self.root, kind).glob(f"*/{day}/*") if p.is_file())

    def all_files(self, kind: str = "*") -> list[Path]:
        return sorted(p for p in Path(self.root).glob(f"{kind}/*/*/*") if p.is_file())
```

설정값은 폴더 위치(`root`) 하나뿐이다. 기능은 두 가지다.

- `files("cdsem", "2026-12-02")`: 특정 종류, 특정 날짜의 파일. 7장에서 날짜별 파티션을 만들 때 쓴다.
- `all_files("cdsem")`: 특정 종류의 모든 파일. 인자를 생략하면 `"*"`라서 모든 종류의 파일이다.

`sorted(p for p in ... if p.is_file())`는 0장의 제너레이터 식이다. 폴더는 빼고 파일만 골라 정렬한다.

폴더 하나를 굳이 resource로 만드는 이유가 있다. "파일이 어디에 어떤 구조로 떨어지는가"라는 지식을 한 클래스에 모아 두면, 폴더 구조가 바뀌었을 때 이 클래스만 고치면 된다. 그리고 테스트에서는 임시 폴더를 가리키는 `DropZone`을 넣기만 하면 된다.

## resource 등록하기: `@dg.definitions`

resource 클래스를 만들었으면 실제 값을 넣은 **인스턴스**를 만들어 Dagster에 등록한다. 같은 파일 맨 아래에 있는 함수다.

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
        }
    )
```

- `@dg.definitions`: 이 함수가 Definitions 조각 하나를 돌려준다는 표시다. 2장에서 본 `definitions.py`의 `load_from_defs_folder`는 `defs/` 폴더에서 asset뿐 아니라 이렇게 표시된 함수도 찾아서, 그 결과를 다른 정의와 하나로 합친다. 그래서 `definitions.py`는 고칠 필요가 없다.
- `resources={...}`: 이름(key)과 resource 인스턴스의 dict다. 여기서 정한 이름 `"mes"`와 `"drop_zone"`이 중요하다. asset은 이 이름으로 resource를 받는다.
- `dg.EnvVar("MES_HOST")`: 값을 코드에 적지 않고 "환경 변수 `MES_HOST`에서 읽어라"라고 적는다. 다음 절에서 자세히 본다.

ASP.NET Core의 `Program.cs`에서 `builder.Services.AddSingleton<MesDatabase>(...)`로 서비스를 등록하는 것과 같은 자리다. 다른 점은 등록할 때 키가 타입이 아니라 **문자열 이름**이라는 것이다.

```mermaid
flowchart LR
    ENV["환경 변수 (compose)"] -->|"dg.EnvVar"| RES["resources() 함수"]
    RES -->|"mes"| MES["MesDatabase"]
    RES -->|"drop_zone"| DZ["DropZone"]
    MES -.->|"인자 mes"| A1["mes_lots"]
    DZ -.->|"인자 drop_zone"| A2["cd_files"]
    DZ -.->|"인자 drop_zone"| A3["defects"]
```

## `dg.EnvVar`: 값이 아니라 "어디서 읽을지"를 적는다

### 환경 변수는 compose가 넣어 준다

실습 환경에서는 `lab/compose.yaml`이 dagster 컨테이너에 환경 변수를 넣어 준다. 1장에서 본 `*dagster-env` 묶음이다.

```yaml
x-dagster-env: &dagster-env
  <<: *lake-env
  MES_HOST: postgres
  MES_PORT: "5432"
  MES_DB: mes
  MES_USER: ${POSTGRES_USER}
  MES_PASSWORD: ${POSTGRES_PASSWORD}
  DAGSTER_PG_HOST: postgres
  DAGSTER_PG_DB: dagster
  DAGSTER_PG_USER: ${POSTGRES_USER}
  DAGSTER_PG_PASSWORD: ${POSTGRES_PASSWORD}
  FABLAB_DROP_DIR: /lab/drop
  DAGSTER_HOME: /lab/docker/dagster
```

`MES_HOST: postgres`의 `postgres`는 Compose 서비스 이름이다. 같은 Compose 안의 컨테이너끼리는 서비스 이름을 호스트 이름으로 쓴다. `${POSTGRES_USER}`는 `lab/.env` 파일의 값으로 채워진다.

### 왜 `os.environ`을 직접 읽으면 안 될까

같은 일을 `os.environ`으로 하면 이렇게 된다.

<!-- illustrative -->
```python
# 이렇게 하지 않는다
"mes": MesDatabase(
    host=os.environ["MES_HOST"],
    port=int(os.environ["MES_PORT"]),
    dbname=os.environ["MES_DB"],
    user=os.environ["MES_USER"],
    password=os.environ["MES_PASSWORD"],
),
```

결과는 같아 보이지만 두 가지가 다르다.

**1. 값을 읽는 시점이 다르다.** `os.environ[...]`은 이 줄이 실행되는 순간, 즉 Dagster가 정의를 불러오는 순간(코드 로케이션 로드)에 값을 읽어서 resource 안에 박아 넣는다. `dg.EnvVar("MES_HOST")`는 값을 읽지 않고 "환경 변수 `MES_HOST`"라는 **이름만** 기억한다. Dagster 내부에서는 이게 `{"env": "MES_HOST"}`라는 설정으로 저장되고, 실제 값은 **run이 시작될 때** 그 run을 실행하는 프로세스의 환경 변수에서 읽는다. 1장에서 본 `dagster.yaml`의 `env: DAGSTER_PG_HOST`와 같은 방식이다.

**2. UI에 보이는 내용이 다르다.** Dagster UI는 resource의 설정값을 화면에 보여 준다. `os.environ`으로 넣은 값은 그냥 문자열이라 비밀번호도 그대로 노출된다. `dg.EnvVar`로 넣으면 UI에는 환경 변수 이름(`MES_PASSWORD`)만 보이고 값은 보이지 않는다.

접속 정보를 코드에 적지 않고 환경 변수에서 가져오게 해 두면 테스트에서도 쓸모가 있다. 채점 테스트는 환경 변수만 바꿔서 같은 코드를 테스트 전용 DB와 임시 폴더에 연결한다. 뒤의 "환경별 설정" 절에서 다시 본다.

### `EnvVar`를 쓸 때 알아 둘 것

- **정수 필드에는 `dg.EnvVar.int(...)`**: 환경 변수는 항상 문자열이다. `port: int` 필드에는 `dg.EnvVar.int("MES_PORT")`를 써서 정수로 바꿔 읽게 한다.
- **문자열처럼 쓰면 오류가 난다**: `EnvVar` 객체를 `str(...)`로 바꾸거나 f-string에 넣으면 Dagster가 일부러 오류를 낸다. `EnvVar`는 resource나 config의 필드에 넣으라고 만든 것이고, 코드에서 값을 바로 꺼내 쓰라고 만든 게 아니기 때문이다. 정말 값이 필요하면 `.get_value()`를 쓴다.
- **resource 안에서는 평범한 값이다**: run이 시작되면 Dagster가 환경 변수를 읽어 필드를 채운 resource를 asset에 넘긴다. 그래서 `query` 메서드 안의 `self.host`, `self.password`는 평범한 문자열이다.

## asset에서 resource 쓰기

이제 asset 쪽을 보자. 2장의 `measurements.py`가 이렇게 바뀐다.

```python
"""측정 파일과 MES 데이터를 읽는 asset들 (resource와 config 사용)."""
import dagster as dg
import pandas as pd

from fablab.defs.resources import DropZone, MesDatabase
from fablab.lib.parsers import parse_cd_file, parse_klarf_file
```

`drop_dir()` 함수와 `import os`가 사라지고, resource 클래스를 import한다. import하는 이유는 다음 코드에서 타입 힌트로 쓰기 위해서다.

### 인자 이름 + 타입 = resource 주입

```python
@dg.asset(description="결함 검사 파일을 모두 읽어 합친 표")
def defects(drop_zone: DropZone) -> pd.DataFrame:
    return pd.concat([parse_klarf_file(p) for p in drop_zone.all_files("inspection")], ignore_index=True)


@dg.asset(description="MES DB의 로트 정보")
def mes_lots(mes: MesDatabase) -> pd.DataFrame:
    return mes.query("SELECT lot_id, product, recipe_id FROM lots")
```

`defects`의 인자 `drop_zone: DropZone`을 보자. Dagster는 이 인자를 이렇게 해석한다.

1. **타입 힌트가 `dg.ConfigurableResource`를 상속한 클래스다** → 이건 상류 asset이 아니라 resource를 달라는 뜻이다.
2. **인자 이름이 `drop_zone`이다** → `resources()`에 `"drop_zone"`이라는 이름으로 등록한 resource를 넣는다.

0장에서 "Dagster는 타입 힌트를 읽고 동작을 바꾼다"고 한 게 바로 이 부분이다. 2장에서는 인자 이름만으로 상류 asset을 찾았다. 3장에서는 타입 힌트가 더해져서, 같은 "인자"라도 무엇을 넣어 줄지가 달라진다.

| 인자 모양 | Dagster가 넣어 주는 것 | 찾는 기준 |
|---|---|---|
| `context: dg.AssetExecutionContext` | 실행 정보, 로거 | 첫 번째 인자이고 이름이 `context` |
| `config: MeasurementFilter` (`dg.Config` 상속) | 이번 run의 설정값 | 인자 이름이 반드시 `config` |
| `drop_zone: DropZone` (`dg.ConfigurableResource` 상속) | 등록한 resource | 이름(`"drop_zone"`) |
| `cd_files: list[str]` (그 밖의 타입) | 상류 asset의 저장된 값 | 이름(asset `cd_files`) |

resource 인자의 이름이 등록한 이름과 다르면(예: `dropzone`) Dagster는 그런 resource가 없다며 정의를 불러올 때 오류를 낸다. 2장에서 asset 이름 오타를 `dg check defs`로 잡았듯이 이것도 바로 잡힌다.

resource는 asset 그래프의 노드가 아니다. 그래서 계보 그래프에는 `mes_lots`와 `defects`만 보이고 `mes`, `drop_zone`은 보이지 않는다. 어떤 asset이 어떤 resource를 쓰는지는 UI의 **Deployment**에서 code location `workspace`를 열고 **Resources**를 보면 확인할 수 있다. resource마다 설정값(환경 변수 이름)과 그 resource를 쓰는 asset 목록이 나온다.

### MES 데이터가 그래프에 들어온다

`mes_lots`는 MES DB의 `lots` 테이블에서 로트 ID, 제품, 레시피를 읽는 asset이다. 실습 DB에는 7일치 로트(하루 3개씩 21개)가 들어 있고, 제품은 `DRAM-A`와 `NAND-B` 두 가지다.

요약 asset `wafer_overview`는 이제 상류를 세 개 받아서 제품 이름까지 붙인다.

```python
@dg.asset(description="웨이퍼별 CD 평균과 결함 수, 제품명")
def wafer_overview(cd_measurements: pd.DataFrame, defects: pd.DataFrame, mes_lots: pd.DataFrame) -> pd.DataFrame:
    cd = cd_measurements.groupby(["lot_id", "wafer_id"], as_index=False).agg(cd_mean=("cd_nm", "mean"))
    counts = defects.groupby(["lot_id", "wafer_id"], as_index=False).agg(defect_count=("defect_id", "count"))
    overview = cd.merge(counts, on=["lot_id", "wafer_id"], how="left").fillna({"defect_count": 0})
    return overview.merge(mes_lots[["lot_id", "product"]], on="lot_id", how="left")
```

마지막 줄이 새로 생겼다. `mes_lots[["lot_id", "product"]]`로 필요한 두 컬럼만 골라 `lot_id`로 LEFT JOIN한다. SQL로 쓰면 `... LEFT JOIN (SELECT lot_id, product FROM mes_lots) USING (lot_id)`다.

그래프는 이렇게 바뀐다.

```mermaid
flowchart LR
    cd_files --> cd_measurements --> wafer_overview
    defects --> wafer_overview
    mes_lots --> wafer_overview
```

측정 파일(장비)과 MES DB라는 서로 다른 원천이 처음으로 한 asset에서 만난다. 6장에서는 이 두 원천을 계보 그래프에 external asset으로 올려서 "이 요약이 어느 시스템에서 왔는지"까지 보이게 한다.

## run config: 실행할 때 값을 받기

### Config 클래스 만들기

이번에는 "실행할 때마다 고르는 값"이다. 장비 하나, 날짜 하루치만 읽고 싶을 때가 있다.

```python
class MeasurementFilter(dg.Config):
    """실행할 때 고를 수 있는 값. 비워 두면 전체 파일을 읽는다."""

    tool: str | None = None  # 예: "CDSEM-01"
    day: str | None = None  # 예: "2026-12-01"
```

`dg.Config`도 pydantic 모델이다. 필드 두 개를 선언했고, 둘 다 기본값이 `None`이라서 아무것도 넣지 않아도 실행할 수 있다. Dagster는 이 선언을 읽어서 UI에 입력 양식을 만들고, 들어온 값의 타입을 실행 전에 검사한다.

### asset에서 config 받기

```python
@dg.asset(description="drop 폴더에 떨어진 CD-SEM 측정 파일 경로 목록")
def cd_files(config: MeasurementFilter, drop_zone: DropZone) -> list[str]:
    files = drop_zone.all_files("cdsem")
    if config.tool:
        files = [p for p in files if p.parent.parent.name == config.tool]
    if config.day:
        files = [p for p in files if p.parent.name == config.day]
    return [str(p) for p in files]
```

- `config: MeasurementFilter`: 인자 이름은 **반드시 `config`** 여야 한다. Dagster는 이 이름의 인자를 찾아 run config를 넣는다.
- `drop_zone: DropZone`: config와 resource를 함께 받을 수 있다. 인자 순서는 상관없다.
- 파일 경로가 `.../cdsem/<장비>/<날짜>/<파일>`이므로 `p.parent.name`은 날짜 폴더, `p.parent.parent.name`은 장비 폴더 이름이다. 조건에 맞는 경로만 남긴다.
- `if config.tool:`: `None`이나 빈 문자열이면 거짓이다. 값이 없으면 거르지 않는다.

config는 2장의 의존성 구조를 바꾸지 않는다. `cd_files`가 거른 목록을 돌려주면, 하류인 `cd_measurements`와 `wafer_overview`는 그 목록만큼만 처리한다.

### UI의 Launchpad로 config 넣기

UI에서 그냥 **Materialize**를 누르면 config 없이(모든 필드가 기본값으로) 실행된다. config를 넣으려면 **Launchpad**를 연다. asset 화면 오른쪽 위 Materialize 버튼 옆의 화살표 메뉴에서 **Open launchpad**를 고른다.

Launchpad 왼쪽 편집기에 YAML로 config를 적는다.

<!-- illustrative -->
```yaml
ops:
  cd_files:
    config:
      tool: CDSEM-01
      day: "2026-12-02"
```

- 맨 위 키가 `ops`인 이유: Dagster 안에서 asset 하나는 실행 단위인 **op** 하나로 돌아간다. asset의 config는 그 op의 config로 넣는다. op 이름은 asset 이름과 같다(`cd_files`).
- `day`는 따옴표로 감싼다. YAML은 따옴표 없는 `2026-12-02`를 날짜 값으로 읽을 수 있는데, 우리 필드는 문자열(`str`)이라 타입 검사에서 걸릴 수 있다.
- 편집기는 필드 이름과 타입을 알고 있어서 자동완성과 오류 표시를 해 준다. `MeasurementFilter`에 없는 필드(예: `toll`)를 쓰면 바로 빨간 표시가 뜨고 실행 버튼이 막힌다.

실행한 뒤 run 화면을 열면 그 run에 어떤 config가 들어갔는지 기록돼 있다. "이 데이터는 어떤 조건으로 만들었나"가 run마다 남는 셈이다.

### CLI로 config 넣기: `dg launch --config-json`

같은 일을 CLI로 하려면 `dg launch`에 `--config-json`으로 JSON을 넘긴다. 구조는 Launchpad의 YAML과 같다. 컨테이너 셸(`docker compose exec dagster bash`) 안에서 실행한다.

<!-- illustrative -->
```bash
dg launch --assets cd_files --config-json '{"ops": {"cd_files": {"config": {"tool": "CDSEM-01", "day": "2026-12-02"}}}}'
```

채점 테스트도 같은 구조의 dict를 run config로 넘긴다(`lab/tests/suites/s03_config.py`).

```python
def test_config_filters_tool_and_day(lab_env):
    generate_files(lab_env["drop"], date(2026, 12, 1), days=2)
    defs = load_defs()
    config = {"ops": {"cd_files": {"config": {"tool": "CDSEM-01", "day": "2026-12-02"}}}}
    result = run(defs, ["cd_files"], run_config=config)
    assert result.success
    files = result.asset_value("cd_files")
    assert files and all("/CDSEM-01/2026-12-02/" in f for f in files)
```

`dg launch`로 실행한 run도 UI의 Runs 화면에 남는다. 같은 Dagster 인스턴스(Postgres의 `dagster` DB)에 기록하기 때문이다.

### 조건에 맞는 파일이 없으면

`tool`에 없는 장비 이름을 넣거나, 그 장비가 일하지 않은 날짜를 넣으면 `cd_files`는 빈 목록을 돌려준다. `cd_files` 자체는 성공한다. 하지만 함께 실행한 `cd_measurements`는 빈 목록을 `pd.concat`하다가 `No objects to concatenate` 오류로 실패한다. config 값을 고를 때는 `lab/drop/cdsem/<장비>/` 아래에 그 날짜 폴더가 실제로 있는지 확인하자. 파일이 없는 날을 어떻게 다룰지는 7장의 파티션에서 제대로 다룬다.

## 환경별 설정

resource와 config를 나눠 두면 **같은 코드를 환경마다 다른 설정으로** 돌릴 수 있다. 이 코스의 실습 환경에서 이미 세 가지 예를 볼 수 있다.

### 개발: compose가 넣는 환경 변수

앞에서 본 `*dagster-env` 묶음이다. dagster 컨테이너 안에서는 `MES_DB=mes`, `FABLAB_DROP_DIR=/lab/drop`이다.

### 테스트: 같은 코드, 다른 환경 변수

채점 테스트는 실습 중인 데이터를 건드리지 않으려고 환경 변수를 바꿔서 실행한다. `lab/tests/conftest.py`의 일부다.

```python
    drop = tmp_path / "drop"
    drop.mkdir()
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    monkeypatch.setenv("FABLAB_DROP_DIR", str(drop))
    monkeypatch.setenv("FABLAB_CATALOG_URI", f"sqlite:///{tmp_path}/catalog.db")
    monkeypatch.setenv("FABLAB_WAREHOUSE", f"file://{warehouse}")
    monkeypatch.setenv("MES_DB", mes_test_db)
```

`monkeypatch.setenv`는 테스트가 도는 동안만 환경 변수를 바꾸는 pytest 기능이다. 여기서 drop 폴더는 임시 폴더로, MES DB는 테스트 전용 `mes_test`로 바뀐다. 우리 코드는 한 줄도 고치지 않았다. 접속 정보와 폴더 위치를 코드에 적지 않고 환경 변수에서 가져오게 해 두었기 때문에 가능한 일이다. (채점 테스트는 환경 변수를 먼저 바꾼 뒤에 정의를 불러오므로, 엄밀히 말하면 `os.environ`으로 읽었어도 이 테스트는 통과한다. `dg.EnvVar`의 진짜 장점은 앞에서 본 두 가지, 값이 정의에 박히지 않는다는 점과 UI에 값이 드러나지 않는다는 점이다.)

resource는 Dagster 없이 직접 만들어서 쓸 수도 있다. 채점 테스트의 한 부분이다(`lab/tests/suites/s03_resources.py`).

```python
    mes = MesDatabase(host=os.environ["MES_HOST"], port=int(os.environ["MES_PORT"]), dbname=os.environ["MES_DB"],
                      user=os.environ["MES_USER"], password=os.environ["MES_PASSWORD"])
    df = mes.query("SELECT count(*) AS n FROM lots")
```

테스트 코드에서는 Dagster가 아니라 테스트가 resource를 직접 만들기 때문에 `os.environ`으로 값을 넣었다. resource가 평범한 Python 클래스라서 이렇게 따로 떼어 시험해 볼 수 있다. 9장에서는 한 걸음 더 나가서, `query` 메서드를 가짜로 바꿔(mock) DB 없이 asset을 테스트한다.

### 운영: 11장의 prod profile

11장에서 띄우는 운영형 배포는 같은 코드를 쓰면서 Dagster 실행 기록만 다른 DB에 남긴다. `lab/compose.yaml`의 `prod-codeserver` 서비스는 공통 환경 변수를 물려받은 뒤 두 값만 덮어쓴다.

```yaml
    environment: &prod-env
      <<: *dagster-env
      DAGSTER_HOME: /lab/docker/prod
      DAGSTER_PG_DB: dagster_prod
```

실무에서는 이 자리에 운영 DB 주소와 비밀번호가 들어간다. 비밀번호는 보통 비밀 관리 도구(Vault, 클라우드의 Secret Manager, Kubernetes Secret 등)가 환경 변수로 넣어 준다. 코드는 `dg.EnvVar("MES_PASSWORD")`라고만 적어 두면 어디서 왔는지 신경 쓰지 않아도 된다.

### 환경 변수만으로 부족할 때

접속 정보만이 아니라 **resource 종류 자체**를 환경마다 바꾸고 싶을 때도 있다. 예를 들어 개발 환경에서는 로컬 폴더를, 운영에서는 S3 버킷을 drop zone으로 쓰는 경우다. 이때는 `resources()` 함수 안에서 환경을 보고 다른 인스턴스를 등록하는 방법을 쓸 수 있다.

<!-- illustrative -->
```python
@dg.definitions
def resources() -> dg.Definitions:
    if os.getenv("FABLAB_ENV") == "prod":
        drop_zone = S3DropZone(bucket=dg.EnvVar("FABLAB_DROP_BUCKET"))   # 설명하려고 지어낸 클래스
    else:
        drop_zone = DropZone(root=dg.EnvVar("FABLAB_DROP_DIR"))
    return dg.Definitions(resources={"drop_zone": drop_zone, ...})
```

이 코스의 실습에서는 다루지 않는다. 다만 asset 코드가 `drop_zone.all_files(...)`처럼 resource의 기능만 쓰고 있으면 이런 교체가 asset 코드를 건드리지 않고 가능하다는 점은 기억해 두자. 4장의 IO manager도 같은 생각에서 나온 것이다. IO manager는 "asset의 반환값을 어디에 저장할지"를 담당하는 특별한 resource이고, 4장에서 `resources()`에 `"io_manager"`를 하나 더 등록하는 것만으로 저장 위치가 Iceberg로 바뀐다.

## 정리

- **resource**는 외부 시스템 연결이다. `dg.ConfigurableResource`를 상속해 설정값을 필드로, 기능을 메서드로 만든다. pydantic 모델이라 필드 선언만으로 생성자와 타입 검사가 생긴다.
- `@dg.definitions` 함수에서 이름과 resource 인스턴스를 등록한다. `load_from_defs_folder`가 이 함수도 찾아서 합친다.
- `dg.EnvVar`는 값이 아니라 환경 변수 이름을 기억한다. 실제 값은 run이 시작될 때 읽고, UI에는 이름만 보인다. 정수 필드는 `dg.EnvVar.int`.
- asset은 **인자 이름(등록한 이름) + 타입(resource 클래스)** 으로 resource를 받는다. 타입이 resource가 아니면 상류 asset으로 해석된다.
- **run config**는 실행마다 바꾸는 값이다. `dg.Config`를 상속한 클래스를 `config`라는 이름의 인자로 받는다. UI Launchpad나 `dg launch --config-json`으로 `{"ops": {"<asset>": {"config": {...}}}}` 모양으로 넣는다.
- 같은 코드가 환경 변수만 바꿔 개발, 테스트, 운영에서 돈다. 채점 테스트가 바로 그 예다.

## 더 읽을거리

- Dagster 문서: [Resources](https://dagster.io/docs/guides/build/external-resources)
- Dagster 문서: [Defining resources](https://dagster.io/docs/guides/build/external-resources/defining-resources)
- Dagster 문서: [Run configuration](https://dagster.io/docs/guides/operate/configuration/run-configuration)
- Dagster 문서: [Using environment variables and secrets](https://dagster.io/docs/guides/operate/configuration/using-environment-variables-and-secrets)
- Dagster 문서: [dg CLI reference](https://dagster.io/docs/api/clis/dg-cli/dg-cli-reference) — `dg launch`의 `--config-json`, `--config` 옵션
- Dagster University: [Dagster Essentials](https://courses.dagster.io/courses/dagster-essentials) — Lesson 6(Resources)

## Lab

[3장 Lab: MES resource 만들고 config로 장비·날짜 고르기](../lab/exercises/ch03/README.md)
