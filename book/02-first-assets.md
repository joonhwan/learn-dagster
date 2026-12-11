# 2장. 첫 asset, 의존성, 프로젝트 구조

> 측정 파일을 찾고, 읽고, 웨이퍼별로 요약하는 asset 네 개를 만든다. 함수 인자 이름 하나로 의존성이 생기고, 그 의존성이 그대로 계보 그래프가 되는 과정을 직접 본다.

## 이 장에서 배우는 것

- `@dg.asset`으로 함수 하나를 "데이터 하나"로 선언하는 방법
- 함수 인자 이름으로 asset 사이의 의존성을 만드는 방법(fan-in 포함)
- `dg` CLI로 파일을 만들고(`scaffold`), 정의를 검사하고(`check`), 목록을 보고(`list`), 실행하는(`launch`) 방법
- `definitions.py`와 `defs/` 폴더가 정의를 자동으로 모으는 구조
- UI의 asset 그래프에서 계보를 처음 읽어 보는 방법

## asset은 "만들어 둘 데이터"를 선언한 것

1장에서 Dagster가 task가 아니라 asset을 중심에 둔다고 했다. 이 장에서는 그게 코드로 어떻게 보이는지 확인한다.

asset은 **어딘가에 만들어 둘 데이터 하나**다. 테이블 하나, 파일 하나, 머신러닝 모델 하나가 모두 asset이 될 수 있다. Dagster에서는 그 데이터를 만드는 함수를 쓰고, 함수 위에 `@dg.asset`을 붙여서 asset을 선언한다.

<!-- illustrative -->
```python
import dagster as dg


@dg.asset
def cd_files() -> list[str]:
    ...
```

이 짧은 코드가 Dagster에게 알려 주는 것은 세 가지다.

1. **이름**: 함수 이름 `cd_files`가 asset의 key가 된다. UI와 CLI에서 이 이름으로 부른다.
2. **만드는 방법**: 함수 본문이 데이터를 만드는 코드다. Dagster는 이 함수를 "materialize할 때" 호출한다.
3. **결과의 모양**: 반환 타입 힌트 `-> list[str]`는 사람이 읽으라고 쓰는 것이기도 하지만, Dagster도 이걸 읽고 UI에 타입을 보여 준다.

`@dg.asset`은 0장에서 본 데코레이터다. C#의 attribute(`[HttpGet]`)처럼 생겼지만 실제로는 "함수를 받아서 asset 정의 객체를 돌려주는 함수"다. 그래서 `cd_files`라는 이름에는 더 이상 평범한 함수가 아니라 Dagster의 `AssetsDefinition` 객체가 들어 있다. 자세한 원리는 [0장의 데코레이터 절](00-python-101.md)을 다시 보면 된다.

### materialize: asset을 실제로 만드는 일

asset을 선언만 해서는 데이터가 생기지 않는다. 함수를 실행해서 데이터를 실제로 만들어 저장하는 일을 Dagster에서는 **materialize**라고 부른다. UI의 Materialize 버튼, CLI의 `dg launch`, 나중에 배울 schedule과 sensor가 모두 materialize를 요청하는 방법이다.

materialize 한 번은 **run** 하나로 실행된다. run은 실행 기록의 단위다. 로그, 걸린 시간, 성공 여부가 run 단위로 남는다.

## 프로젝트 구조 다시 보기

1장에서 띄운 `lab/workspace`는 `create-dagster`로 만든 뼈대다. 2장에서 손댈 부분만 다시 보자.

```
lab/workspace/
├── pyproject.toml            ← 패키지 이름(fablab), 의존성, [tool.dg] 설정
└── src/fablab/
    ├── definitions.py        ← Dagster가 처음 읽는 파일
    ├── defs/                 ← asset, resource, sensor 등을 넣는 폴더
    │   └── hello.py          ← 1장의 hello_fab (이 장에서 지운다)
    └── lib/
        └── parsers.py        ← 측정 파일 파서 (Dagster와 상관없는 순수 Python)
```

`definitions.py`는 다음과 같다.

```python
from pathlib import Path

from dagster import definitions, load_from_defs_folder


@definitions
def defs():
    return load_from_defs_folder(path_within_project=Path(__file__).parent)
```

`load_from_defs_folder`는 `defs/` 폴더 아래의 파이썬 파일을 모두 import하고, 그 안에서 찾은 asset, resource, sensor 같은 정의를 하나로 모은다. ASP.NET에서 어셈블리를 스캔해서 컨트롤러를 자동으로 등록하는 것과 비슷하다. 그래서 새 asset을 만들 때 어딘가에 "등록"하는 코드를 따로 쓸 필요가 없다. `defs/` 아래에 파일을 두기만 하면 된다.

```mermaid
flowchart LR
    D["definitions.py"] -->|"load_from_defs_folder"| F["defs/ 폴더"]
    F --> A["measurements.py (asset 4개)"]
    F --> H["hello.py"]
    D --> UI["dg dev / UI"]
    D --> CLI["dg check · list · launch"]
```

`dg dev`(UI), `dg check defs`, `dg list defs`, `dg launch`는 모두 이 `definitions.py`에서 출발한다. 같은 정의를 UI와 CLI가 함께 쓰는 구조라서, CLI에서 `dg check defs`가 통과하면 UI에서도 정의를 불러올 수 있다.

## dg CLI로 파일 만들기

새 asset 파일은 손으로 만들어도 되지만, `dg scaffold`를 쓰면 정해진 위치에 기본 틀을 만들어 준다. 컨테이너 안의 작업 공간(`/lab/workspace`)에서 실행한다.

<!-- illustrative -->
```bash
dg scaffold defs dagster.asset measurements.py
```

그러면 `src/fablab/defs/measurements.py`가 생기고, 안에는 이런 틀이 들어 있다.

<!-- illustrative -->
```python
import dagster as dg


@dg.asset
def measurements(context: dg.AssetExecutionContext) -> dg.MaterializeResult: ...
```

이 틀은 출발점일 뿐이다. 이 장에서는 이 파일을 지우고 다시 쓰다시피 고친다. `dg scaffold`가 하는 일은 "어느 폴더에 어떤 모양으로 만들지"를 대신 정해 주는 것이다. 10장에서 Component를 만들 때도 같은 명령을 쓴다.

## 첫 asset: 측정 파일 목록

이 장의 최종 코드(`lab/solutions/ch02/src/fablab/defs/measurements.py`)를 위에서부터 읽어 가자. 파일 맨 위의 docstring에 이 장에서 만들 그래프를 그려 두었다.

```python
"""첫 asset들: 측정 파일을 찾고, 읽고, 웨이퍼별로 요약한다.

    cd_files ──▶ cd_measurements ──┐
                                   ├──▶ wafer_overview
    defects ───────────────────────┘
"""
import os
from pathlib import Path

import dagster as dg
import pandas as pd

from fablab.lib.parsers import parse_cd_file, parse_klarf_file


def drop_dir() -> Path:
    # 3장에서 resource로 바꾸기 전까지는 환경 변수를 직접 읽는다.
    return Path(os.environ.get("FABLAB_DROP_DIR", "/lab/drop"))
```

`drop_dir()`는 asset이 아닌 평범한 함수다. 측정 파일이 떨어지는 폴더 경로를 환경 변수 `FABLAB_DROP_DIR`에서 읽는다(컨테이너에서는 `/lab/drop`). 환경 변수를 코드 곳곳에서 직접 읽는 건 좋은 습관이 아니다. 3장에서 이 부분을 resource로 바꾼다.

첫 asset은 CD-SEM 측정 파일의 경로 목록이다.

```python
@dg.asset(description="drop 폴더에 떨어진 CD-SEM 측정 파일 경로 목록")
def cd_files() -> list[str]:
    return sorted(str(p) for p in drop_dir().glob("cdsem/*/*/*.csv"))
```

- `@dg.asset(description=...)`: 데코레이터에 인자를 줄 수도 있다. `description`은 UI의 asset 상세 화면에 그대로 나온다.
- `drop_dir().glob("cdsem/*/*/*.csv")`: `cdsem/<장비>/<날짜>/<파일>.csv` 모양의 경로를 모두 찾는다. `Path.glob`은 C#의 `Directory.EnumerateFiles(path, pattern, ...)`와 비슷하다.
- `sorted(str(p) for p in ...)`: 괄호 안은 0장에서 본 제너레이터 식이다. 경로 객체를 문자열로 바꾸고 정렬해서 돌려준다. 정렬하는 이유는 실행할 때마다 같은 순서를 보장하려는 것이다.

### 반환값은 어디에 저장될까

`cd_files`는 문자열 목록을 `return`한다. 그 값은 어디로 갈까? Dagster는 asset 함수가 돌려준 값을 **IO manager**에 넘겨 저장한다. 따로 지정하지 않으면 기본 IO manager가 값을 pickle(파이썬 객체 직렬화) 파일로 로컬 디스크에 저장한다. 우리 컨테이너에서는 `/opt/dagster/storage/storage/cd_files` 같은 파일이 생긴다.

지금은 "어딘가에 저장된다" 정도만 알면 된다. 4장에서 이 IO manager를 Iceberg로 바꾸면, 같은 `return` 한 줄이 Iceberg 테이블에 쓰는 동작으로 바뀐다. asset 코드는 "무엇을 만드는지"만 담당하고 "어디에 저장하는지"는 IO manager가 담당하도록 나눠 둔 것이 Dagster의 핵심 설계 중 하나다.

## 의존성: 인자 이름이 곧 연결선이다

두 번째 asset은 파일 목록을 받아서 모든 파일을 읽어 표 하나로 합친다.

```python
@dg.asset(description="CD 측정 파일을 모두 읽어 합친 표")
def cd_measurements(cd_files: list[str]) -> pd.DataFrame:
    return pd.concat([parse_cd_file(p) for p in cd_files], ignore_index=True)
```

여기서 중요한 건 인자 이름 `cd_files`다. Dagster는 asset 함수의 인자 이름을 보고 **같은 이름의 asset**을 찾아 의존성을 만든다. 그래서 이 한 줄만으로 다음 두 가지가 동시에 일어난다.

1. **실행 순서**: `cd_measurements`를 만들려면 `cd_files`가 먼저 있어야 한다는 사실을 Dagster가 안다.
2. **값 전달**: materialize할 때 Dagster가 IO manager에서 `cd_files`의 저장된 값을 읽어 와서 인자로 넣어 준다.

ASP.NET Core의 의존성 주입(DI)과 닮았지만 한 가지가 다르다. DI는 **타입**으로 주입할 대상을 찾고, Dagster는 **인자 이름**으로 찾는다. 그래서 인자 이름에 오타가 있으면(예: `cd_file`) Dagster는 그런 asset이 없다며 정의를 불러오는 단계에서 오류를 낸다. 이런 실수는 `dg check defs`가 바로 잡아 준다.

본문의 `[parse_cd_file(p) for p in cd_files]`는 0장의 리스트 컴프리헨션이다. 파일마다 파서를 호출해 DataFrame 목록을 만들고, `pd.concat`으로 위아래로 이어 붙인다. `ignore_index=True`는 행 번호를 0부터 새로 매기라는 뜻이다.

파서 `parse_cd_file`은 `fablab.lib.parsers`에 미리 들어 있다. 장비 파일은 위쪽에 `# 키=값` 헤더가 있고 그 아래에 CSV 표가 오는 모양이라 `pd.read_csv` 한 번으로는 읽을 수 없다. 이런 파싱 로직은 Dagster와 상관없는 순수 Python 코드로 따로 두었다. Dagster 없이도 테스트할 수 있게 하려는 것이다.

### 의존성이 없는 asset: defects

결함 검사 파일은 목록 asset을 따로 두지 않고 한 번에 읽는다.

```python
@dg.asset(description="결함 검사 파일을 모두 읽어 합친 표")
def defects() -> pd.DataFrame:
    files = sorted(drop_dir().glob("inspection/*/*/*.klarf"))
    return pd.concat([parse_klarf_file(p) for p in files], ignore_index=True)
```

인자가 없으니 상류(upstream) asset도 없다. `cd_files`처럼 목록을 별도 asset으로 둘지, `defects`처럼 한 asset 안에서 처리할지는 설계 선택이다. 중간 결과를 따로 보고 싶거나(파일이 몇 개 들어왔는지), 중간 단계부터 다시 실행하고 싶으면 asset을 나눈다. 둘 다 이 장에 넣어 둔 이유는 그래프에서 두 모양을 비교해 보려는 것이다.

### fan-in: 여러 상류를 받는 asset

마지막 asset은 CD 측정과 결함을 함께 받아 웨이퍼별로 요약한다.

```python
@dg.asset(description="웨이퍼별 CD 평균과 결함 수")
def wafer_overview(cd_measurements: pd.DataFrame, defects: pd.DataFrame) -> pd.DataFrame:
    cd = cd_measurements.groupby(["lot_id", "wafer_id"], as_index=False).agg(cd_mean=("cd_nm", "mean"))
    counts = defects.groupby(["lot_id", "wafer_id"], as_index=False).agg(defect_count=("defect_id", "count"))
    return cd.merge(counts, on=["lot_id", "wafer_id"], how="left").fillna({"defect_count": 0})
```

인자가 두 개이므로 상류도 두 개다. 여러 갈래가 하나로 모이는 이런 모양을 **fan-in**이라고 부른다. 반대로 하나가 여러 갈래로 퍼지는 모양은 fan-out이다.

pandas 코드가 낯설다면 SQL로 바꿔 읽으면 쉽다.

<!-- illustrative -->
```sql
WITH cd AS (SELECT lot_id, wafer_id, AVG(cd_nm) AS cd_mean FROM cd_measurements GROUP BY 1, 2),
     counts AS (SELECT lot_id, wafer_id, COUNT(defect_id) AS defect_count FROM defects GROUP BY 1, 2)
SELECT cd.*, COALESCE(counts.defect_count, 0) AS defect_count
FROM cd LEFT JOIN counts USING (lot_id, wafer_id)
```

- `groupby(...).agg(cd_mean=("cd_nm", "mean"))`: `GROUP BY` + `AVG`. 결과 컬럼 이름을 `cd_mean`으로 정한다.
- `merge(..., how="left")`: `LEFT JOIN`. 결함이 하나도 없는 웨이퍼도 남긴다.
- `fillna({"defect_count": 0})`: `COALESCE`. 결함이 없는 웨이퍼의 빈 값을 0으로 채운다.

결과를 열어 보면 `defect_count`가 `8`이 아니라 `8.0`으로 보인다. LEFT JOIN으로 빈 값(NaN)이 생길 수 있는 컬럼은 pandas가 실수형으로 바꾸기 때문이다. 이런 타입 문제는 5장에서 레이어를 나누면서 정리한다.

## 그래프에서 계보 읽기

네 asset의 의존성을 그림으로 그리면 다음과 같다. 화살표 방향이 데이터가 흐르는 방향이다.

```mermaid
flowchart LR
    cd_files --> cd_measurements --> wafer_overview
    defects --> wafer_overview
```

UI(http://localhost:3000)의 **Lineage**(화면 제목은 Global asset lineage)에 들어가면 이 그림을 Dagster가 직접 그려 준다. 우리가 그림을 따로 그린 적은 없다. 함수 인자 이름에서 의존성을 읽어 그래프를 만든 것이다. 이렇게 "이 데이터가 어디서 왔고 어디로 가는가"를 보여 주는 그래프를 **계보(lineage)** 라고 한다. 6장에서 원천 시스템과 컬럼 단위 정보까지 이 그래프에 채워 넣는다.

그래프에서 해 볼 것:

- asset 하나를 클릭하면 오른쪽에 설명, 마지막 materialize 시각, 상류·하류 목록이 나온다.
- 아직 한 번도 materialize하지 않은 asset은 "Never materialized"로 표시된다.
- `wafer_overview`만 선택하고 **Materialize selected**를 누르면 실패한다. 상류 값이 아직 저장돼 있지 않기 때문이다. **Materialize all**을 누르거나, 상류까지 함께 선택해야 한다.

### 상류를 고치면 하류는 "오래된" 상태가 된다

`cd_files`만 다시 materialize해 보자. 그러면 그래프의 `cd_measurements`와 `wafer_overview`에 상류가 바뀌었다는 표시가 붙는다. 하류 데이터가 지금 상류를 기준으로 만든 것이 아니라는 뜻이다. Dagster는 각 asset이 마지막으로 어떤 상류 값을 보고 만들어졌는지 기억하고 있어서 이런 상태를 알려 줄 수 있다. 8장에서는 이 정보를 이용해 "상류가 바뀌면 하류를 자동으로 다시 만든다"는 규칙을 건다.

## CLI로 확인하고 실행하기

UI 없이도 같은 일을 할 수 있다. 컨테이너 안의 `/lab/workspace`에서 실행한다.

<!-- illustrative -->
```bash
dg check defs      # 정의를 모두 불러올 수 있는지 검사
dg list defs       # asset 목록, 그룹, 의존성, 설명을 표로 출력
dg launch --assets "cd_files,cd_measurements,defects,wafer_overview"   # 네 asset을 한 run으로 실행
dg launch --assets '+key:"wafer_overview"'    # wafer_overview와 모든 상류
```

`--assets`에는 asset 선택(selection) 문법을 쓴다. `key:"wafer_overview"`는 asset 하나를, 앞에 붙은 `+`는 "모든 상류까지"를, `1+`는 "한 단계 위 상류까지"를 뜻한다. 뒤에 붙이면(`key:"cd_files"+`) 하류 방향이 된다. 문서나 예전 코드에서 `+wafer_overview`처럼 `key:` 없이 쓴 짧은 형태를 볼 수 있는데, 이 형태에서는 `+`가 한 단계, `*`가 모든 단계라 뜻이 다르다. 이 코스는 `key:` 형태만 쓴다. 6장에서 계보로 영향도를 분석할 때 이 문법을 더 자세히 쓴다.

| 명령 | 언제 쓰나 |
|---|---|
| `dg check defs` | 코드를 고친 직후. 오타, import 오류, 없는 asset 이름을 바로 잡아 준다 |
| `dg list defs` | 정의가 내가 생각한 대로 모였는지 확인할 때 |
| `dg launch` | UI를 열지 않고 실행해 볼 때, 스크립트에서 실행할 때 |
| `dg dev` | UI를 띄울 때. 실습 환경에서는 컨테이너가 이미 띄워 둔다 |

### 코드를 고쳤는데 UI에 안 보일 때

실습 환경은 Windows 폴더를 컨테이너에 연결(bind mount)해서 쓴다. 이 방식에서는 파일이 바뀌어도 컨테이너가 변경을 알아채지 못하는 경우가 많다. 코드를 고친 뒤에는 UI 왼쪽 메뉴의 **Deployment**에서 코드 로케이션 옆의 **Reload**를 누른다. 그래도 안 되면 `docker compose restart dagster`를 실행한다.

## 정리

- `@dg.asset`을 붙인 함수 하나가 asset 하나다. 함수 이름이 key, 본문이 만드는 방법, 반환값이 데이터다.
- 함수 인자 이름이 같은 이름의 asset에 대한 의존성이 된다. Dagster는 실행 순서를 정하고, 상류 값을 읽어 인자로 넣어 준다.
- asset이 돌려준 값은 IO manager가 저장한다. 지금은 로컬 pickle 파일이고, 4장에서 Iceberg로 바꾼다.
- `definitions.py`의 `load_from_defs_folder`가 `defs/` 아래의 정의를 자동으로 모은다.
- `dg scaffold`, `dg check defs`, `dg list defs`, `dg launch`로 UI 없이 만들고, 검사하고, 실행할 수 있다.
- 의존성은 그대로 계보 그래프가 된다. 상류가 바뀌면 하류가 오래된 상태라는 것도 Dagster가 알려 준다.

## 더 읽을거리

- Dagster 문서: [Defining assets](https://dagster.io/docs/guides/build/assets/defining-assets)
- Dagster 문서: [Passing data between assets](https://dagster.io/docs/guides/build/assets/passing-data-between-assets)
- Dagster 문서: [Asset selection syntax](https://dagster.io/docs/guides/build/assets/asset-selection-syntax)
- Dagster 문서: [dg CLI reference](https://dagster.io/docs/api/clis/dg-cli/dg-cli-reference)
- Dagster University: [Dagster Essentials](https://courses.dagster.io/courses/dagster-essentials) — Lesson 3(Software-defined assets), Lesson 4(Asset dependencies)

## Lab

[2장 Lab: 측정 파일 asset 체인 만들기](../lab/exercises/ch02/README.md)
