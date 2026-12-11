# 0장. Python 101 for Dagster

> Dagster 코드를 읽을 때 걸리는 Python 문법만 골라서 C#과 TypeScript에 빗대어 정리한다. 데코레이터, `with`, `yield`, `**kwargs`, pydantic 모델을 미리 익혀 두면 1장부터는 Dagster 자체에만 집중할 수 있다.

## 이 장에서 배우는 것

- 모듈, 패키지, `import`가 C#의 네임스페이스·TS의 모듈과 어떻게 다른지
- 가상환경(`.venv`)과 `uv`를 npm·NuGet에 빗대어 이해하는 방법
- 타입 힌트, 컴프리헨션, f-string 같은 Python다운 문법
- 데코레이터, `with`, `yield`, `**kwargs`가 실제로 무슨 일을 하는지
- dataclass와 pydantic 모델, 그리고 pandas DataFrame 맛보기

## 이 장을 읽는 법

이 코스의 독자는 C#이나 JS/TS로 일하는 개발자다. 변수, 조건문, 반복문, 함수, 클래스는 이미 알고 있다고 보고, Python 문법 교재처럼 처음부터 설명하지 않는다. 대신 **Dagster 코드에 실제로 나오는데 C#·TS 눈으로 보면 낯선 것**만 골랐다.

각 절은 같은 순서로 진행한다. 먼저 C#·TS에서 비슷한 것을 떠올리고, Python 코드를 보고, 마지막으로 그 문법이 Dagster 어디에 나오는지 짚는다. 코드는 대부분 이 장의 연습문제 정답(`lab/solutions/ch00/py101/`)에서 가져왔다. 연습문제는 1장에서 실습 환경을 띄운 뒤에 풀어도 되고, 이 장을 읽으면서 바로 풀어도 된다.

## 모듈, 패키지, import

Python에서는 **파일 하나가 모듈 하나**다. `parsers.py`라는 파일이 있으면 `parsers`라는 모듈이 생긴다. 폴더 안에 `__init__.py` 파일을 두면 그 폴더는 **패키지**가 되고, 패키지 안의 모듈은 점(`.`)으로 이어서 부른다.

실습 프로젝트 `fablab`의 폴더 구조로 보면 이렇다.

```
src/fablab/              ← 패키지 fablab
├── __init__.py
├── definitions.py       ← 모듈 fablab.definitions
├── defs/                ← 패키지 fablab.defs
│   └── hello.py         ← 모듈 fablab.defs.hello
└── lib/
    └── parsers.py       ← 모듈 fablab.lib.parsers
```

C#에서는 파일 위치와 네임스페이스가 따로 놀 수 있지만, Python에서는 **폴더 경로가 곧 모듈 이름**이다. TS의 ES 모듈과 더 비슷하다. 다만 TS처럼 상대 경로(`./lib/parsers`)를 쓰지 않고, 패키지 이름부터 시작하는 절대 경로를 주로 쓴다.

<!-- illustrative -->
```python
import dagster as dg                                  # TS: import * as dg from "dagster"
import pandas as pd
from pathlib import Path                              # TS: import { Path } from "pathlib"
from fablab.lib.parsers import parse_cd_file          # 우리 프로젝트의 모듈에서 함수 하나만
```

- `import dagster as dg`: 모듈 전체를 `dg`라는 짧은 이름으로 가져온다. Dagster 문서와 이 코스는 모두 `dg.asset`, `dg.Config`처럼 `dg.`을 붙여 쓴다.
- `from 모듈 import 이름`: 모듈에서 필요한 이름만 가져온다. C#의 `using static`과 비슷하게 앞에 모듈 이름을 붙이지 않고 바로 쓴다.

### import하면 파일이 위에서부터 실행된다

C# 개발자가 가장 놀라는 부분이다. Python의 `import`는 **그 파일을 위에서 아래로 한 번 실행**한다. 파일 맨 바깥에 `print("hi")`가 있으면 import하는 순간 출력된다. 같은 모듈을 여러 번 import해도 실행은 처음 한 번뿐이고, 그다음부터는 이미 만들어 둔 모듈 객체를 돌려준다.

이게 Dagster에서 중요한 이유가 있다. 2장에서 볼 `load_from_defs_folder`는 `defs/` 폴더 아래 파일을 전부 import한다. import하면서 파일이 실행되고, 실행되는 동안 `@dg.asset`이 붙은 함수가 asset 정의로 바뀐다. 그래서 파일을 폴더에 두기만 하면 Dagster가 정의를 찾을 수 있다.

### `python -m`으로 모듈 실행하기

실습 환경에는 `python -m datagen generate` 같은 명령이 자주 나온다. `-m`은 "이 이름의 모듈을 찾아서 프로그램처럼 실행하라"는 뜻이다. 패키지 `datagen` 안의 `__main__.py`가 실행된다. C#으로 치면 콘솔 프로젝트의 `Main`을 `dotnet run`으로 실행하는 것과 비슷하다.

## 가상환경과 uv

### 왜 가상환경이 필요한가

npm은 프로젝트마다 `node_modules` 폴더에 패키지를 따로 설치한다. NuGet도 프로젝트 파일에 버전을 적어 두고 빌드할 때 맞는 버전을 가져온다. 반면 Python은 기본 설정 그대로 `pip install`을 하면 **컴퓨터 전체에서 공유하는 한 곳**에 패키지가 설치된다. 프로젝트 A는 pandas 2.2가, 프로젝트 B는 pandas 1.5가 필요하면 바로 충돌한다.

그래서 Python에서는 프로젝트마다 **가상환경(virtual environment)** 을 만든다. 가상환경은 폴더 하나(보통 `.venv`)다. 그 안에 Python 실행 파일(정확히는 원본 Python을 가리키는 링크)과 그 프로젝트 전용 패키지가 들어간다. `node_modules`에 Node.js 런타임 연결까지 함께 들어 있다고 생각하면 된다.

### uv: npm과 NuGet 역할을 하는 도구

이 코스는 패키지 관리자로 [uv](https://docs.astral.sh/uv/)를 쓴다. uv 하나가 Python 설치, 가상환경 생성, 패키지 설치, 잠금 파일 관리를 모두 처리한다.

| 하는 일 | npm / Node | NuGet / .NET | uv / Python |
|---|---|---|---|
| 프로젝트 정보와 의존성 목록 | `package.json` | `.csproj` | `pyproject.toml` |
| 정확한 버전을 고정한 잠금 파일 | `package-lock.json` | `packages.lock.json` | `uv.lock` |
| 패키지가 설치되는 곳 | `node_modules/` | 전역 캐시 + `bin/` | `.venv/` |
| 목록대로 설치 | `npm install` | `dotnet restore` | `uv sync` |
| 패키지 추가 | `npm install pandas` | `dotnet add package` | `uv add pandas` |
| 설치 없이 도구 한 번 실행 | `npx` | `dotnet tool run` | `uvx` |
| 런타임 버전 고르기 | nvm | `global.json` | `uv python install`, `.python-version` |

실습 프로젝트의 `pyproject.toml`은 다음과 같이 생겼다. `package.json`의 `dependencies`, `devDependencies`와 거의 같은 구조다.

<!-- illustrative -->
```toml
[project]
name = "fablab"
requires-python = ">=3.11,<3.14"
version = "0.1.0"
dependencies = [
    "dagster==1.13.33",
    "dagster-iceberg[pandas]==0.3.14",
    "pandas>=2.2",
    # ...
]

[dependency-groups]
dev = [
    "dagster-dg-cli==1.13.33",
    "dagster-webserver==1.13.33",
    "pytest>=8",
]
```

- `dagster==1.13.33`: 정확히 이 버전. npm의 `"1.13.33"`과 같다.
- `pandas>=2.2`: 2.2 이상. npm의 `">=2.2"`와 같다.
- `dagster-iceberg[pandas]`: 대괄호는 **extra**라고 부른다. 패키지가 미리 정해 둔 선택 기능 묶음을 함께 설치하라는 뜻이다. 여기서는 "pandas로 Iceberg를 읽고 쓰는 기능까지"다.
- `[dependency-groups] dev`: 개발할 때만 필요한 패키지. npm의 `devDependencies`에 해당한다.
- 맨 아래의 `[tool.dg]` 같은 `[tool.이름]` 절은 도구별 설정이다. `package.json`에 `"eslintConfig"`를 넣는 것처럼, 여러 도구가 설정을 `pyproject.toml` 한 파일에 모은다.

### 이 코스의 가상환경은 두 개다

실습 환경에서는 가상환경이 두 곳에 있다. 지금은 개념만 잡고, 실제로 만드는 건 1장 Lab에서 한다.

```mermaid
flowchart LR
    subgraph HOST["Windows 호스트"]
        VS["VS Code"] --> HV["lab/workspace/.venv"]
    end
    subgraph CT["dagster 컨테이너 (Linux)"]
        DG["dg dev, 채점 테스트"] --> CV["/opt/venv"]
    end
    SRC["lab/workspace/src (같은 파일)"] --- VS
    SRC --- DG
```

- **호스트의 `lab/workspace/.venv`**: 1장 Lab에서 각자 `uv`로 직접 만든다. VS Code가 자동완성, 정의로 이동, 타입 검사를 할 때 쓴다. 코드를 실행하지는 않는다.
- **컨테이너의 `/opt/venv`**: Docker 이미지를 만들 때 이미 만들어져 있다. Dagster를 띄우고, asset을 실행하고, 채점 테스트를 돌릴 때는 모두 이쪽을 쓴다.

두 개를 따로 두는 이유는 운영체제가 다르기 때문이다. Windows에서 만든 `.venv`에는 Windows용 실행 파일(`python.exe`)과 Windows용으로 컴파일된 패키지가 들어 있어서 Linux 컨테이너에서는 쓸 수 없다. 그래서 컨테이너는 작업 폴더 밖의 `/opt/venv`를 쓰도록 설정해 두었다. 소스 코드(`src/`)는 같은 파일을 양쪽이 함께 본다.

## 타입 힌트: TypeScript와 비슷하지만 다른 점

Python은 동적 타입 언어지만, 변수와 함수에 **타입 힌트**를 붙일 수 있다. 0장 연습문제의 첫 함수를 보자.

```python
def mean_cd(values: list[float | None]) -> float:
    """None(결측)을 빼고 평균을 구한다."""
    present = [v for v in values if v is not None]
    return sum(present) / len(present)
```

TS로 옮기면 `function meanCd(values: (number | null)[]): number`다. 읽는 법은 TS와 거의 같다.

| Python | TypeScript | C# |
|---|---|---|
| `str`, `int`, `float`, `bool` | `string`, `number`, `boolean` | `string`, `int`, `double`, `bool` |
| `list[str]` | `string[]` | `List<string>` |
| `dict[str, str]` | `Record<string, string>` | `Dictionary<string, string>` |
| `tuple[int, float]` | `[number, number]` | `(int, double)` |
| `str \| None` | `string \| null` | `string?` |
| `-> float` | `: number` (반환 타입) | 메서드 앞의 반환 타입 |

함수 바로 아래의 `"""..."""`는 **docstring**이다. C#의 XML 문서 주석(`/// <summary>`)에 해당하고, 에디터가 마우스를 올렸을 때 보여 준다.

### 실행할 때 검사하지 않는다, 그런데 읽는 쪽이 있다

TS의 타입은 컴파일하면서 지워진다. Python의 타입 힌트도 비슷해서, **Python 자체는 실행할 때 타입을 검사하지 않는다.** `mean_cd("abc")`라고 불러도 함수 안에서 오류가 날 때까지는 아무도 막지 않는다. 타입 검사는 VS Code(Pylance) 같은 도구가 코드를 읽으면서 해 준다. 1장에서 `.venv`를 만드는 이유 중 하나가 이 검사를 받으려는 것이다.

그런데 TS와 결정적으로 다른 점이 하나 있다. Python의 타입 힌트는 지워지지 않고 **실행 중에도 읽을 수 있는 정보로 남는다.** 그래서 라이브러리가 타입 힌트를 읽고 동작을 바꿀 수 있다. Dagster가 바로 그렇게 한다.

- 2장: asset 함수의 반환 타입(`-> pd.DataFrame`)을 UI에 보여 준다.
- 3장: 인자 타입이 `dg.ConfigurableResource`를 상속한 클래스면 "resource를 넣어 달라는 뜻"으로, `dg.Config`를 상속한 클래스면 "실행 설정을 넣어 달라는 뜻"으로 해석한다.

그러니 Dagster 코드에서는 타입 힌트를 "있으면 좋은 주석"이 아니라 **동작에 영향을 주는 선언**으로 생각하는 편이 안전하다.

## 컴프리헨션과 f-string

### 리스트 컴프리헨션: 한 줄짜리 LINQ

위 `mean_cd`의 `[v for v in values if v is not None]`이 **리스트 컴프리헨션**이다. 대괄호 안에 "무엇을 / 어디서 / 어떤 조건으로"를 한 줄에 쓴다.

<!-- illustrative -->
```python
present = [v for v in values if v is not None]
# C#:  var present = values.Where(v => v != null).Select(v => v).ToList();
# TS:  const present = values.filter(v => v !== null).map(v => v);
```

조건만 있으면 `Where`, 앞부분에 계산이 있으면 `Select`다. 연습문제의 다른 함수는 각 값을 True/False로 바꾸는 `Select`만 쓴다.

```python
def in_spec_flags(values: list[float], lsl: float, usl: float) -> list[bool]:
    """값마다 스펙(lsl 이상, usl 이하) 안에 있는지 True/False 목록으로 돌려준다."""
    return [lsl <= v <= usl for v in values]
```

`lsl <= v <= usl`은 오타가 아니다. Python은 비교를 이어 쓸 수 있어서 `lsl <= v and v <= usl`과 같은 뜻이다.

대괄호 대신 중괄호를 쓰면 dict 컴프리헨션이 된다. `{p.name: p for p in paths}`는 C#의 `ToDictionary(p => p.Name)`과 같다.

### 제너레이터 식: 괄호로 감싸면 게으르게 계산한다

대괄호를 소괄호로 바꾸면 **제너레이터 식**이 된다. 결과 리스트를 한꺼번에 만들지 않고, 값이 필요할 때 하나씩 만든다. C# LINQ가 `ToList()`를 부르기 전까지 실행되지 않는 것(지연 실행)과 같다.

<!-- illustrative -->
```python
total = sum(len(f) for f in files)                       # 리스트를 만들지 않고 바로 합계
paths = sorted(str(p) for p in drop_dir().glob("cdsem/*/*/*.csv"))   # 2장의 cd_files
```

함수에 인자로 바로 넘길 때는 괄호를 한 겹만 써도 된다. 2장의 `cd_files` asset에서 이 모양을 다시 만난다.

### f-string: 문자열 보간

```python
def wafer_label(lot_id: str, wafer: int) -> str:
    """("L2026120101", 3) → "L2026120101-W03" """
    return f"{lot_id}-W{wafer:02d}"
```

문자열 앞에 `f`를 붙이면 중괄호 안에 식을 넣을 수 있다. C#의 `$"{lotId}-W{wafer:D2}"`, TS의 `` `${lotId}-W${...}` ``와 같다. 콜론 뒤는 형식 지정자다. `02d`는 "정수(d)를 두 자리(2)로, 빈 자리는 0으로"라는 뜻이다. 소수점 둘째 자리까지 쓰려면 `{cd:.2f}`처럼 쓴다.

### 문자열과 dict 다루기

측정 파일 헤더(`# TOOL=CDSEM-01`)를 읽는 연습문제 ex02의 정답이다.

```python
def parse_header(lines: list[str]) -> dict[str, str]:
    """"# KEY=VALUE" 모양의 줄만 골라 {KEY: VALUE} dict로 만든다. 앞뒤 공백은 지운다."""
    header: dict[str, str] = {}
    for line in lines:
        if line.startswith("# ") and "=" in line:
            key, value = line[2:].split("=", 1)
            header[key.strip()] = value.strip()
    return header
```

- `"=" in line`: 부분 문자열 검사. C#의 `line.Contains("=")`.
- `line[2:]`: **슬라이싱**. 두 번째 글자부터 끝까지. C#의 `line[2..]`, TS의 `line.slice(2)`.
- `split("=", 1)`: 최대 한 번만 자른다. 값에 `=`가 또 들어 있어도 안전하다.
- `key, value = ...`: **언패킹**. 길이 2짜리 결과를 두 변수에 나눠 담는다. C#의 튜플 분해 `var (key, value) = ...`, TS의 구조 분해 `const [key, value] = ...`와 같다.
- `strip()`: 앞뒤 공백 제거. C#의 `Trim()`.

`lab/starter/src/fablab/lib/parsers.py`의 `parse_cd_file`도 이와 거의 같은 코드로 헤더를 읽는다. 2장에서 이 파서를 그대로 쓴다.

## 함수 인자: 키워드, `*`, `**kwargs`

Dagster 코드는 함수를 부를 때 인자 이름을 붙여서 넘기는 경우가 아주 많다. `@dg.asset(group_name="silver", kinds={"iceberg"}, owners=[...])` 같은 모양이다. 이 절의 문법을 알면 그런 코드가 훨씬 덜 낯설다.

### 키워드 인자와 기본값

<!-- illustrative -->
```python
def label(lot_id: str, wafer: int, sep: str = "-") -> str:
    return f"{lot_id}{sep}W{wafer:02d}"

label("L1", 3)                  # 위치로 넘기기
label(wafer=3, lot_id="L1")     # 이름으로 넘기기 (순서 상관없음)
label("L1", 3, sep="_")         # 섞어 쓰기: 위치 인자가 먼저
```

C#의 명명된 인자(`Label(wafer: 3, lotId: "L1")`)와 선택적 매개변수(`string sep = "-"`)를 합쳐 놓은 것과 같다.

기본값에는 한 가지 함정이 있다. 기본값은 **함수를 정의할 때 한 번만** 만들어진다. 그래서 `def f(items=[])`처럼 리스트나 dict를 기본값으로 쓰면, 호출할 때마다 같은 리스트 객체를 함께 쓰게 된다. 이 때문에 Python에서는 기본값을 `None`으로 두고 함수 안에서 새로 만드는 방식을 관례로 쓴다. 아래 `asset_options`의 `kinds=None`이 그 예다.

### `*`: 여기부터는 키워드로만 받는다

```python
def asset_options(group_name: str, *, kinds: set[str] | None = None, **extra) -> dict:
    """asset 옵션 dict를 만든다.

    - group_name: 위치로 받는다
    - kinds: * 뒤에 있으므로 키워드로만 받는다. 없으면 {"iceberg"}
    - 그 밖의 키워드 인자(**extra)는 그대로 합친다
    """
    return {"group_name": group_name, "kinds": kinds or {"iceberg"}, **extra}
```

시그니처 가운데의 홀로 선 `*`는 "이 뒤의 인자는 반드시 이름을 붙여서 넘겨라"라는 표시다. `asset_options("silver", {"pandas"})`처럼 두 번째 값을 위치로 넘기면 `TypeError`가 난다. 인자가 많은 함수에서 순서를 헷갈려 엉뚱한 자리에 값이 들어가는 실수를 막아 준다. Dagster의 데코레이터와 클래스 대부분이 이 방식으로 만들어져 있어서, Dagster 코드에서는 거의 모든 인자를 이름과 함께 넘긴다.

`kinds or {"iceberg"}`는 "`kinds`가 비어 있거나 `None`이면 `{"iceberg"}`"라는 뜻이다. C#의 `kinds ?? new() {"iceberg"}`와 비슷하지만, Python의 `or`는 `None`뿐 아니라 빈 컬렉션도 거짓으로 본다는 점이 다르다.

### `*args`와 `**kwargs`: 남는 인자를 모두 받기

- `*args`: 남는 **위치 인자**를 튜플로 모은다. C#의 `params object[] args`, TS의 `...args`.
- `**kwargs`: 남는 **키워드 인자**를 dict로 모은다. 위 `**extra`가 이것이다. C#에는 딱 맞는 문법이 없고, TS로 치면 마지막 인자로 옵션 객체를 받는 것과 비슷하다.

이름은 관례일 뿐이다. 별표 개수가 뜻을 정한다. `asset_options("silver", owners=["team:fab-data"])`를 부르면 `extra`에는 `{"owners": ["team:fab-data"]}`가 들어온다.

### `**dict`: 펼쳐서 넘기기

별표는 받는 쪽뿐 아니라 **넘기는 쪽**에도 쓸 수 있다. dict 앞에 `**`를 붙이면 그 내용을 키워드 인자로 펼친다. 위 정답의 `{..., **extra}`처럼 dict 안에서 쓰면 다른 dict의 내용을 합친다. JS의 스프레드 문법(`{...obj}`, `f(...args)`)과 같다.

이 문법은 5장 이후 코드에 자주 나온다. 같은 레이어의 asset들이 공통으로 쓰는 옵션을 dict 하나에 모아 두고, 데코레이터마다 펼쳐 넣는다.

<!-- illustrative -->
```python
SILVER = dict(
    group_name="silver",
    kinds={"iceberg", "pandas"},
    owners=["team:fab-data"],
    tags={"layer": "silver"},
)


@dg.asset(key=["silver", "cd_measurements"], description="CD 측정값 정제", **SILVER)
def silver_cd_measurements(...): ...

# 위 데코레이터는 아래와 똑같다.
# @dg.asset(key=[...], description="...", group_name="silver", kinds={...}, owners=[...], tags={...})
```

`dict(group_name="silver", ...)`는 `{"group_name": "silver", ...}`와 같은 dict를 만든다. 키워드 인자 문법으로 dict를 만들 수 있어서 따옴표를 덜 쓰게 된다. 이 패턴 덕분에 Silver asset이 몇 개든 그룹, 소유자, 태그를 한 곳에서 관리할 수 있다.

## 데코레이터: 함수를 감싸는 함수

### attribute처럼 생겼지만 attribute가 아니다

`@dg.asset`은 C#의 `[HttpGet]` attribute나 TS의 `@Component` 데코레이터와 생김새가 비슷하다. 하지만 C# attribute는 **메타데이터를 붙이기만 하고** 메서드 자체는 그대로 둔다. 누군가 리플렉션으로 읽어야 효과가 생긴다.

Python 데코레이터는 다르다. 데코레이터는 **함수를 받아서 다른 무언가를 돌려주는 평범한 함수**이고, `@`는 그걸 부르는 짧은 문법일 뿐이다.

<!-- illustrative -->
```python
@timed
def slow_add(a, b):
    return a + b

# 위 코드는 정확히 아래와 같다.
def slow_add(a, b):
    return a + b
slow_add = timed(slow_add)
```

`def`로 함수를 만든 직후에 `timed(slow_add)`가 실행되고, 그 반환값이 `slow_add`라는 이름에 다시 들어간다. 원래 함수는 사라진 게 아니라 `timed`가 돌려준 새 함수 안에 감싸여 있다. TS 데코레이터도 실제로는 함수라서 이쪽에 더 가깝다.

### 직접 만들어 보기: `@timed`

연습문제 ex03의 정답이다. 함수 실행 시간을 재서 기록하는 데코레이터다.

```python
def timed(func):
    """함수 실행 시간을 재서 wrapper.last_elapsed(초)에 남기는 데코레이터."""

    @functools.wraps(func)  # 원래 함수의 이름과 docstring을 그대로 유지한다
    def wrapper(*args, **kwargs):
        start = time.perf_counter()
        try:
            return func(*args, **kwargs)
        finally:
            wrapper.last_elapsed = time.perf_counter() - start

    wrapper.last_elapsed = None
    return wrapper
```

한 줄씩 보자.

1. `timed`는 함수 `func`를 받는다.
2. 안에서 새 함수 `wrapper`를 만든다. 함수 안에 함수를 만들 수 있고, 안쪽 함수는 바깥 변수(`func`)를 기억한다. C#의 람다가 바깥 변수를 캡처하는 클로저와 같다.
3. `wrapper(*args, **kwargs)`: 어떤 인자가 오든 모두 받아서 `func(*args, **kwargs)`로 그대로 넘긴다. 받을 때는 별표로 모으고, 넘길 때는 별표로 다시 펼친다. 앞 절에서 본 두 문법을 한 줄에서 함께 쓰는 셈이다.
4. `try/finally`: C#과 같다. 원래 함수가 예외를 던져도 시간은 기록한다.
5. `wrapper.last_elapsed = ...`: Python에서는 함수도 객체라서 속성을 붙일 수 있다.
6. 마지막에 `wrapper`를 돌려준다. 이제 `slow_add`라는 이름에는 `wrapper`가 들어 있다.

`@functools.wraps(func)`는 `wrapper`의 이름(`__name__`)과 docstring을 원래 함수 것으로 바꿔 준다. 이게 없으면 `slow_add.__name__`이 `"wrapper"`가 되어 로그나 오류 메시지가 헷갈린다. 데코레이터를 만든다면 늘 붙이는 습관을 들이자.

### 인자를 받는 데코레이터: 데코레이터 팩토리

Dagster 코드에는 `@dg.asset`처럼 인자 없이 쓰는 형태와 `@dg.asset(group_name="silver")`처럼 인자를 주는 형태가 둘 다 나온다. 인자를 주는 형태는 한 단계가 더 있다.

```python
def tagged(**tags):
    """인자를 받는 데코레이터(데코레이터 팩토리). @dg.asset(group_name=...)과 같은 모양이다."""

    def decorator(func):
        func.tags = dict(tags)
        return func

    return decorator
```

`@tagged(layer="silver")`는 두 단계로 실행된다.

1. `tagged(layer="silver")`를 먼저 부른다. 결과는 `decorator`라는 함수다. 이처럼 데코레이터를 만들어 돌려주는 함수를 **데코레이터 팩토리**라고 부른다.
2. 그 `decorator`에 원래 함수를 넣는다. 즉 `build = tagged(layer="silver")(build)`다.

`@dg.asset(group_name="silver")`도 같은 순서다. `dg.asset(group_name="silver")`가 먼저 실행되어 데코레이터를 만들고, 그 데코레이터가 함수를 받아 asset 정의를 만든다. `@dg.asset`처럼 괄호 없이 써도 되는 건 Dagster가 두 경우를 모두 처리하도록 만들어 두었기 때문이다.

### Dagster 데코레이터는 함수를 돌려주지 않는다

`tagged`는 함수에 속성만 붙이고 **함수 자체를 그대로 돌려준다**. 반면 `@dg.asset`은 함수를 받아서 Dagster의 `AssetsDefinition` 객체를 돌려준다. 그래서 asset 함수의 이름에는 더 이상 평범한 함수가 들어 있지 않다. 2장에서 "함수 이름이 asset의 key가 된다"고 할 때 일어나는 일이 이것이다. Dagster는 함수 이름, 인자 이름, 타입 힌트를 읽어서 asset 정의 객체를 만들고, 원래 함수는 그 안에 보관했다가 materialize할 때 부른다.

## `with`: C#의 `using`

파일, DB 연결, 잠금처럼 **다 쓰면 반드시 정리해야 하는 자원**은 C#에서 `using`으로 감싼다. Python에서는 `with`를 쓴다.

```python
def count_data_lines(path: Path) -> int:
    """CD 파일에서 헤더(#)와 컬럼 이름 줄, 빈 줄을 뺀 데이터 줄 수를 센다."""
    with open(path, encoding="utf-8") as f:
        lines = [line.strip() for line in f if line.strip() and not line.startswith("#")]
    return len(lines) - 1  # 첫 줄은 컬럼 이름
```

`with open(...) as f:` 블록을 벗어나는 순간 파일이 닫힌다. 블록 안에서 예외가 나도 닫힌다. C#의 `using var f = File.OpenText(path);`와 같은 역할이다. `for line in f`는 파일을 한 줄씩 읽는다.

### 컨텍스트 매니저 직접 만들기

C#에서 `using`에 쓰려면 `IDisposable`을 구현한다. Python에서 `with`에 쓰려면 `__enter__`와 `__exit__` 두 메서드를 구현한다. 이런 객체를 **컨텍스트 매니저**라고 부른다.

```python
class Stopwatch:
    """with 블록이 걸린 시간을 elapsed(초)에 남긴다. 예외가 나도 기록한다."""

    def __init__(self):
        self.elapsed: float | None = None

    def __enter__(self):
        self._start = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.elapsed = time.perf_counter() - self._start
        return False  # 예외를 삼키지 않고 그대로 올려 보낸다
```

- `__init__`: 생성자. 첫 인자 `self`는 C#의 `this`인데, Python에서는 메서드마다 명시적으로 적는다.
- `__enter__`: `with` 블록에 들어갈 때 불린다. 여기서 돌려준 값이 `as sw`의 `sw`에 들어간다.
- `__exit__`: 블록을 나올 때 **예외가 나도** 불린다. C#의 `Dispose()`에 해당한다. 블록 안에서 예외가 났으면 그 정보가 세 인자로 들어온다. `False`를 돌려주면 예외가 그대로 바깥으로 올라간다.

이름 앞뒤에 밑줄 두 개가 붙은 메서드(`__init__`, `__enter__`)를 Python에서는 "던더(dunder) 메서드"라고 부른다. 문법이나 내장 함수가 정해진 이름으로 부르는 메서드라는 뜻이다. C#의 연산자 오버로드나 `IDisposable.Dispose`처럼 약속된 이름이라고 생각하면 된다.

3장에서 만드는 MES DB resource는 `with psycopg.connect(...) as conn:`으로 DB에 연결한다. 쿼리가 끝나면 연결이 자동으로 닫힌다.

## `yield`: C#의 `yield return`

C#에서 `IEnumerable<T>`를 돌려주는 메서드 안에 `yield return`을 쓰면, 결과를 한꺼번에 만들지 않고 호출하는 쪽이 하나씩 꺼낼 때마다 하나씩 만든다. Python의 `yield`도 정확히 같다. 함수 안에 `yield`가 하나라도 있으면 그 함수는 **제너레이터 함수**가 된다.

```python
def iter_defects(lines: Iterable[str]) -> Iterator[tuple[int, float, float, float, str]]:
    """KLARF 비슷한 줄 목록에서 DefectList와 ";" 사이의 결함 줄을 하나씩 돌려준다."""
    inside = False
    for line in lines:
        line = line.strip()
        if line == "DefectList":
            inside = True
        elif inside and line.startswith(";"):
            return
        elif inside and line:
            defect_id, x, y, size, cls = line.split()
            yield int(defect_id), float(x), float(y), float(size), cls
```

- 반환 타입 `Iterator[...]`는 C#의 `IEnumerator<T>`/`IEnumerable<T>`, TS의 `Generator<T>`에 해당한다.
- `yield int(defect_id), ...`: 튜플 하나를 내보내고 **여기서 멈춘다.** 호출한 쪽이 다음 값을 요청하면 이 줄 다음부터 다시 실행된다.
- `return`: 제너레이터를 끝낸다. C#의 `yield break`.
- `elif`: `else if`를 줄인 Python 키워드다.

호출하는 쪽은 `for d in iter_defects(lines):`처럼 반복하거나, `list(...)`로 한꺼번에 모으거나, `next(gen)`으로 하나만 꺼낸다. 큰 파일을 줄 단위로 처리할 때 메모리를 아끼려고 많이 쓴다.

Dagster에서는 `yield`가 "결과를 하나씩 보고한다"는 뜻으로도 쓰인다.

- 5장: asset 여러 개를 한 함수에서 만드는 `multi_asset`이 테이블마다 `yield dg.Output(...)`을 내보낸다.
- 8장: sensor가 실행할 run마다 `yield dg.RunRequest(...)`를 내보낸다.
- 9장: asset이 데이터와 품질 검사 결과를 차례로 `yield`한다.

## dataclass와 pydantic: C#의 record

### dataclass

값을 담는 작은 클래스를 만들 때 C#에서는 `record`를 쓴다. Python에서는 `@dataclass` 데코레이터를 쓴다.

```python
@dataclass(frozen=True)
class Measurement:
    lot_id: str
    wafer: int
    site: int
    cd_nm: float

    def is_in_spec(self, lsl: float, usl: float) -> bool:
        return lsl <= self.cd_nm <= usl

    @classmethod
    def from_row(cls, row: dict[str, str]) -> "Measurement":
        """문자열 dict(CSV 한 줄)를 타입이 맞는 Measurement로 바꾼다."""
        return cls(lot_id=row["LOT"], wafer=int(row["WAFER"]), site=int(row["SITE"]), cd_nm=float(row["CD_NM"]))
```

C#으로 옮기면 `public record Measurement(string LotId, int Wafer, int Site, double CdNm);`과 거의 같다.

- 클래스 본문에 `이름: 타입`만 적으면 필드가 된다. `@dataclass`가 이 선언을 읽어서 생성자(`__init__`), 값 비교(`__eq__`), 보기 좋은 문자열 표현(`__repr__`)을 자동으로 만들어 준다. 여기서도 **라이브러리가 타입 힌트를 읽는다**는 점을 눈여겨보자.
- `frozen=True`: 만든 뒤에 필드를 바꿀 수 없다. C# record의 `init` 전용 속성과 같다.
- 같은 값을 가진 두 객체는 `==`로 비교하면 같다고 나온다. C# record의 값 동등성과 같다.
- `@classmethod`: 인스턴스가 아니라 클래스에 붙는 메서드다. 첫 인자 `cls`에 클래스 자신이 들어온다. C#의 정적 팩토리 메서드(`static Measurement FromRow(...)`)처럼 쓴다.
- 반환 타입을 `"Measurement"`처럼 따옴표로 감싼 이유는, 클래스를 정의하는 중이라 아직 그 이름이 없기 때문이다.

dataclass는 타입을 **검사하지 않는다.** `Measurement(lot_id="L1", wafer="03", site=5, cd_nm=45.2)`라고 해도 `wafer`에 문자열이 그대로 들어간다. 그래서 `from_row`에서 `int(...)`, `float(...)`로 직접 바꿔 준다.

### pydantic: 타입을 검사하고 변환해 주는 모델

[pydantic](https://docs.pydantic.dev/)은 생김새는 dataclass와 같지만, 객체를 만들 때 **타입을 검사하고 가능하면 변환까지 해 준다.** 웹 API의 요청 본문을 C# 클래스로 바인딩하면서 검증하는 ASP.NET Core 모델 바인딩과 비슷하다.

Dagster의 설정 클래스는 모두 pydantic 모델이다. 3장에서 만드는 실행 설정 클래스를 미리 보자.

<!-- illustrative -->
```python
class MeasurementFilter(dg.Config):
    """실행할 때 고를 수 있는 값. 비워 두면 전체 파일을 읽는다."""

    tool: str | None = None  # 예: "CDSEM-01"
    day: str | None = None  # 예: "2026-12-01"
```

`dg.Config`를 상속하고 필드를 선언했을 뿐인데, Dagster는 이 선언을 읽어서 UI에 설정 입력 화면을 만들고, 사용자가 넣은 값이 타입에 맞는지 실행 전에 검사한다. 3장의 `dg.ConfigurableResource`도 같은 방식이다. "필드와 타입을 선언하면 라이브러리가 나머지를 해 준다"는 감각을 이 절에서 잡아 두면 된다.

## pandas 맛보기

이 코스의 asset은 대부분 pandas **DataFrame**을 주고받는다. DataFrame은 메모리에 올린 표다. C#의 `DataTable`이나 SQL 결과 집합을 떠올리면 된다. 컬럼마다 이름과 타입이 있고, 행은 번호(인덱스)로 구분한다.

<!-- illustrative -->
```python
import pandas as pd

df = pd.DataFrame({
    "lot_id": ["L1", "L1", "L2"],
    "wafer_id": ["01", "02", "01"],
    "cd_nm": [45.1, 46.3, 44.8],
})

df["cd_nm"]                                   # 컬럼 하나 (Series)
df[df["cd_nm"] > 45]                          # WHERE cd_nm > 45
df.groupby("lot_id", as_index=False).agg(cd_mean=("cd_nm", "mean"))   # GROUP BY lot_id, AVG(cd_nm)
df.merge(lots, on="lot_id", how="left")       # LEFT JOIN lots USING (lot_id)
len(df)                                       # 행 수
```

자주 쓰는 연산을 SQL과 나란히 놓으면 다음과 같다.

| pandas | SQL | C# LINQ |
|---|---|---|
| `df[df["cd_nm"] > 45]` | `WHERE cd_nm > 45` | `Where(r => r.CdNm > 45)` |
| `df[["lot_id", "cd_nm"]]` | `SELECT lot_id, cd_nm` | `Select(r => new { r.LotId, r.CdNm })` |
| `df.groupby("lot_id").agg(...)` | `GROUP BY lot_id` | `GroupBy(r => r.LotId)` |
| `df.merge(other, on="lot_id", how="left")` | `LEFT JOIN ... USING (lot_id)` | `GroupJoin` |
| `pd.concat([a, b])` | `UNION ALL` | `Concat` |

`df[df["cd_nm"] > 45]`는 처음 보면 이상하다. 안쪽 `df["cd_nm"] > 45`가 행마다 True/False가 들어 있는 컬럼을 만들고, 바깥 `df[...]`가 True인 행만 고른다. pandas는 이렇게 "컬럼 전체에 한 번에 연산하는" 방식을 쓴다. 반복문으로 한 행씩 처리하는 것보다 훨씬 빠르다.

4장부터는 DataFrame이 Iceberg 테이블로 저장된다. 그 아래에서는 **Apache Arrow**(pyarrow)라는 열 단위 메모리 형식이 쓰인다. pandas와 Iceberg 사이의 변환은 Dagster의 IO manager가 맡으므로, 우리는 DataFrame만 다루면 된다.

## 정리

- 파일 하나가 모듈, `__init__.py`가 있는 폴더가 패키지다. import하면 파일이 위에서부터 한 번 실행되고, Dagster는 이 성질을 이용해 `defs/` 폴더의 정의를 모은다.
- 가상환경(`.venv`)은 프로젝트 전용 패키지 폴더다. uv는 npm·NuGet 역할을 하고, `pyproject.toml`은 `package.json`·`.csproj`에 해당한다. 이 코스에서는 VS Code가 쓰는 호스트 `.venv`와 코드를 실행하는 컨테이너 `/opt/venv`가 따로 있다.
- 타입 힌트는 Python이 실행 중에 검사하지는 않지만, Dagster와 pydantic은 이걸 읽고 동작을 정한다.
- 컴프리헨션은 한 줄짜리 LINQ, 제너레이터 식은 지연 실행되는 LINQ, f-string은 C#의 `$""`다.
- 키워드 인자, `*`(키워드 전용), `**kwargs`(남는 키워드 모으기), `**dict`(펼치기)를 알면 `@dg.asset(..., **SILVER)` 같은 코드를 읽을 수 있다.
- 데코레이터는 attribute가 아니라 함수를 감싸는 함수다. `@dg.asset(...)`은 데코레이터 팩토리이고, 결과로 asset 정의 객체를 돌려준다.
- `with`는 C#의 `using`, `yield`는 C#의 `yield return`이다.
- dataclass는 C#의 record, pydantic은 타입 검사까지 하는 record다. `dg.Config`와 `dg.ConfigurableResource`는 pydantic 모델이다.
- DataFrame은 메모리의 표다. SQL로 바꿔 읽으면 쉽다.

## 더 읽을거리

- Python 공식 자습서(한국어): [The Python Tutorial](https://docs.python.org/ko/3.13/tutorial/index.html) — 4장(제어 흐름, 함수 인자), 5장(자료 구조, 컴프리헨션), 6장(모듈), 9장(클래스, 제너레이터)
- Python 공식 문서: [데코레이터 용어 설명](https://docs.python.org/ko/3.13/glossary.html#term-decorator), [with 문](https://docs.python.org/ko/3.13/reference/compound_stmts.html#the-with-statement), [dataclasses](https://docs.python.org/ko/3.13/library/dataclasses.html)
- uv 문서: [Working on projects](https://docs.astral.sh/uv/guides/projects/)
- pydantic 문서: [Models](https://docs.pydantic.dev/latest/concepts/models/)
- pandas 문서: [10 minutes to pandas](https://pandas.pydata.org/docs/user_guide/10min.html), [Comparison with SQL](https://pandas.pydata.org/docs/getting_started/comparison/comparison_with_sql.html)
- Dagster 문서: [Quickstart](https://dagster.io/docs/getting-started/quickstart) — 1장에서 다시 보지만, Dagster 코드에 Python 문법이 어떻게 쓰이는지 미리 훑어보기 좋다

## Lab

[0장 Lab: Python 연습문제 7개 풀기](../lab/exercises/ch00/README.md)
