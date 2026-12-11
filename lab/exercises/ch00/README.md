# 0장 Lab: Python 연습문제 7개 풀기

## 목표

Dagster 코드에 자주 나오는 Python 문법을 측정 데이터 예제로 직접 써 봅니다. Dagster는 아직 쓰지 않습니다. 순수 Python 함수 7묶음의 `TODO`를 채우고, pytest로 채점합니다.

| 파일 | 연습하는 문법 | 책의 절 |
|---|---|---|
| `ex01_basics.py` | 리스트 컴프리헨션, f-string, 비교 이어 쓰기 | [컴프리헨션과 f-string](../../../book/00-python-101.md#컴프리헨션과-f-string) |
| `ex02_header.py` | 문자열 메서드, 슬라이싱, 언패킹, dict | [문자열과 dict 다루기](../../../book/00-python-101.md#문자열과-dict-다루기) |
| `ex03_decorator.py` | 데코레이터, 데코레이터 팩토리 | [데코레이터](../../../book/00-python-101.md#데코레이터-함수를-감싸는-함수) |
| `ex04_with.py` | `with`, 컨텍스트 매니저 | [`with`](../../../book/00-python-101.md#with-c의-using) |
| `ex05_yield.py` | `yield`, 제너레이터 | [`yield`](../../../book/00-python-101.md#yield-c의-yield-return) |
| `ex06_dataclass.py` | dataclass, `@classmethod` | [dataclass와 pydantic](../../../book/00-python-101.md#dataclass와-pydantic-c의-record) |
| `ex07_kwargs.py` | 키워드 전용 인자(`*`), `**kwargs`, dict 펼치기 | [함수 인자](../../../book/00-python-101.md#함수-인자-키워드--kwargs) |

## 시작 상태

연습문제는 실습 환경의 컨테이너 안에서 채점합니다. 그래서 실습 환경이 먼저 떠 있어야 합니다.

**이미 1장 Lab까지 해 봤다면** 컨테이너만 켜져 있으면 됩니다. `lab/workspace/py101/` 폴더가 있는지 확인하세요.

**처음이라면** 저장소 루트에서 PowerShell을 열고 다음 명령을 차례로 실행합니다. 각 명령이 무슨 일을 하는지는 1장에서 자세히 다루니, 지금은 따라 치기만 하면 됩니다. 처음 한 번은 이미지를 만드느라 몇 분 걸립니다.

```powershell
cd lab
docker compose up -d
docker compose exec dagster bash /lab/scripts/start.sh
docker compose restart dagster
```

`start.sh`가 `lab/starter`를 `lab/workspace`로 복사하면서 연습문제 폴더 `lab/workspace/py101/`도 함께 만듭니다. 이미 작업 공간이 있는데 `py101`만 없으면 `start.sh`를 한 번 더 실행하세요. 기존 작업은 건드리지 않고 `py101`만 채워 넣습니다.

Git Bash를 쓴다면 명령 앞에 `MSYS_NO_PATHCONV=1`을 붙이세요(이유는 1장 Lab에 있습니다).

## 단계

### 1. 채점부터 한 번 돌려 보기

아무것도 고치지 않은 상태에서 채점을 돌립니다.

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch00
```

`NotImplementedError: TODO`가 잔뜩 나오면서 `14 failed`가 보이면 정상입니다. 이제 하나씩 통과시켜 갑니다.

특정 연습문제의 테스트만 돌리고 싶으면 `-k` 뒤에 테스트 이름의 일부를 적습니다. `test.sh`는 뒤에 붙인 옵션을 pytest에 그대로 넘깁니다.

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch00 -k "mean_cd or wafer_label or in_spec"
```

| 연습문제 | `-k`에 넣을 값 |
|---|---|
| ex01 | `"mean_cd or wafer_label or in_spec"` |
| ex02 | `parse_header` |
| ex03 | `"timed or tagged"` |
| ex04 | `"stopwatch or count_data"` |
| ex05 | `iter_defects` |
| ex06 | `measurement` |
| ex07 | `asset_options` |

### 2. 파일 열기

VS Code에서 **저장소 최상위 폴더**(`learn-dagster`)를 연 상태로, 탐색기에서 `lab/workspace/py101/` 폴더를 펼칩니다. 이 폴더만 따로 열지 않습니다. 저장소의 VS Code 설정(`.vscode/`)이 최상위 폴더를 기준으로 잡혀 있기 때문입니다.

이 폴더는 저장소(git)에는 없습니다. "시작 상태"에서 실행한 `start.sh`가 `lab/starter/py101/`을 복사해 만든 **내 작업용 사본**입니다. 여기서 고친 내용이 `git pull`과 충돌하지 않도록 `lab/workspace/` 전체를 `.gitignore`에 넣어 두었습니다. 그래서 `git status`에 나타나지 않는 것이 정상입니다. 폴더가 없으면 "시작 상태"의 `start.sh`를 다시 실행하세요. 원본 템플릿(`lab/starter/py101/`)은 고치지 않습니다.

파일마다 함수의 docstring에 조건과 힌트가 적혀 있습니다. `raise NotImplementedError("TODO")` 줄을 지우고 그 자리에 코드를 씁니다.

`.venv`는 1장 Lab에서 만듭니다. 그 전에는 VS Code가 import에 밑줄을 그을 수도 있지만, 이 연습문제는 표준 라이브러리만 쓰므로 채점에는 영향이 없습니다.

### 3. ex01: 컴프리헨션과 f-string

- `mean_cd`: `None`을 빼고 평균을 구합니다. 리스트 컴프리헨션으로 거른 뒤 `sum() / len()`.
- `wafer_label`: `("L2026120101", 3)`을 `"L2026120101-W03"`으로. f-string의 `{wafer:02d}`.
- `in_spec_flags`: 값마다 `lsl <= v <= usl`인지 True/False 목록으로.

### 4. ex02: 헤더 읽기

- `parse_header`: `"# KEY=VALUE"` 모양의 줄만 골라 dict로 만듭니다. 컬럼 이름 줄(`SITE,X_MM,...`)처럼 `# `로 시작하지 않는 줄은 건너뜁니다.
- 키와 값의 앞뒤 공백은 지웁니다. 테스트에는 `"# LOT = L1 "`처럼 공백이 섞인 줄이 들어 있습니다.

### 5. ex03: 데코레이터

- `timed`: `wrapper` 안에서 시작 시각을 재고, 원래 함수를 부르고, 걸린 시간을 `wrapper.last_elapsed`에 남깁니다. 원래 함수의 반환값을 그대로 돌려줘야 합니다.
- `tagged(**tags)`: 함수를 받는 안쪽 함수(`decorator`)를 만들어 돌려줍니다. 안쪽 함수는 `func.tags`에 dict를 붙이고 함수를 그대로 돌려줍니다.

`@functools.wraps(func)`는 이미 들어 있습니다. 지우지 마세요. 테스트가 함수 이름과 docstring이 유지되는지 확인합니다.

### 6. ex04: `with`

- `Stopwatch.__enter__`: 시작 시각을 저장하고 `self`를 돌려줍니다.
- `Stopwatch.__exit__`: `elapsed`를 계산하고 `False`를 돌려줍니다. 블록 안에서 예외가 나도 `elapsed`가 기록돼야 합니다.
- `count_data_lines`: `with open(path, encoding="utf-8") as f:`로 파일을 열고, `#`로 시작하는 줄과 빈 줄을 뺀 뒤, 컬럼 이름 줄 하나를 더 뺍니다.

### 7. ex05: `yield`

- `iter_defects`: `DefectList` 줄을 만나면 그다음 줄부터 결함 줄로 봅니다. `;`로 시작하는 줄을 만나면 끝냅니다.
- 결함 줄 `"1 10.0 -5.0 0.12 PARTICLE"`을 `(1, 10.0, -5.0, 0.12, "PARTICLE")`로 바꿔 `yield`합니다.
- 리스트를 만들어 `return`하면 안 됩니다. 테스트가 `next()`로 첫 값만 꺼내 보면서 제너레이터인지 확인합니다.

### 8. ex06: dataclass

- 클래스 본문에 필드 4개(`lot_id: str`, `wafer: int`, `site: int`, `cd_nm: float`)를 선언합니다. 메서드보다 위에 둡니다.
- `is_in_spec`: `cd_nm`이 스펙 안에 있는지.
- `from_row`: 문자열 dict를 받아 `int(...)`, `float(...)`로 바꾼 뒤 `cls(...)`로 만듭니다.

### 9. ex07: 키워드 인자

- 시그니처를 `(group_name, *, kinds=None, **extra)`로 바꿉니다.
- `kinds`가 없으면 `{"iceberg"}`를 씁니다.
- 결과 dict에 `**extra`를 펼쳐 넣습니다.

### 10. 전체 채점

모든 연습문제를 채웠으면 처음 명령으로 전체를 채점합니다.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch00
```

채점 테스트(`lab/tests/ch00/test_py101.py`)가 확인하는 것:

- ex01: 결측을 뺀 평균, `W03`처럼 두 자리로 채운 웨이퍼 라벨, 스펙 경계값(42.0, 48.0)을 포함하는 판정
- ex02: `#`로 시작하는 줄만 골라 공백을 지운 dict
- ex03: `@timed`가 반환값, 함수 이름, docstring을 유지하고 시간을 기록하는지 / `@tagged(...)`가 `tags` 속성을 붙이는지
- ex04: `Stopwatch`가 정상 종료와 예외 상황 모두에서 시간을 기록하는지 / 데이터 줄 수
- ex05: 결함 줄을 튜플로 돌려주는지, 그리고 제너레이터(`next()`로 하나씩 꺼낼 수 있음)인지
- ex06: `from_row`가 타입을 바꾸는지, 값이 같으면 `==`가 참인지, `frozen`이라 값을 바꿀 수 없는지
- ex07: 기본값과 `**extra`를 합치는지, `kinds`를 위치 인자로 넘기면 `TypeError`가 나는지

`14 passed`가 나오면 끝입니다.

## 막히면

- **`ModuleNotFoundError: No module named 'py101'`** → `lab/workspace/py101/` 폴더가 없는 경우입니다. `docker compose exec dagster bash /lab/scripts/start.sh`를 다시 실행하세요.
- **함수를 조금씩 실행해 보고 싶습니다** → 컨테이너의 Python 대화형 셸을 열고 직접 불러 보세요. 작업 폴더가 `/lab/workspace`라서 바로 import됩니다.

  ```powershell
  docker compose exec dagster python
  ```

  ```
  >>> from py101.ex01_basics import wafer_label
  >>> wafer_label("L1", 3)
  ```

  파일을 고친 뒤에는 셸을 끄고(`exit()`) 다시 여세요. 이미 import한 모듈은 다시 읽지 않기 때문입니다.
- **ex03의 `last_elapsed`가 `None`입니다** → `wrapper` 안에서 `wrapper.last_elapsed = ...`로 기록했는지 보세요. `try/finally`를 쓰면 예외가 나도 기록됩니다.
- **ex05 테스트 `test_iter_defects_is_lazy`만 실패합니다** → 결과를 리스트에 모아 `return`하고 있을 가능성이 큽니다. 한 줄 처리할 때마다 `yield`하세요.
- **ex07에서 `TypeError` 테스트가 실패합니다** → 시그니처에 홀로 선 `*`가 빠지지 않았는지 보세요.
- 정답: [`lab/solutions/ch00/py101/`](../../solutions/ch00/py101/). 정답이 채점을 통과하는지는 `docker compose exec dagster bash /lab/scripts/test.sh ch00 --solution`으로 확인할 수 있습니다.

## 더 해 보기

- `timed`를 데코레이터 팩토리로 바꿔 보세요. `@timed(unit="ms")`처럼 단위를 받아 밀리초로 기록하게 만듭니다. `tagged`와 같은 구조가 됩니다.
- `iter_defects`를 써서 `lab/drop/inspection/` 아래 KLARF 파일 하나의 결함 수를 세 보세요. `with open(...)`과 함께 쓰면 파일 전체를 메모리에 올리지 않고 셀 수 있습니다.
- `Measurement`를 pydantic `BaseModel`로 바꿔 보세요(`from pydantic import BaseModel`). `Measurement(lot_id="L1", wafer="03", site="5", cd_nm="45.2")`처럼 문자열을 넣어도 타입이 바뀌는지 확인해 보세요. 이게 3장의 `dg.Config`가 동작하는 방식입니다.
