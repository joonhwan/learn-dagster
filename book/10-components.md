# 10장. Components와 실무 프로젝트 구조

> 9장까지 Bronze 측정 asset 두 개를 Python으로 거의 똑같이 두 번 썼다. 장비 종류가 열 개, 스무 개로 늘어나면 이 방식은 버티지 못한다. 이 장에서는 "장비 파일 수집기"를 Component 하나로 만들고, 새 장비 종류를 YAML 파일 한 장으로 추가하는 구조로 바꾼다. 끝으로 큰 Dagster 프로젝트가 어떻게 나뉘는지 살펴본다.

## 이 장에서 배우는 것

- 같은 모양의 asset이 반복될 때 쓸 수 있는 선택지(복사, 팩토리 함수, Component)와 차이
- `dg.Component`, `dg.Model`, `dg.Resolvable`로 커스텀 Component를 만들고 `build_defs`에서 asset을 만들어 내는 방법
- `defs.yaml`로 Component 인스턴스를 선언하고, `dg check defs`로 YAML까지 검사하는 방법
- `[tool.dg]`의 `registry_modules`와 `dg list components`, `dg scaffold defs`로 Component를 찾고 쓰는 방법
- 프로젝트, 코드 로케이션, defs 폴더 구성 같은 큰 프로젝트의 구조. dagster-open-platform 읽기

## 같은 모양의 asset이 계속 늘어난다

[9장](09-reliability.md)의 `defs/bronze/measurements.py`에는 asset이 두 개 있었다. `bronze_cd_measurements`와 `bronze_defects`다. 두 함수를 나란히 놓고 보면 다른 곳은 몇 군데뿐이다.

| 달라지는 것 | CD-SEM | 결함 검사 |
|---|---|---|
| asset key | `bronze/cd_measurements` | `bronze/defects` |
| drop 아래 폴더 | `cdsem` | `inspection` |
| 파서 | `parse_cd_file` | `parse_klarf_file` |
| 원천 asset | `source/cdsem_files` | `source/inspection_files` |
| 빈 값이 없어야 하는 컬럼 | `cd_nm` | `defect_class` |
| 체크 이름 | `cd_values_present` | `defect_class_present` |

나머지(파티션, pool, 메타데이터, 태그, 소유자, 체크를 내보내는 방식)는 모두 같다. 실제 팹에는 CD-SEM과 결함 검사 말고도 오버레이, 막 두께, 파티클 카운터 같은 계측 장비가 수십 종 있다. 우리 팀이 앞으로 옮길 데이터도 대부분 "어느 폴더의 파일을 어떤 파서로 읽어 어느 Bronze 테이블에 넣는다"는 같은 모양일 것이다.

이렇게 같은 모양이 반복될 때 선택지는 세 가지다.

| 방법 | 새 장비 종류를 추가하려면 | 장단점 |
|---|---|---|
| 복사해서 붙여 넣기 | asset 함수를 하나 더 복사하고 몇 군데 고친다 | 쉽지만, 공통 규칙(예: 9장의 체크)을 바꿀 때 모든 복사본을 고쳐야 한다 |
| 팩토리 함수 | asset을 만들어 돌려주는 Python 함수를 한 번 더 호출한다 | 중복은 사라지지만, 설정이 Python 코드 안에 있다 |
| Component | YAML 파일을 한 장 추가한다 | 설정과 구현이 나뉜다. `dg`가 YAML을 검사하고 목록을 보여 준다 |

팩토리 함수는 이런 모양이다.

<!-- illustrative -->
```python
def make_bronze_ingest(key: str, folder: str, parser: str, ...) -> dg.AssetsDefinition:
    @dg.asset(key=key, ...)
    def _ingest(context, drop_zone: DropZone):
        ...
    return _ingest

bronze_cd = make_bronze_ingest("bronze/cd_measurements", "cdsem", "cdsem", ...)
bronze_defects = make_bronze_ingest("bronze/defects", "inspection", "klarf", ...)
```

함수가 함수를 만들어 돌려주는 패턴이다. 이것만으로도 중복은 충분히 없앨 수 있다. Component는 여기서 한 걸음 더 나간다. "무엇을 만들지"(설정)는 YAML로, "어떻게 만들지"(구현)는 Python 클래스로 나누고, 그 경계를 Dagster 도구(`dg`)가 알게 만든다. 그러면 Python을 잘 모르는 동료도 YAML 한 장으로 새 장비를 추가할 수 있고, 잘못 쓴 YAML은 `dg check defs`가 잡아 준다.

## Component는 YAML을 Definitions로 바꾸는 클래스다

Component를 한 문장으로 줄이면 "**설정 값을 받아서 Definitions(asset, check, sensor 등)를 만들어 돌려주는 클래스**"다. 동작 순서는 다음과 같다.

```mermaid
flowchart LR
    Y["defs/bronze/cdsem/defs.yaml"] -->|"type, attributes"| C["MeasurementFileIngest 객체"]
    C -->|"build_defs()"| D["Definitions (asset 1개 + check 1개)"]
    D --> L["load_from_defs_folder가 다른 정의와 합침"]
```

1. `load_from_defs_folder`가 `defs/` 아래를 훑다가 `defs.yaml` 파일을 만난다.
2. YAML의 `type`에 적힌 클래스를 찾고, `attributes`의 값으로 그 클래스의 객체를 만든다.
3. 그 객체의 `build_defs()`를 호출한다. 여기서 asset이 만들어진다.
4. 돌려받은 Definitions를 Python 파일에서 찾은 다른 정의들과 합친다.

[2장](02-first-assets.md)에서 `definitions.py`의 `load_from_defs_folder`가 Python 파일을 자동으로 모은다고 했다. 같은 함수가 `defs.yaml`도 모은다. 그래서 `definitions.py`는 2장 이후로 한 줄도 바뀌지 않았다.

ASP.NET Core에 빗대면, `appsettings.json`의 한 구역을 옵션 클래스에 바인딩하고, 그 옵션으로 서비스를 등록하는 확장 메서드(`services.AddXxx(options)`)를 만든 것과 비슷하다. 설정 파일 하나를 더 쓰면 서비스가 하나 더 등록되는 구조다.

## 측정 파일 수집기 Component 읽기

10장의 Component는 `lab/solutions/ch10/src/fablab/components/measurement_ingest.py`에 있다. 위에서부터 읽어 보자.

### import와 파서 표

```python
from typing import Literal

import dagster as dg
import pandas as pd

from fablab.defs.resources import DropZone
from fablab.lib.lake import lake_pool
from fablab.lib.metadata import table_metadata
from fablab.lib.parsers import empty_cd_frame, empty_klarf_frame, parse_cd_file, parse_klarf_file
from fablab.partitions import daily_partitions

PARSERS = {
    "cdsem": (parse_cd_file, empty_cd_frame),
    "klarf": (parse_klarf_file, empty_klarf_frame),
}
```

`PARSERS`는 파서 이름을 (파서 함수, 빈 표를 만드는 함수) 짝에 연결한 딕셔너리다. Python에서는 함수도 값이라서 딕셔너리에 그대로 넣을 수 있다. C#이라면 `Dictionary<string, (Func<Path, DataFrame>, Func<DataFrame>)>`쯤 된다. YAML에는 함수를 적을 수 없으므로, YAML에는 이름(`cdsem`)만 적고 Python에서 이 표로 함수를 찾는다.

### 클래스 선언과 필드

```python
class MeasurementFileIngest(dg.Component, dg.Model, dg.Resolvable):
    """drop 폴더의 측정 파일을 날짜 파티션 단위로 읽어 Bronze Iceberg 테이블에 적재한다."""

    asset_key: str
    folder: str
    parser: Literal["cdsem", "klarf"]
    source_key: str
    required_column: str
    check_name: str
    description: str = ""
```

부모 클래스가 셋이다. Python은 다중 상속을 허용하는데, 여기서는 C#의 "기반 클래스 하나 + 인터페이스 여러 개"처럼 역할을 하나씩 더하는 용도로 쓴다.

| 부모 | 하는 일 | C#·TS로 치면 |
|---|---|---|
| `dg.Component` | "나는 Component다". `build_defs()`를 구현해야 한다 | 추상 기반 클래스 |
| `dg.Model` | 필드 선언만으로 생성자와 타입 검증이 생긴다(pydantic 모델) | 검증이 붙은 `record`, TS 인터페이스 + zod 스키마 |
| `dg.Resolvable` | YAML의 `attributes`를 읽어 이 클래스의 객체를 만들 수 있게 한다 | 설정 바인더(`IOptions<T>` 바인딩) |

필드는 YAML에서 받을 설정 값이다.

- `asset_key: str`: 만들 Bronze 테이블의 key. `bronze/cd_measurements`처럼 `/`로 구분한 문자열로 받는다.
- `parser: Literal["cdsem", "klarf"]`: `Literal`은 "이 값들 중 하나만 된다"는 타입이다. TS의 `"cdsem" | "klarf"` 유니언 리터럴 타입과 같다. YAML에 `parser: sem`처럼 다른 값을 적으면 객체를 만드는 단계에서 오류가 난다.
- `description: str = ""`: 기본값이 있는 필드는 YAML에서 생략할 수 있다. 나머지는 필수다.

### build_defs: 설정으로 asset 만들기

```python
    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        parse, empty = PARSERS[self.parser]
        key = dg.AssetKey.from_user_string(self.asset_key)
        folder, column, check_name = self.folder, self.required_column, self.check_name

        @dg.asset(
            key=key,
            deps=[dg.AssetKey.from_user_string(self.source_key)],
            description=self.description or f"drop/{folder}의 측정 파일을 원본 그대로 적재한 Bronze 테이블",
            group_name="bronze",
            partitions_def=daily_partitions,
            metadata={"partition_expr": "drop_date"},
            kinds={"iceberg", "pandas"},
            owners=["team:fab-data"],
            tags={"layer": "bronze"},
            pool=lake_pool(*key.path),
            check_specs=[dg.AssetCheckSpec(check_name, asset=key, blocking=True,
                                           description=f"{column} 컬럼에 빈 값이 없어야 한다")],
        )
```

- `parse, empty = PARSERS[self.parser]`: 딕셔너리에서 꺼낸 짝을 변수 두 개에 나눠 담는다(튜플 풀기). C#의 `var (parse, empty) = ...` 분해와 같다.
- `dg.AssetKey.from_user_string(...)`: `"bronze/cd_measurements"` 문자열을 `AssetKey(["bronze", "cd_measurements"])`로 바꾼다. YAML에서는 리스트보다 문자열이 쓰기 편해서 이렇게 받았다.
- `folder, column, check_name = self.folder, ...`: 안쪽 asset 함수가 쓸 값을 지역 변수로 꺼내 둔다. 안쪽 함수는 이 변수들을 클로저로 붙잡는다(JS의 클로저와 같다). asset 함수 본문이 `self` 전체에 기대지 않고 필요한 값만 쓰도록 해서 읽기 쉽게 만든 것이다.
- `lake_pool(*key.path)`: `*`는 리스트를 풀어서 인자 여러 개로 넘긴다. JS의 스프레드 `lakePool(...key.path)`, C#의 `params` 배열에 넘기는 것과 같다. 결과는 9장까지와 똑같은 `lake__bronze__cd_measurements`다.
- `check_specs=[...]`: 9장의 blocking check를 그대로 옮겼다. 체크 이름과 검사할 컬럼만 설정에서 받는다.

데코레이터의 나머지 인자는 9장의 `BRONZE` 설정 묶음과 같다. 9장까지 Python 파일 위쪽에 있던 공통 설정이 이제 Component 안으로 들어왔다. 공통 규칙을 바꾸고 싶으면 이 한 곳만 고치면 모든 장비 종류에 적용된다.

### 안쪽 asset 함수

```python
        def _ingest(context: dg.AssetExecutionContext, drop_zone: DropZone):
            day = context.partition_key
            files = drop_zone.files(folder, day)
            frames = [parse(p) for p in files]
            df = pd.concat(frames, ignore_index=True) if frames else empty()
            df["drop_date"] = pd.Series(pd.Timestamp(day), index=df.index, dtype="datetime64[us]")
            df["ingested_at"] = pd.Series(pd.Timestamp.now().floor("s"), index=df.index, dtype="datetime64[us]")
            missing = int(df[column].isna().sum())
            context.log.info(f"{day}: 파일 {len(files)}개, {len(df)}행, {column} 결측 {missing}행")
            yield dg.Output(df, metadata={**table_metadata(df), "files": len(files)})
            yield dg.AssetCheckResult(check_name=check_name, passed=missing == 0,
                                      metadata={"missing_rows": missing})

        return dg.Definitions(assets=[_ingest])
```

본문은 9장의 `load_drop_files`와 asset 함수 본문을 하나로 합친 것이다. 다른 점은 폴더, 파서, 컬럼, 체크 이름이 고정 값이 아니라 설정에서 온 변수라는 것뿐이다.

함수 이름 `_ingest`는 중요하지 않다. asset의 이름은 `key=key`로 따로 정했기 때문이다. 이름 앞의 `_`는 "이 모듈 안에서만 쓰고 바깥에서는 쓰지 않는다"는 뜻으로 붙이는 Python의 관례다(C#의 `private` 같은 강제는 없다).

마지막 줄에서 asset 하나를 담은 `dg.Definitions`를 돌려준다. 체크는 asset의 `check_specs`에 들어 있으므로 따로 넣지 않아도 된다.

## defs.yaml: Component 인스턴스 선언하기

이제 Component를 쓸 차례다. CD-SEM 장비에 쓰는 YAML은 `defs/bronze/cdsem/defs.yaml`이다.

```yaml
type: fablab.components.measurement_ingest.MeasurementFileIngest

attributes:
  asset_key: bronze/cd_measurements
  folder: cdsem
  parser: cdsem
  source_key: source/cdsem_files
  required_column: cd_nm
  check_name: cd_values_present
  description: CD-SEM 계측 파일을 원본 그대로 적재한 Bronze 테이블 (drop 날짜별 파티션)
```

결함 검사용은 `defs/bronze/inspection/defs.yaml`이다.

```yaml
type: fablab.components.measurement_ingest.MeasurementFileIngest

attributes:
  asset_key: bronze/defects
  folder: inspection
  parser: klarf
  source_key: source/inspection_files
  required_column: defect_class
  check_name: defect_class_present
  description: 결함 검사 파일을 원본 그대로 적재한 Bronze 테이블 (drop 날짜별 파티션)
```

- `type`: 쓸 Component 클래스의 전체 경로(모듈 경로 + 클래스 이름)다. `fablab/components/measurement_ingest.py` 파일의 `MeasurementFileIngest` 클래스라는 뜻이다.
- `attributes`: 클래스 필드에 들어갈 값이다. 필드 이름과 YAML 키가 일대일로 맞는다.
- 폴더 하나에 `defs.yaml` 하나다. 그래서 장비 종류마다 폴더(`cdsem/`, `inspection/`)를 만들었다.

9장의 `defs/bronze/measurements.py`는 지웠다. 그대로 두면 Python 파일과 YAML이 같은 asset key(`bronze/cd_measurements`)를 두 번 정의하게 되어 정의를 불러오는 단계에서 오류가 난다.

### 하류는 아무것도 모른다

asset key, 체크 이름, 파티션, pool이 9장과 똑같기 때문에 Silver와 Gold 코드는 한 줄도 바뀌지 않았다. 계보 그래프도 9장과 같다. Silver 입장에서는 `bronze/cd_measurements`가 Python 함수로 만들어졌는지 YAML로 만들어졌는지 알 필요가 없다. asset key라는 약속만 지키면 구현을 바꿀 수 있다는 것, 이게 asset 중심 설계의 장점이다.

```mermaid
flowchart LR
    Y1["cdsem/defs.yaml"] --> B1["bronze/cd_measurements"]
    Y2["inspection/defs.yaml"] --> B2["bronze/defects"]
    B1 --> S1["silver/cd_measurements"]
    B2 --> S2["silver/defects"]
    S1 --> G["gold/*"]
    S2 --> G
```

## dg가 Component를 찾는 법: registry_modules

`pyproject.toml`의 `[tool.dg]` 구역을 다시 보자.

```toml
[tool.dg]
directory_type = "project"

[tool.dg.project]
root_module = "fablab"
registry_modules = [
    "fablab.components.*",
]
```

- `directory_type = "project"`: 이 폴더가 Dagster 프로젝트 하나라는 뜻이다. 뒤에서 여러 프로젝트를 묶는 workspace와 비교한다.
- `root_module = "fablab"`: 프로젝트의 최상위 Python 패키지다. `dg`는 여기서 `definitions.py`와 `defs/`를 찾는다.
- `registry_modules`: Component 클래스를 찾을 모듈 목록이다. `fablab.components.*`는 `fablab/components/` 아래의 모든 모듈이라는 뜻이다.

이 설정은 1장의 starter부터 들어 있었다. `components` 폴더가 없어서 지금까지는 쓰이지 않았을 뿐이다.

`registry_modules`에 등록된 Component는 `dg` 명령으로 볼 수 있다. 컨테이너의 `/lab/workspace`에서 실행한다.

<!-- illustrative -->
```bash
dg list components      # 쓸 수 있는 Component 종류 목록. 우리 MeasurementFileIngest도 보인다
dg list defs            # Component가 만든 asset과 check도 함께 나온다
```

2장에서 `dg scaffold defs dagster.asset measurements.py`로 asset 파일의 틀을 만들었다. 같은 명령에 우리 Component 경로를 주면 `defs.yaml`의 틀을 만들 수 있다.

<!-- illustrative -->
```bash
dg scaffold defs fablab.components.measurement_ingest.MeasurementFileIngest bronze/overlay
```

이 명령은 `src/fablab/defs/bronze/overlay/defs.yaml`에 `type`이 채워진 틀을 만든다. 처음부터 새 Component 클래스를 만들 때 쓰는 `dg scaffold component <이름>` 명령도 있다. 이 장의 Lab에서는 클래스와 YAML을 손으로 쓰고, `scaffold`는 선택 단계로만 해 본다. (두 `scaffold` 명령의 정확한 출력은 Dagster 버전에 따라 다를 수 있으니, 결과 파일을 열어 확인하자.)

## dg check defs는 YAML도 검사한다

Component를 쓰는 큰 이유 하나는 **설정 실수를 실행 전에 잡는다**는 것이다. 예를 들어 파서 이름을 잘못 적었다고 해 보자.

<!-- illustrative -->
```yaml
type: fablab.components.measurement_ingest.MeasurementFileIngest

attributes:
  asset_key: bronze/cd_measurements
  folder: cdsem
  parser: sem          # cdsem 또는 klarf만 된다
  source_key: source/cdsem_files
  check_name: cd_values_present   # required_column을 빠뜨렸다
```

`dg check defs`를 실행하면 두 가지 오류가 나온다.

1. `parser`의 값이 `Literal["cdsem", "klarf"]`에 없다.
2. 필수 필드 `required_column`이 없다.

이 검사는 `dg.Model`(pydantic)이 필드 타입을 보고 해 주는 것이다. Python 팩토리 함수였다면 이런 실수는 실행하다가 `KeyError`로 터졌을 것이다. Component에서는 run을 시작하기 전, 정의를 불러오는 시점에 어느 YAML이 무엇을 틀렸는지 알려 준다. 속성 이름 자체를 잘못 쓴 경우(`folders:`처럼)도 잡히는지는 Lab에서 직접 확인해 보자.

## 새 장비 종류를 추가하려면

오버레이 계측 장비를 추가한다고 해 보자. Component 구조에서는 이렇게 된다.

1. 파서가 새로 필요하면 `lib/parsers.py`에 `parse_overlay_file`을 쓰고, `PARSERS`와 `parser` 필드의 `Literal`에 `"overlay"`를 추가한다. (Python 개발자가 한 번)
2. `defs/bronze/overlay/defs.yaml`을 만든다. (장비를 추가할 때마다)

<!-- illustrative -->
```yaml
type: fablab.components.measurement_ingest.MeasurementFileIngest

attributes:
  asset_key: bronze/overlay_measurements
  folder: overlay
  parser: overlay
  source_key: source/overlay_files
  required_column: overlay_x_nm
  check_name: overlay_values_present
```

파서가 이미 있는 형식이라면(예: CD-SEM 장비를 다른 제조사 것으로 하나 더 들였는데 파일 형식이 같다면) 2번만 하면 된다. 반대로 파일 형식이 아주 다르거나 적재 규칙이 다르다면 Component 하나에 억지로 우겨넣지 말고 Component를 하나 더 만드는 편이 낫다. 필드가 열 개를 넘어가고 `if parser == ...` 분기가 늘어나기 시작하면 나눌 때가 된 것이다.

실습의 데이터 생성기는 오버레이 파일을 만들지 않는다. 그래서 이 예시는 실습에서 끝까지 돌려 보지는 않는다. Lab의 "더 해 보기"에서 이 구조를 설계해 보는 연습만 한다.

## Component 테스트

채점 테스트(`lab/tests/suites/s10_component.py`)는 Component로 바꾼 뒤에도 9장의 체크가 그대로 살아 있는지 확인한다.

```python
def test_component_assets_keep_checks(lab_env):
    defs = load_defs()
    for k, check in [("bronze/cd_measurements", "cd_values_present"), ("bronze/defects", "defect_class_present")]:
        names = {c.name for c in defs.resolve_assets_def(key(k)).check_specs}
        assert check in names, k
```

Component가 만든 asset도 `load_defs()`로 불러온 Definitions 안에서는 Python으로 쓴 asset과 구별되지 않는다. 그래서 테스트 방법도 같다. 8, 9장의 채점 테스트(sensor, blocking check)도 10장 코드로 그대로 통과한다. 구현을 갈아 끼웠는데 바깥 동작이 같다는 것을 테스트가 보장해 준다.

9장에서 직접 쓴 단위 테스트 중 `bronze_cd_measurements` 함수를 import하는 테스트는 이제 그 함수가 없으므로 지워야 한다(`lab/solutions/ch10/tests/test_units.py` 참고).

## 실무 프로젝트 구조: 큰 프로젝트는 어떻게 나누나

지금까지는 `fablab` 프로젝트 하나로 충분했다. 팀이 커지고 데이터 소스가 늘어나면 다음 질문들이 생긴다.

### defs 폴더를 어떤 기준으로 나눌까

| 기준 | 예 | 잘 맞는 경우 |
|---|---|---|
| 레이어 | `defs/bronze/`, `silver.py`, `gold.py` (이 코스) | 한 팀이 한 도메인을 끝까지 맡을 때 |
| 원천 시스템 | `defs/cdsem/`, `defs/mes/`, `defs/erp/` | 원천마다 담당자가 다를 때 |
| 도메인·팀 | `defs/yield/`, `defs/equipment_health/` | 여러 팀이 같은 레이크하우스를 나눠 쓸 때 |

정답은 없다. 다만 한 가지는 지키자. `defs/` 아래 폴더 구조는 사람이 정의를 찾기 위한 것이고, Dagster에게는 asset key와 group이 진짜 구조다. 폴더를 옮겨도 asset key가 같으면 계보와 저장 위치는 그대로다.

### 코드 로케이션: 배포 단위를 나누기

**코드 로케이션(code location)** 은 Dagster가 정의를 불러오는 단위다. 지금 `fablab` 프로젝트 하나가 코드 로케이션 하나다. [11장](11-deploy.md)의 `workspace.yaml`을 보면 webserver가 `fablab`이라는 코드 로케이션 하나를 gRPC 주소로 찾는다.

코드 로케이션을 여러 개로 나누면 다음을 얻는다.

- **의존성 분리**: 한 로케이션은 pandas 2와 pyiceberg를, 다른 로케이션은 Spark와 다른 버전의 라이브러리를 쓸 수 있다. 각자 별도 프로세스(코드 서버)로 뜨기 때문이다.
- **장애 격리**: 한 로케이션의 코드가 import 오류로 깨져도 다른 로케이션은 계속 돈다.
- **독립 배포**: 팀마다 자기 로케이션만 다시 배포한다.

로케이션이 달라도 asset끼리 의존할 수 있다. asset key로 연결되므로 UI의 계보 그래프에서는 하나로 이어져 보인다.

`dg`에서는 이 구분이 `directory_type`으로 드러난다. 우리 `pyproject.toml`은 `directory_type = "project"`다. 프로젝트(= 코드 로케이션) 여러 개를 한 저장소에서 함께 관리하려면 그 위에 **workspace**를 둔다. 실습에서는 프로젝트 하나만 쓰므로 workspace는 만들지 않는다. 자세한 구성은 더 읽을거리의 문서를 보자.

### 읽기 과제: dagster-open-platform

Dagster 팀이 자기 회사의 데이터 플랫폼을 Dagster로 운영하는 코드를 공개해 두었다. [dagster-open-platform](https://github.com/dagster-io/dagster-open-platform) 저장소다. 실제로 운영하는 큰 프로젝트라서 "실무에서는 어떻게 나누나"를 보기에 좋다. 코드를 가져다 쓰지는 말고, 다음 질문을 들고 읽어 보자.

1. 저장소 루트의 `pyproject.toml`에서 `[tool.dg]` 구역을 찾아보자. `directory_type`은 무엇이고, `registry_modules`에는 무엇이 들어 있나?
2. `defs` 폴더 아래는 어떤 기준(레이어, 원천 시스템, 도구)으로 나뉘어 있나? 위의 표 중 어디에 가까운가?
3. `defs.yaml`을 쓰는 곳과 Python 파일로 쓰는 곳은 각각 어떤 종류의 정의인가? 둘을 나눈 기준을 추측해 보자.
4. 배포 설정 파일을 찾아보자. 코드 로케이션은 몇 개인가? 한 개라면 왜 나누지 않았을까?
5. 우리 팀의 레이크하우스 프로젝트를 이렇게 구성한다면 무엇을 따라 하고 무엇을 다르게 할까?

이 과제는 모임에서 함께 화면을 보며 이야기하기에 좋다. 저장소는 계속 바뀌므로, 읽은 시점의 커밋을 기록해 두자.

## 정리

- 같은 모양의 asset이 반복되면 복사 대신 팩토리 함수나 Component를 쓴다. Component는 설정(YAML)과 구현(Python 클래스)을 나누고, 그 경계를 `dg`가 안다.
- Component는 `dg.Component`(build_defs 계약), `dg.Model`(필드와 타입 검증), `dg.Resolvable`(YAML에서 객체 만들기)을 함께 상속한 클래스다. `build_defs()`가 설정으로 asset을 만들어 `Definitions`로 돌려준다.
- `defs.yaml`은 `type`(클래스 경로)과 `attributes`(필드 값)로 Component 인스턴스를 선언한다. `load_from_defs_folder`가 Python 파일과 함께 모은다.
- asset key가 같으면 하류는 구현이 바뀐 줄 모른다. Silver, Gold, 채점 테스트가 그대로다.
- `[tool.dg.project]`의 `registry_modules`로 Component를 등록하고, `dg list components`, `dg scaffold defs`, `dg check defs`로 찾고 만들고 검사한다.
- 큰 프로젝트는 defs 폴더 구성, 코드 로케이션(의존성·장애·배포 분리), dg workspace로 나눈다.

## 더 읽을거리

- Dagster 문서: [Components](https://dagster.io/docs/guides/build/components)
- Dagster 문서: [Creating a new component](https://dagster.io/docs/guides/build/components/creating-new-components)
- Dagster 문서: [Projects and workspaces (dg)](https://dagster.io/docs/guides/build/projects)
- Dagster 문서: [Code locations](https://dagster.io/docs/deployment/code-locations)
- Dagster University: [project-dagster-university](https://github.com/dagster-io/project-dagster-university) — ETL 과정 Lesson 7(Components)
- 읽기 과제: [dagster-open-platform](https://github.com/dagster-io/dagster-open-platform)

## Lab

[10장 Lab: 장비 파일 수집기를 Component로 바꾸기](../lab/exercises/ch10/README.md)
