# 1장 Lab: 실습 환경 띄우고 첫 asset materialize하기

## 목표

앞으로 11장 동안 쓸 실습 환경을 띄우고, 샘플 asset `hello_fab`을 materialize합니다. 그리고 VS Code가 쓸 Python 가상환경(`.venv`)을 `uv`로 직접 만들어 봅니다.

다 끝나면 다음 상태가 됩니다.

- http://localhost:3000 에 Dagster UI가 뜨고, `hello_fab`이 materialize돼 있습니다.
- `lab/workspace/.venv`가 있고, VS Code에서 `dg.`을 치면 자동완성이 뜹니다.
- 채점 테스트가 통과합니다.

## 시작 상태

이 장이 실습의 시작입니다. 준비물만 있으면 됩니다.

| 준비물 | 확인 방법 |
|---|---|
| Windows 11 + Docker Desktop (실행 중) | `docker version`에 Client와 Server가 모두 나옴 |
| VS Code | — |
| git, 이 저장소 | 저장소 폴더 안에 `lab/compose.yaml`이 있음 |
| uv | `uv --version` |

uv가 없으면 PowerShell에서 설치합니다. 설치한 뒤에는 터미널을 새로 열어야 `uv` 명령이 잡힙니다.

```powershell
winget install --id=astral-sh.uv -e
```

winget을 쓸 수 없으면 [uv 설치 문서](https://docs.astral.sh/uv/getting-started/installation/)의 PowerShell 설치 명령을 쓰세요.

이 Lab의 명령은 모두 PowerShell 기준입니다. **Git Bash**를 쓴다면 `docker compose exec ... /lab/...`처럼 `/`로 시작하는 경로가 들어간 명령 앞에 `MSYS_NO_PATHCONV=1`을 붙이세요. Git Bash가 그 경로를 Windows 경로로 바꿔 버리는 것을 막아 줍니다.

```bash
MSYS_NO_PATHCONV=1 docker compose exec dagster bash /lab/scripts/start.sh
```

## 단계

### 1. 저장소를 VS Code로 열기

VS Code에서 **저장소 최상위 폴더**(`learn-dagster`)를 엽니다. `lab` 폴더나 `lab/workspace`만 열면 안 됩니다. 저장소의 `.vscode/settings.json`이 최상위 폴더를 기준으로 `.venv` 경로를 잡아 두었기 때문입니다.

처음 열면 오른쪽 아래에 "권장 확장을 설치하겠습니까?" 알림이 뜹니다. **모두 설치**를 누르세요. 알림을 놓쳤으면 확장 보기(Ctrl+Shift+X)의 검색창에 `@recommended`를 입력하면 목록이 나옵니다.

| 확장 | 하는 일 |
|---|---|
| Python (`ms-python.python`) | Python 자동완성, 타입 검사(Pylance), 인터프리터 선택 |
| Python Debugger (`ms-python.debugpy`) | 9장에서 컨테이너 안 코드에 디버거 붙이기 |
| Ruff (`charliermarsh.ruff`) | Python 린트와 포맷 |
| Docker (`ms-azuretools.vscode-docker`) | 컨테이너 상태와 로그를 VS Code에서 보기 |
| Markdown Preview Mermaid Support (`bierner.markdown-mermaid`) | 책의 mermaid 그림을 마크다운 미리보기에서 보기 |

### 2. 실습 환경 띄우기

VS Code 터미널(Ctrl+`)을 열고 `lab` 폴더로 이동해서 Compose를 띄웁니다. 처음에는 Dagster 이미지를 만드느라 몇 분 걸립니다.

```powershell
cd lab
docker compose up -d
```

끝나면 상태를 확인합니다.

```powershell
docker compose ps -a
```

`postgres`, `rustfs`, `iceberg-rest`, `dagster`가 `running`(또는 `Up`)이고, 보조 컨테이너 `s3-init`, `catalog-migrate`, `catalog-init`는 `exited (0)`이면 정상입니다. 보조 컨테이너는 버킷과 카탈로그를 한 번 준비하고 끝나는 게 정상입니다.

이 시점에 브라우저로 http://localhost:3000 을 열면 아직 아무것도 안 뜹니다. `dagster` 컨테이너의 로그를 보면 이유가 나와 있습니다.

```powershell
docker compose logs dagster
```

"아직 작업 공간(lab/workspace)이 없습니다"라는 안내가 보이면 다음 단계로 갑니다.

### 3. 작업 공간과 실습 데이터 준비하기

```powershell
docker compose exec dagster bash /lab/scripts/start.sh
docker compose restart dagster
```

`start.sh`가 하는 일:

1. `lab/starter`를 `lab/workspace`로 복사합니다. 앞으로 내 코드는 모두 `lab/workspace`에 씁니다.
2. 측정 파일 7일치를 `lab/drop`에 만듭니다.
3. MES DB(Postgres의 `mes`)를 채웁니다.
4. 4장, 7장에서 쓸 레이크하우스 namespace와 pool을 미리 만듭니다.

VS Code 탐색기에서 다음을 확인하세요.

- `lab/workspace/src/fablab/defs/hello.py`가 있다.
- `lab/drop/cdsem/CDSEM-01/2026-12-01/` 아래에 `.csv` 파일이 있다. 하나 열어서 책에서 본 `# TOOL=...` 헤더를 확인해 보세요.

### 4. UI에서 hello_fab materialize하기

`restart` 후 10~20초 기다렸다가 http://localhost:3000 을 엽니다. 처음 열면 "Join the Dagster community" 안내 창이 뜰 수 있습니다. 이메일을 넣을 필요는 없으니 **Skip**을 누르세요.

1. 왼쪽 메뉴 **Catalog**에서 `hello_fab`을 찾아 클릭합니다. 설명("환영 인사를 돌려주는 가장 단순한 asset")이 보입니다.
2. **Materialize**를 누릅니다.
3. 화면 위쪽에 run이 시작됐다는 알림이 뜹니다. 알림의 링크를 누르거나 왼쪽 메뉴 **Runs**에서 방금 만든 run을 엽니다.
4. run 화면의 로그에서 "안녕하세요, 가상 팹에 오신 걸 환영합니다!"를 찾습니다. `context.log.info`가 남긴 로그입니다.
5. 다시 **Catalog**로 돌아가 `hello_fab`의 마지막 materialize 시각이 표시되는지 봅니다.

### 5. Deployment 화면 둘러보기

왼쪽 메뉴 **Deployment**를 엽니다. **Code locations** 탭에 code location `workspace`가 보이고 상태가 정상(Loaded)이어야 합니다. 옆에 있는 **Reload** 버튼 위치를 기억해 두세요. 2장부터 코드를 고칠 때마다 누릅니다.

### 6. 호스트에 `.venv` 만들기

이제 VS Code가 쓸 가상환경을 직접 만듭니다. `lab` 폴더에서 `workspace`로 이동합니다.

```powershell
cd workspace
uv venv --python 3.13
uv sync
```

- `uv venv --python 3.13`: `lab/workspace/.venv`에 Python 3.13 가상환경을 만듭니다. 컴퓨터에 Python 3.13이 없으면 uv가 알아서 내려받습니다.
- `uv sync`: `pyproject.toml`에 적힌 의존성(dagster, pandas 등)과 개발 도구(dg CLI, pytest)를 `.venv`에 설치합니다. npm의 `npm install`에 해당합니다. 몇 분 걸릴 수 있습니다.

끝나면 다음을 확인합니다.

```powershell
.venv\Scripts\python.exe -c "import dagster; print(dagster.__version__)"
```

`1.13.33`이 나오면 됩니다. `lab/workspace/uv.lock` 파일도 새로 생겼을 텐데, 이건 npm의 `package-lock.json`에 해당하는 잠금 파일입니다. 그대로 두면 됩니다.

다시 `lab` 폴더로 돌아갑니다.

```powershell
cd ..
```

### 7. VS Code에 인터프리터 연결하기

1. Ctrl+Shift+P → **Python: Select Interpreter**를 실행합니다.
2. 목록에서 `.\lab\workspace\.venv\Scripts\python.exe`(또는 `Python 3.13 ('.venv')`)를 고릅니다. 목록에 없으면 **Enter interpreter path...**를 고르고 그 경로를 직접 입력합니다.
3. `lab/workspace/src/fablab/defs/hello.py`를 엽니다.
4. `dg.asset` 위에 마우스를 올려 설명이 뜨는지, F12를 눌러 Dagster 소스 파일이 열리는지 확인합니다.
5. 아무 줄에서 `dg.`을 입력해 자동완성 목록이 뜨는지 봅니다. 확인했으면 입력한 내용은 지웁니다.

이 `.venv`는 VS Code만 씁니다. Dagster 실행과 채점은 계속 컨테이너의 `/opt/venv`에서 합니다.

### 8. 컨테이너에서 dg 명령 써 보기

컨테이너 안에서 정의를 검사하고 목록을 봅니다.

```powershell
docker compose exec dagster dg check defs
docker compose exec dagster dg list defs
```

`dg check defs`는 `All definitions loaded successfully.`를, `dg list defs`는 `hello_fab` 한 줄이 든 표를 보여 줍니다.

6단계에서 `.venv`를 만들었기 때문에 이제 다음과 같은 경고가 함께 나올 수 있습니다.

```text
The active virtual environment does not match the virtual environment found in the project
root directory.
```

컨테이너는 일부러 `/opt/venv`를 쓰고, 프로젝트 폴더의 `.venv`는 Windows용이라서 생기는 경고입니다. 무시해도 됩니다. 이유는 책의 [호스트 `.venv`와 컨테이너 `/opt/venv`](../../../book/01-why-dagster.md#호스트-venv와-컨테이너-optvenv) 절에 있습니다.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch01
```

채점 테스트가 확인하는 것:

- 작업 공간의 Definitions를 불러올 수 있다.
- `hello_fab`을 실행하면 성공하고, 결과 문자열에 "환영"이 들어 있다.

테스트는 내가 UI에서 만든 데이터를 건드리지 않습니다. 임시 폴더와 테스트 전용 DB(`mes_test`)를 따로 만들어서 씁니다.

`1 passed`가 나오면 끝입니다.

## 막히면

- **`docker compose up -d`가 "error during connect" 같은 오류를 냅니다** → Docker Desktop이 실행 중인지 확인하세요. 작업 표시줄의 고래 아이콘이 "Engine running" 상태여야 합니다.
- **포트가 이미 사용 중이라고 나옵니다(3000, 5432, 9000 등)** → 다른 프로그램(로컬 Postgres, 다른 개발 서버)이 같은 포트를 쓰고 있습니다. 그 프로그램을 끄고 다시 `docker compose up -d`를 실행하세요.
- **http://localhost:3000 이 안 열립니다** → `docker compose logs dagster`를 보세요. "작업 공간이 없습니다" 안내가 보이면 3단계를 다시 하세요. 오류 메시지가 있으면 `docker compose restart dagster` 후 30초쯤 기다려 보세요.
- **`uv` 명령을 찾을 수 없습니다** → 설치 후 터미널을 새로 열었는지 확인하세요. VS Code 터미널이라면 VS Code를 다시 시작해야 할 수도 있습니다.
- **`uv sync`가 패키지를 받다가 실패합니다** → 회사 프록시나 방화벽 때문일 수 있습니다. 잠시 뒤 다시 실행해 보고, 그래도 안 되면 이 단계는 건너뛰어도 됩니다. `.venv`가 없어도 실습 진행(컨테이너 실행, 채점)에는 지장이 없습니다.
- **VS Code가 `.venv`를 못 찾습니다** → 저장소 최상위 폴더를 열었는지 확인하세요. 그래도 안 되면 Select Interpreter에서 **Enter interpreter path...**로 `lab\workspace\.venv\Scripts\python.exe`를 직접 지정하세요.
- **VS Code 터미널에 "이 시스템에서 스크립트를 실행할 수 없으므로 ...Activate.ps1..."이라는 빨간 오류가 뜹니다** → VS Code가 `.venv`를 자동으로 켜려다가 Windows 11의 기본 PowerShell 실행 정책에 막힌 것입니다. 이 코스는 `.venv`를 켜지 않고 `.venv\Scripts\python.exe`를 직접 쓰므로 무시해도 됩니다. 메시지가 거슬리면 PowerShell에서 `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`를 한 번 실행합니다(내 계정에서만 로컬 스크립트 실행을 허용).
- 정답: [`lab/solutions/ch01/`](../../solutions/ch01/). 1장은 코드를 고치지 않으므로 정답은 starter와 같습니다. 작업 공간이 꼬였으면 `docker compose exec dagster bash /lab/scripts/catchup.sh ch01`로 처음 상태로 되돌릴 수 있습니다(기존 `src`는 `lab/.backup/`으로 옮겨집니다).

## 더 해 보기

- **MES DB 들여다보기**: 3장에서 연결할 MES 테이블을 미리 봅니다.

  ```powershell
  docker compose exec postgres psql -U fab -d mes -c "SELECT * FROM lots LIMIT 5"
  ```

- **RustFS 콘솔 열기**: http://localhost:9001 (fabadmin / fabadmin123). `warehouse` 버킷이 보입니다. 지금은 비어 있고, 4장에서 Iceberg 테이블 파일이 여기에 쌓입니다.
- **`create-dagster`로 새 프로젝트 만들어 보기**: 컨테이너의 임시 폴더(`/tmp`)에서 실행합니다. `lab/workspace`에는 영향이 없습니다.

  ```powershell
  docker compose exec dagster bash -c "cd /tmp && uvx create-dagster@1.13.33 project demo --no-uv-sync"
  docker compose exec dagster bash -c "find /tmp/demo -type f"
  ```

  `--no-uv-sync`는 프로젝트를 만든 뒤 의존성 설치(`uv sync`)를 건너뛰라는 옵션입니다. 컨테이너는 실습용 가상환경(`/opt/venv`)을 쓰도록 설정돼 있어서, 여기서 `uv sync`까지 돌리면 실습에 필요한 패키지가 바뀔 수 있습니다. 파일만 만들어 보는 게 목적이니 설치는 건너뜁니다. 만들어진 `pyproject.toml`, `src/demo/definitions.py`, `src/demo/defs/`를 `lab/workspace`와 비교해 보세요.
