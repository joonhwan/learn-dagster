# Dagster로 만드는 반도체 데이터 레이크하우스

C#·JS/TS 개발자를 위한 Dagster 학습 코스입니다. 가상 반도체 팹의 측정 파일과 MES 데이터베이스를 Iceberg 레이크하우스(Bronze → Silver → Gold)로 옮기는 파이프라인을 12개 챕터에 걸쳐 직접 만듭니다.

- 대상: Python은 기초 문법만 아는 개발자 (0장에서 Dagster에 필요한 Python 구문을 따로 다룹니다)
- 방식: 각자 **책**을 읽고, 모임에서 **슬라이드**를 띄워 이야기하고, **Lab**을 각자 또는 함께 풉니다
- 기준 버전: Dagster 1.13.33, dagster-iceberg 0.3.14, Python 3.13

## 구성

| 폴더 | 내용 |
|---|---|
| [`book/`](book/index.md) | 읽을거리(마크다운). GitHub, VS Code 미리보기, MkDocs에서 읽을 수 있습니다 |
| [`slides/`](slides/index.html) | 모임용 HTML 슬라이드(reveal.js). 인터넷 없이 브라우저에서 열립니다 |
| [`lab/`](lab/README.md) | 실습 환경(Docker Compose), 실습 지시서, 정답 스냅샷, 채점 테스트 |

## 챕터

| # | 단계 | 제목 | 책 | 슬라이드 | Lab |
|---|---|---|---|---|---|
| 0 | 초급 | Python 101 for Dagster | [책](book/00-python-101.md) | [슬라이드](slides/00-python-101.html) | [Lab](lab/exercises/ch00/README.md) |
| 1 | 초급 | 왜 Dagster인가: 오케스트레이션과 asset 중심 사고 | [책](book/01-why-dagster.md) | [슬라이드](slides/01-why-dagster.html) | [Lab](lab/exercises/ch01/README.md) |
| 2 | 초급 | 첫 asset, 의존성, 프로젝트 구조 | [책](book/02-first-assets.md) | [슬라이드](slides/02-first-assets.html) | [Lab](lab/exercises/ch02/README.md) |
| 3 | 초급 | Resources와 Config | [책](book/03-resources-config.md) | [슬라이드](slides/03-resources-config.html) | [Lab](lab/exercises/ch03/README.md) |
| 4 | 중급 | IO Manager와 Iceberg: Bronze | [책](book/04-iceberg-bronze.md) | [슬라이드](slides/04-iceberg-bronze.html) | [Lab](lab/exercises/ch04/README.md) |
| 5 | 중급 | 메달리온 파이프라인 | [책](book/05-medallion.md) | [슬라이드](slides/05-medallion.html) | [Lab](lab/exercises/ch05/README.md) |
| 6 | 중급 | 데이터 계보 | [책](book/06-lineage.md) | [슬라이드](slides/06-lineage.html) | [Lab](lab/exercises/ch06/README.md) |
| 7 | 중급 | Partitions와 Backfill | [책](book/07-partitions.md) | [슬라이드](slides/07-partitions.html) | [Lab](lab/exercises/ch07/README.md) |
| 8 | 중급 | 자동화: Schedule, Sensor, Declarative Automation | [책](book/08-automation.md) | [슬라이드](slides/08-automation.html) | [Lab](lab/exercises/ch08/README.md) |
| 9 | 고급 | 믿을 수 있는 파이프라인: 품질, 테스트, 디버깅 | [책](book/09-reliability.md) | [슬라이드](slides/09-reliability.html) | [Lab](lab/exercises/ch09/README.md) |
| 10 | 고급 | Components와 실무 프로젝트 구조 | [책](book/10-components.md) | [슬라이드](slides/10-components.html) | [Lab](lab/exercises/ch10/README.md) |
| 11 | 고급 | 운영 배포 (+ Spark, Pipes로 확장하기) | [책](book/11-deploy.md) | [슬라이드](slides/11-deploy.html) | [Lab](lab/exercises/ch11/README.md) |

모임 1회(90~120분)에 한 챕터를 기준으로 만들었습니다.

## 빠르게 시작하기

준비물: Windows 11 + Docker Desktop, VS Code, [uv](https://docs.astral.sh/uv/), git. 자세한 과정은 [1장 Lab](lab/exercises/ch01/README.md)에 있습니다.

```powershell
git clone <이 저장소> learn-dagster
cd learn-dagster/lab
docker compose up -d                                       # 실습 환경 띄우기 (처음엔 이미지 빌드로 몇 분 걸림)
docker compose exec dagster bash /lab/scripts/start.sh     # 작업 공간, 실습 데이터, 레이크하우스 준비
docker compose restart dagster                             # Dagster 다시 띄우기
```

브라우저에서 http://localhost:3000 을 열면 Dagster UI가 보입니다.

슬라이드는 `slides/index.html`을 브라우저로 열면 됩니다. 책을 사이트로 보고 싶으면 다음을 실행합니다(선택).

```powershell
uvx --with-requirements requirements-docs.txt mkdocs serve
```

## 코스 업데이트 받기

내 작업은 `lab/workspace/`에만 있고, 이 폴더는 git에서 제외돼 있습니다. 그래서 `git pull`로 책, 슬라이드, 실습 환경 수정을 받아도 내 작업과 충돌하지 않습니다. 실습 환경(이미지)이 바뀌었으면 `docker compose up -d --build`를 한 번 실행하세요.

## 참고 자료와 라이선스

- [Dagster 공식 문서](https://dagster.io/docs)
- [Dagster University](https://github.com/dagster-io/project-dagster-university) (Apache 2.0) — 챕터 순서와 일부 설명의 뼈대. 출처 표기는 [NOTICE.md](NOTICE.md)
- [dagster-open-platform](https://github.com/dagster-io/dagster-open-platform) — 10장에서 실무 프로젝트 구조를 읽어 보는 자료. 링크만 걸고 코드는 가져오지 않았습니다

### 이 저장소의 라이선스

글과 코드에 서로 다른 라이선스를 붙였습니다.

| 대상 | 라이선스 | 파일 |
|---|---|---|
| 코드: `lab/`(Docker 구성, datagen, starter, 정답, 채점 테스트, 스크립트), `tools/`, `slides/theme/`, 그리고 책·슬라이드에 실린 코드 조각 | MIT | [LICENSE](LICENSE) |
| 글과 그림: `book/`, `slides/`의 내용, `lab/exercises/`의 Lab 가이드, `docs/` | CC BY 4.0 | [LICENSE-CC-BY-4.0.txt](LICENSE-CC-BY-4.0.txt) |
| 함께 넣은 서드파티 라이브러리(`slides/vendor/`) | 각 라이브러리의 라이선스 | [NOTICE.md](NOTICE.md) |

CC BY 4.0은 출처만 밝히면 고쳐 쓰거나 다시 배포해도 된다는 뜻입니다. 출처는 "learn-dagster, Joonhwan Lee, https://github.com/joonhwan/learn-dagster"처럼 적어 주세요. 책·슬라이드의 코드 조각은 MIT라서 출처 표기 없이 그대로 가져다 써도 됩니다.
