# Dagster로 만드는 반도체 데이터 레이크하우스

이 책은 C#·JS/TS 개발자가 Dagster로 데이터 파이프라인을 설계하고 운영할 수 있게 되는 것을 목표로 한다. 끝까지 따라오면 가상 반도체 팹의 측정 파일과 MES 데이터베이스를 Iceberg 레이크하우스(Bronze → Silver → Gold)로 옮기는 파이프라인이 손에 남는다. 파티션, 자동화, 품질 검사, 계보, 운영 배포까지 갖춘 파이프라인이다.

## 어떻게 읽나

- 장마다 **책**(이 문서), **슬라이드**(`slides/`), **Lab**(`lab/exercises/`)이 한 벌이다.
- 모임 전에 책을 읽고, 모임에서는 슬라이드를 띄워 이야기하고, Lab은 각자 또는 함께 푼다.
- Lab 프로젝트 하나가 장마다 자란다. 앞 장을 못 끝냈으면 `catchup.sh`로 그 장의 정답 상태로 맞추고 다음 장을 시작하면 된다.
- 코드 조각은 모두 정답 스냅샷(`lab/solutions/chNN/`)의 실제 코드다. 설명을 위해 만든 예시 코드는 본문에서 그렇다고 밝힌다.

## 흐름

```mermaid
flowchart LR
    subgraph 초급
        C0["0. Python 101"] --> C1["1. 왜 Dagster인가"] --> C2["2. 첫 asset"] --> C3["3. Resources와 Config"]
    end
    subgraph 중급
        C4["4. Iceberg: Bronze"] --> C5["5. 메달리온"] --> C6["6. 계보"] --> C7["7. Partitions"] --> C8["8. 자동화"]
    end
    subgraph 고급
        C9["9. 품질·테스트·디버깅"] --> C10["10. Components"] --> C11["11. 운영 배포"]
    end
    C3 --> C4
    C8 --> C9
```

| 단계 | 장 | 이 단계를 마치면 |
|---|---|---|
| 초급 | [0](00-python-101.md) · [1](01-why-dagster.md) · [2](02-first-assets.md) · [3](03-resources-config.md) | asset을 만들고 연결하고, 외부 시스템(DB, 폴더)을 resource로 다룰 수 있다 |
| 중급 | [4](04-iceberg-bronze.md) · [5](05-medallion.md) · [6](06-lineage.md) · [7](07-partitions.md) · [8](08-automation.md) | Iceberg에 메달리온 레이어를 쌓고, 계보를 채우고, 날짜별로 나눠 자동으로 돌릴 수 있다 |
| 고급 | [9](09-reliability.md) · [10](10-components.md) · [11](11-deploy.md) | 나쁜 데이터를 막고, 테스트하고, 반복 패턴을 Component로 묶고, 운영 환경에 배포할 수 있다 |

## 실습 환경

`docker compose up` 하나로 Dagster, Postgres(가상 MES), Iceberg REST 카탈로그(Lakekeeper), S3 호환 저장소(RustFS)가 함께 뜬다. 시작 방법은 [1장 Lab](../lab/exercises/ch01/README.md), 명령과 문제 해결은 [실습 환경 안내](../lab/README.md)에 있다.

## 버전

Dagster 1.13.33, `dg` CLI, dagster-iceberg 0.3.14, pyiceberg 0.11, Python 3.13 기준으로 썼다. Dagster는 빠르게 바뀌므로, 공식 문서와 다른 부분이 보이면 문서를 기준으로 삼는다.
