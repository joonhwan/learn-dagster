# 7장 Lab: 날짜별 partition과 backfill

## 목표

Bronze, Silver, Gold를 drop 날짜별 partition으로 나누고, 하루치만 적재하고 다시 돌려도 결과가 같은지 확인합니다. 그다음 7일치를 backfill하고, 같은 테이블에 동시에 쓰지 않도록 테이블마다 concurrency pool을 겁니다.

```
                    12-01  12-02  12-03  ...  12-07
bronze/cd_measurements  ■      ■      ■          ■     ← partition 하나 = 하루치 drop 폴더
silver/cd_measurements  ■      ■      ■          ■     ← 같은 날짜끼리 연결
gold/lot_yield          ■      ■      ■          ■
bronze/mes_*        (partition 없음, 모든 날짜가 전체를 읽는다)
```

## 시작 상태

6장 Lab을 끝낸 상태(원천, 메타데이터, owner/tag까지 있는 작업 공간)에서 시작합니다. 6장을 못 끝냈으면 6장 정답으로 맞추세요.

```powershell
cd lab
docker compose exec dagster bash /lab/scripts/catchup.sh ch06
```

> **반드시 먼저 레이크를 비우세요.** 6장까지 만든 Iceberg 테이블은 partition이 없는 테이블입니다. 같은 이름의 테이블에 partition 테이블로 쓰려고 하면 materialize가 실패합니다. 이 장의 코드를 materialize하기 전에 아래 명령을 실행합니다.
>
> ```powershell
> docker compose exec dagster python /lab/scripts/reset_lake.py
> ```
>
> 나중에 `catchup.sh`로 6장 이전 스냅샷으로 **돌아갈 때도** 같은 이유로 `reset_lake.py`를 다시 실행해야 합니다(partition 테이블 → partition 없는 테이블).

명령은 모두 `lab` 폴더에서 PowerShell로 실행합니다. `bash`라고 표시한 블록은 컨테이너 안 셸(`docker compose exec dagster bash`)에서 실행합니다.

## 단계

### 1. 레이크 비우기

위의 `reset_lake.py`를 실행하고, 테이블 목록이 비었는지 확인합니다.

```powershell
docker compose exec dagster python /lab/scripts/reset_lake.py
docker compose exec dagster python /lab/scripts/lake_sql.py
```

### 2. partition 정의: `src/fablab/partitions.py`

`defs/` 밖, `src/fablab/` 바로 아래에 새 파일을 만듭니다.

```python
daily_partitions = dg.DailyPartitionsDefinition(start_date="2026-12-01", end_offset=1)
```

`defs/` 아래가 아니라서 Dagster가 이 파일을 정의로 읽지는 않습니다. asset 파일에서 `from fablab.partitions import daily_partitions`로 가져다 씁니다.

### 3. Bronze를 날짜별로

`defs/bronze/measurements.py`를 고칩니다.

- `BRONZE`에 `partitions_def=daily_partitions`와 `metadata={"partition_expr": "drop_date"}`를 추가합니다.
- `load_drop_files`에 `day: str` 인자를 추가하고, `drop_date`를 폴더 이름 대신 `day`로 채웁니다(`pd.Series(pd.Timestamp(day), index=df.index, dtype="datetime64[us]")`).
- 두 asset에서 `day = context.partition_key`를 받고, `drop_zone.all_files(...)` 대신 `drop_zone.files("cdsem", day)`, `drop_zone.files("inspection", day)`로 그날 파일만 읽습니다.

### 4. Silver와 Gold도 날짜별로

`SILVER`, `GOLD`에도 `partitions_def=daily_partitions`와 `metadata={"partition_expr": "drop_date"}`를 추가합니다. 함수 본문은 고치지 않아도 됩니다. 상류에서 그날치 행만 들어오기 때문입니다.

`bronze/mes.py`는 partition을 넣지 않습니다.

### 5. 테이블마다 pool 걸기

`lib/lake.py`에 `lake_pool(*key)` 함수를 추가합니다. `lake_pool("bronze", "cd_measurements")`가 `"lake__bronze__cd_measurements"`를 돌려주면 됩니다.

그리고 asset마다 `pool=`을 지정합니다.

| asset | pool |
|---|---|
| `bronze/cd_measurements` | `lake_pool("bronze", "cd_measurements")` |
| `bronze/defects` | `lake_pool("bronze", "defects")` |
| MES multi_asset | `lake_pool("bronze", "mes")` |
| `silver/cd_measurements`, `silver/defects` | `lake_pool("silver", ...)` |
| `gold/wafer_quality`, `gold/lot_yield`, `gold/cd_spc` | `lake_pool("gold", ...)` |

pool은 공통 설정 딕셔너리가 아니라 asset마다 따로 적습니다. 테이블마다 이름이 달라야 하기 때문입니다.

`start.sh`가 pool 8개를 미리 만들어 두었습니다. 혹시 1장 이후 Dagster DB를 지웠다면 pool을 다시 만듭니다.

```powershell
docker compose exec dagster bash /lab/scripts/init_pools.sh
```

`dg check defs`로 확인하고 UI에서 **Reload**를 누릅니다.

### 6. MES부터 materialize하기

Silver와 Gold는 partition이 없는 MES 테이블 전체를 읽습니다. 레이크를 비웠으니 MES Bronze를 먼저 채웁니다. **Lineage** 화면에서 `bronze/mes_*` 다섯 개를 모두 골라 **Materialize selected**를 누릅니다. multi_asset이라 다섯 테이블이 run 하나에서 함께 만들어집니다.

### 7. 하루치만 materialize하기

1. **Lineage** 화면에서 Bronze 파일 테이블 2개, Silver 2개, Gold 3개를 고르고 **Materialize selected**를 누릅니다.
2. partition을 고르는 창이 뜨면 `2026-12-01` 하나만 고르고 실행합니다.
3. `bronze/cd_measurements`의 run 로그에서 `2026-12-01: 파일 15개, 135행`을 찾습니다(이상 데이터를 만들었다면 파일 16개, 144행).

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT drop_date, count(*) AS n FROM lake.bronze.cd_measurements GROUP BY 1 ORDER BY 1"
```

12월 1일 한 줄만 나와야 합니다.

### 8. 같은 날 다시 돌리기 (멱등성)

7단계를 그대로 한 번 더 실행하고, 같은 SQL로 행 수를 봅니다. 행 수가 늘지 않고 그대로여야 합니다. `ingested_at` 값은 새 시각으로 바뀌었는지도 확인합니다.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT DISTINCT drop_date, ingested_at FROM lake.bronze.cd_measurements"
```

### 9. 7일치 backfill하기

1. 7단계와 같은 asset 7개를 고르고 **Materialize selected**를 누릅니다.
2. partition 범위를 `2026-12-01`부터 `2026-12-07`까지로 고르고 실행합니다. 실습 데이터가 7일치뿐이므로 그 뒤 날짜는 고르지 않습니다.
3. **Runs** 화면에서 backfill과 그 안의 run을 열어 봅니다. 같은 테이블에 쓰는 step이 pool 때문에 대기하다가 차례로 실행되는지 살펴봅니다.
4. asset 화면의 partition 상태 막대에서 7칸이 채워졌는지 봅니다.

```powershell
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT drop_date, count(*) AS n FROM lake.bronze.cd_measurements GROUP BY 1 ORDER BY 1"
docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT drop_date, lot_id, yield_pct FROM lake.gold.lot_yield ORDER BY 1, 2"
```

날마다 135행(이상 데이터라면 144행), `gold.lot_yield`는 날마다 로트 3개가 나와야 합니다.

### 10. 파일이 없는 날 돌려 보기

partition 선택 창에 보이는 날짜 중 12월 7일보다 뒤인 날(데이터가 없는 날) 하나를 골라 같은 asset 7개를 materialize합니다. run은 성공하고, 로그에는 `파일 0개, 0행`이 찍힙니다. 테이블의 다른 날짜 데이터가 그대로인지 확인합니다. 4장의 빈 표 함수와 5장의 `_typed`가 이런 날을 위해 있었습니다.

### 11. CLI로 partition 하나 실행하기 (선택)

컨테이너 셸에서 실행합니다.

```bash
dg launch --assets 'key:"bronze/cd_measurements" or key:"bronze/defects"' --partition 2026-12-03
```

`group:"bronze"`로 고르지 않은 이유는 그 그룹에 partition이 없는 MES asset도 들어 있기 때문입니다. 같은 명령에 `--partition-range 2026-12-01...2026-12-07`을 주면 어떤 오류가 나는지 읽어 보세요. 책의 "CLI에서" 절에 이유가 있습니다.

## 확인

```powershell
docker compose exec dagster bash /lab/scripts/test.sh ch07
```

채점 테스트는 임시 SQLite 카탈로그와 임시 drop 폴더를 씁니다. 그래서 **테스트가 통과해도 실습 레이크를 비웠다는 뜻은 아닙니다.** 1단계의 `reset_lake.py`는 따로 실행해야 합니다. 확인하는 것:

- 2~6장 내용이 그대로 동작한다(이 장부터는 앞 장의 테스트도 `2026-12-01` partition으로 실행된다)
- Bronze 파일 테이블 2개, Silver 2개, Gold 3개에 모두 partition이 있고, 첫 partition이 `2026-12-01`이다
- 이틀치 파일이 있을 때 `2026-12-02`만 materialize하면 `bronze.cd_measurements`에 135행만 들어가고 `drop_date`가 모두 2026-12-02다
- 파일이 없는 날(`2026-12-03`)을 materialize해도 성공하고, 행은 0개지만 `cd_nm` 컬럼이 있다
- 같은 날(`2026-12-01`)을 두 번 materialize해도 Bronze와 Silver가 135행 그대로다
- 날짜별 asset 7개에 모두 pool이 있고, 서로 다른 pool이다

`21 passed`가 나오면 끝입니다.

## 막히면

- **materialize가 partition 스펙이나 스키마가 다르다는 오류로 실패합니다** → 레이크를 비우지 않았습니다. `reset_lake.py`를 실행하고 6단계(MES)부터 다시 하세요.
- **Silver가 스펙 테이블을 찾지 못해 실패합니다** → 레이크를 비운 뒤 MES Bronze를 materialize하지 않았습니다. 6단계를 먼저 하세요.
- **backfill 중 일부 run이 409 Conflict나 commit 실패로 끝납니다** → 그 asset에 `pool=`이 빠졌거나 pool 이름이 다른 asset과 겹치지 않는지 보세요. pool이 없으면 `init_pools.sh`를 실행합니다.
- **한 날짜를 돌렸더니 다른 날짜 데이터가 사라졌거나 partition 관련 오류가 납니다** → 그 레이어의 공통 설정에 `metadata={"partition_expr": "drop_date"}`가 빠졌는지 보세요. 고친 뒤 레이크를 비우고 다시 적재합니다.
- **`drop_date`가 partition 날짜와 다릅니다** → `load_drop_files`에서 `drop_date`를 `day`로 채우는지 보세요.
- 정답: [`lab/solutions/ch07/`](../../solutions/ch07/)

## 더 해 보기

- `dagster.yaml`의 `concurrency.pools.default_limit`을 바꾸면 어떻게 될지 책과 공식 문서를 읽고 예상해 보세요. (공유 환경이니 실제로 바꾸지는 말고, 11장에서 운영형 배포로 실험합니다.)
- 이상 데이터의 "늦게 도착한 파일"을 찾아보세요. `measured_at`의 날짜와 `drop_date`가 다른 행이 어느 partition에 들어갔나요?

  ```powershell
  docker compose exec dagster python /lab/scripts/lake_sql.py "SELECT DISTINCT drop_date, CAST(measured_at AS DATE) AS measured_day, source_file FROM lake.bronze.cd_measurements WHERE CAST(measured_at AS DATE) <> drop_date"
  ```
