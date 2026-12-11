"""자동화: 새 측정 파일 감지(sensor), MES 일일 갱신(schedule)."""
import hashlib
import json
from pathlib import Path

import dagster as dg

from fablab.defs.bronze.mes import bronze_mes_tables
from fablab.defs.resources import DropZone
from fablab.partitions import daily_partitions

# 하루치 측정 파이프라인: Bronze 파일 적재 → Silver → Gold (날짜 파티션 하나 단위)
daily_measurement_job = dg.define_asset_job(
    name="daily_measurement_job",
    selection=(
        dg.AssetSelection.assets(["bronze", "cd_measurements"], ["bronze", "defects"])
        | dg.AssetSelection.groups("silver", "gold")
    ),
    partitions_def=daily_partitions,
    description="drop 날짜 하나의 측정 파일을 Bronze부터 Gold까지 처리한다",
)


@dg.sensor(job=daily_measurement_job, minimum_interval_seconds=30,
           default_status=dg.DefaultSensorStatus.STOPPED)
def measurement_files_sensor(context: dg.SensorEvaluationContext, drop_zone: DropZone):
    """drop 폴더를 살펴보고, 새 파일이 생긴 날짜마다 그 날짜 파티션을 다시 실행한다.

    cursor에는 지금까지 본 파일 목록을 저장해 둔다. 같은 날짜를 다시 실행해도
    IO manager가 그 파티션을 덮어쓰기 때문에 행이 중복되지 않는다.
    """
    seen = set(json.loads(context.cursor)) if context.cursor else set()
    current = {str(p.relative_to(drop_zone.root)) for p in drop_zone.all_files()}
    new_files = sorted(current - seen)
    valid_days = set(daily_partitions.get_partition_keys())

    by_day: dict[str, list[str]] = {}
    for rel in new_files:
        day = Path(rel).parts[2]  # <종류>/<장비>/<날짜>/<파일>
        by_day.setdefault(day, []).append(rel)

    for day, files in sorted(by_day.items()):
        if day not in valid_days:
            context.log.warning(f"파티션 범위 밖 날짜라 건너뜀: {day}")
            continue
        run_key = f"{day}:" + hashlib.sha1("\n".join(files).encode()).hexdigest()[:12]
        yield dg.RunRequest(partition_key=day, run_key=run_key, tags={"new_files": str(len(files))})

    context.update_cursor(json.dumps(sorted(current)))


# MES 기준 정보는 매일 아침 6시(한국 시간)에 새로 복사한다.
mes_daily_schedule = dg.ScheduleDefinition(
    name="mes_daily_schedule",
    target=dg.AssetSelection.assets(bronze_mes_tables),
    cron_schedule="0 6 * * *",
    execution_timezone="Asia/Seoul",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)
