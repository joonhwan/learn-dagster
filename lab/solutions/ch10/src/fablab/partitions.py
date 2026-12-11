"""파티션 정의. 측정 파일은 장비가 떨어뜨린 날짜(drop 폴더의 날짜)로 나눈다."""
import dagster as dg

# end_offset=1: 오늘 날짜 파티션도 미리 열어 둔다(오늘 도착하는 파일을 바로 적재하려고).
daily_partitions = dg.DailyPartitionsDefinition(start_date="2026-12-01", end_offset=1)
