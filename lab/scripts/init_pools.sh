#!/usr/bin/env bash
# Iceberg 테이블별 concurrency pool을 미리 만든다 (start.sh가 실행).
#
# pool은 처음 쓰일 때 자동으로 생기지만, 여러 run이 "동시에 처음" 쓰면
# Dagster 내부에서 같은 pool 행을 두 번 넣으려다 실패할 수 있다.
# 그래서 코스에서 쓰는 pool을 미리 만들어 둔다. (7장, 11장 참고)
set -euo pipefail
for pool in \
  lake__bronze__mes lake__bronze__cd_measurements lake__bronze__defects \
  lake__silver__cd_measurements lake__silver__defects \
  lake__gold__wafer_quality lake__gold__lot_yield lake__gold__cd_spc; do
  dagster instance concurrency set "$pool" 1 >/dev/null
done
echo "✔ concurrency pool 준비 완료"
