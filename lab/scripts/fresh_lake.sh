#!/usr/bin/env bash
# 레이크와 drop 폴더를 "깨끗한 시작 상태"로 되돌린다 (컨테이너 안에서).
#   bash /lab/scripts/fresh_lake.sh
# 7장 이후 장을 catchup.sh로 따라잡았을 때 쓴다. 하는 일:
#   1. 레이크의 테이블을 모두 지운다 (6장까지의 partition 없는 테이블 정리)
#   2. drop 폴더를 정상 데이터 7일치로 다시 만든다 (5·6장의 이상 데이터 정리)
#   3. MES Bronze 다섯 테이블을 다시 채운다 (partition이 있는 job은 MES를 만들지 않는다)
set -euo pipefail
cd /lab/workspace
python /lab/scripts/reset_lake.py
python -m datagen reset
python -m datagen generate
echo "MES Bronze 테이블을 채웁니다..."
if dg launch --assets 'key:"bronze/mes_*"' > /tmp/fresh_lake.log 2>&1; then
  echo "✔ 깨끗한 상태가 됐습니다. 이제 partition 단위로 실행하세요."
else
  tail -20 /tmp/fresh_lake.log
  echo "✘ MES 적재에 실패했습니다. 위 로그를 확인하세요."
  exit 1
fi
