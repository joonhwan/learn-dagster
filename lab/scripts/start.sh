#!/usr/bin/env bash
# 실습 시작 준비: 작업 공간 만들기 + 실습 데이터 생성 + MES DB 채우기 + 레이크하우스 namespace, pool 준비
#   docker compose exec dagster bash /lab/scripts/start.sh
set -euo pipefail

if [ ! -f /lab/workspace/pyproject.toml ]; then
  mkdir -p /lab/workspace
  cp -r /lab/starter/. /lab/workspace/
  echo "✔ lab/starter를 lab/workspace로 복사했습니다."
else
  echo "✔ lab/workspace가 이미 있습니다(그대로 둡니다)."
  # 0장 연습문제 폴더가 나중에 추가됐을 수 있으니 없으면 채워 둔다.
  [ -d /lab/workspace/py101 ] || { cp -r /lab/starter/py101 /lab/workspace/py101; echo "✔ 0장 연습문제(py101)를 복사했습니다."; }
fi

if [ -z "$(find /lab/drop -mindepth 1 -not -name .gitkeep -print -quit)" ]; then
  python -m datagen generate
else
  echo "✔ lab/drop에 측정 파일이 이미 있습니다(그대로 둡니다)."
fi
python -m datagen seed-mes
python /lab/scripts/init_lake.py
bash /lab/scripts/init_pools.sh

cat <<MSG

준비가 끝났습니다. 다음 명령으로 Dagster를 다시 띄우세요.
  docker compose restart dagster
그다음 http://localhost:3000 을 여세요.
MSG
