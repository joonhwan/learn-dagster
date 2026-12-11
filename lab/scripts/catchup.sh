#!/usr/bin/env bash
# 앞 챕터를 못 끝냈을 때 정답 스냅샷으로 따라잡는다 (컨테이너 안에서).
#   bash /lab/scripts/catchup.sh ch04
# 지금 작업한 src 폴더는 lab/.backup/<시각>/ 으로 옮겨 두므로 지워지지 않는다.
set -euo pipefail
CH=${1:?"사용법: catchup.sh chNN"}
SNAP="/lab/solutions/$CH"
WS=/lab/workspace
[ -d "$SNAP/src" ] || { echo "스냅샷이 없습니다: $SNAP"; exit 1; }
[ -f "$WS/pyproject.toml" ] || { echo "작업 공간이 없습니다. 먼저 start.sh를 실행하세요."; exit 1; }

BACKUP="/lab/.backup/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$BACKUP"
if [ -d "$WS/src" ]; then
  mv "$WS/src" "$BACKUP/src"
  echo "✔ 기존 작업(src)을 $BACKUP 으로 옮겼습니다."
fi
cp -r "$SNAP/src" "$WS/src"
# 9장부터는 직접 쓰는 단위 테스트(tests/)도 스냅샷에 들어 있다.
if [ -d "$SNAP/tests" ]; then
  [ -d "$WS/tests" ] && mv "$WS/tests" "$BACKUP/tests"
  cp -r "$SNAP/tests" "$WS/tests"
fi
cp "$WS/pyproject.toml" "$BACKUP/pyproject.toml"
cp "$SNAP/pyproject.toml" "$WS/pyproject.toml"
echo "✔ $CH 정답 스냅샷으로 맞췄습니다. UI에서 'Reload definitions'를 누르거나 'docker compose restart dagster'를 실행하세요."
# 7장부터는 테이블에 partition이 있다. 앞 장의 테이블이나 이상 데이터가 남아 있으면 run이 실패한다.
if [ "${CH#ch}" -ge 7 ] 2>/dev/null; then
  echo "ℹ 앞 장을 건너뛰고 왔다면 'bash /lab/scripts/fresh_lake.sh'로 레이크와 drop 폴더를 깨끗한 상태로 만드세요."
fi
