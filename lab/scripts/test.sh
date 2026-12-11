#!/usr/bin/env bash
# 챕터 채점 테스트를 실행한다 (컨테이너 안에서).
#   bash /lab/scripts/test.sh ch04             → 내 작업 공간(lab/workspace)을 채점
#   bash /lab/scripts/test.sh ch04 --solution  → 같은 테스트로 정답 스냅샷을 채점
set -euo pipefail
CH=${1:?"사용법: test.sh chNN [--solution] [pytest 옵션...]"}
shift
if [ "${1:-}" = "--solution" ]; then
  export PYTHONPATH="/lab/solutions/$CH/src"
  shift
fi
cd /lab/tests
exec pytest -q "$CH" "$@"
