#!/usr/bin/env bash
# dagster 컨테이너 시작 스크립트
set -euo pipefail

WS=/lab/workspace

# 데이터 생성기(lab/datagen)는 항상 쓸 수 있게 설치한다.
uv pip install --quiet --no-deps -e /lab/datagen

if [ ! -f "$WS/pyproject.toml" ]; then
  cat <<MSG
============================================================
 아직 작업 공간(lab/workspace)이 없습니다.
 다음 명령으로 작업 공간과 실습 데이터를 먼저 준비하세요.

   docker compose exec dagster bash /lab/scripts/start.sh
   docker compose restart dagster
============================================================
MSG
  exec sleep infinity
fi

# 학생 프로젝트를 컨테이너 가상환경에 편집 가능 모드로 설치한다.
# 의존성은 이미지에 모두 들어 있으므로 --no-deps로 빠르게 끝낸다.
uv pip install --quiet --no-deps -e "$WS"

cd "$WS"
exec dg dev --host 0.0.0.0 --port 3000
