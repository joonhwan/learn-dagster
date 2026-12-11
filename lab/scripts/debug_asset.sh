#!/usr/bin/env bash
# asset 하나를 VS Code 디버거(debugpy)를 붙일 수 있게 실행한다 (컨테이너 안에서).
#   bash /lab/scripts/debug_asset.sh silver/cd_measurements 2026-12-01
# VS Code에서 "Dagster 컨테이너에 붙기 (debugpy)"로 붙을 때까지 기다렸다가 실행한다.
# 기다리지 않고 바로 실행하려면: NO_WAIT=1 bash /lab/scripts/debug_asset.sh ...
#
# PowerShell에서 따옴표가 겹친 긴 명령을 넘기면 깨지기 쉬워서 스크립트로 묶었다.
set -euo pipefail
ASSET=${1:?"사용법: debug_asset.sh <asset key> [partition]"}
PARTITION=${2:-}

WAIT=(--wait-for-client)
[ "${NO_WAIT:-0}" = "1" ] && WAIT=()

# in_process 실행기: 모든 step을 한 프로세스에서 돌려야 debugpy가 중단점을 잡는다.
ARGS=(--select "$ASSET" --config-json '{"execution": {"config": {"in_process": {}}}}')
[ -n "$PARTITION" ] && ARGS+=(--partition "$PARTITION")

cd /lab/workspace
[ ${#WAIT[@]} -gt 0 ] && echo "디버거 연결을 기다립니다 (localhost:5678). VS Code에서 F5를 누르세요."
exec python -m debugpy --listen 0.0.0.0:5678 "${WAIT[@]}" \
  -m dagster asset materialize -m fablab.definitions -a defs "${ARGS[@]}"
