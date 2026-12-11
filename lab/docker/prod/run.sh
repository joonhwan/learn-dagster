#!/usr/bin/env bash
# 11장: 운영형 배포에서 각 컨테이너가 실행하는 명령
#   codeserver : 사용자 코드(fablab)를 gRPC 서버로 띄운다
#   webserver  : UI. 코드는 codeserver에 물어본다
#   daemon     : 스케줄, 센서, 실행 대기열(run queue), 자동화를 돌린다
set -euo pipefail
uv pip install --quiet --no-deps -e /lab/datagen -e /lab/workspace
case "${1:?codeserver|webserver|daemon}" in
  codeserver) exec dagster api grpc --module-name fablab.definitions --attribute defs --host 0.0.0.0 --port 4000 ;;
  webserver)  exec dagster-webserver -w /lab/docker/prod/workspace.yaml -h 0.0.0.0 -p 3000 ;;
  daemon)     exec dagster-daemon run -w /lab/docker/prod/workspace.yaml ;;
esac
