# 11장 정답

11장은 코드(`src/fablab`)를 바꾸지 않습니다. 10장 정답(`../ch10`)을 그대로 씁니다.

11장에서 다루는 배포 설정은 다음 파일에 있습니다.

- `lab/compose.yaml`의 `prod-codeserver`, `prod-webserver`, `prod-daemon` 서비스 (`profiles: ["prod"]`)
- `lab/docker/prod/dagster.yaml` : 대기열(run queue), run 동시성 제한, pool, run 모니터링
- `lab/docker/prod/workspace.yaml` : webserver/daemon이 코드 서버를 찾는 주소
- `lab/docker/prod/run.sh` : 컨테이너마다 실행하는 명령

```bash
docker compose --profile prod up -d      # http://localhost:3001
docker compose --profile prod stop prod-webserver prod-daemon prod-codeserver
```
