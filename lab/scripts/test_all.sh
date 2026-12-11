#!/usr/bin/env bash
# 강사용: 모든 정답 스냅샷을 검사한다 (컨테이너 안에서).
#   bash /lab/scripts/test_all.sh
# 챕터마다 dg check defs(정의 로딩)와 채점 테스트를 정답 스냅샷에 돌린다.
set -uo pipefail
fail=0
for dir in /lab/solutions/ch*/; do
  ch=$(basename "$dir")
  [ -d "$dir/src/fablab" ] || continue
  if [ -d "/lab/tests/$ch" ]; then
    check=$(cd "$dir" && PYTHONPATH="$dir/src" dg check defs 2>&1 | tail -1)
    result=$(bash /lab/scripts/test.sh "$ch" --solution 2>&1 | tail -1)
    printf "%-5s | %-40s | %s\n" "$ch" "$check" "$result"
    case "$result" in *failed*|*error*) fail=1;; esac
    case "$check" in *successfully*) ;; *) fail=1;; esac
  fi
done
[ -d /lab/solutions/ch00 ] && printf "%-5s | %-40s | %s\n" ch00 "-" "$(bash /lab/scripts/test.sh ch00 --solution 2>&1 | tail -1)"
exit $fail
