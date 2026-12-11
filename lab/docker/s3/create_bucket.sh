#!/bin/sh
# RustFS가 뜰 때까지 기다렸다가 warehouse 버킷을 만든다.
EP=http://rustfs:9000
i=0
until aws --endpoint-url "$EP" s3 ls >/dev/null 2>&1; do
  i=$((i+1)); [ "$i" -gt 60 ] && echo "RustFS 응답 없음" && exit 1
  sleep 1
done
aws --endpoint-url "$EP" s3 mb s3://warehouse 2>/dev/null || true
aws --endpoint-url "$EP" s3 ls
