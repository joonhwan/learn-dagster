#!/bin/sh
# Lakekeeper를 처음 한 번 초기화(bootstrap)하고, RustFS의 warehouse 버킷을 가리키는
# "fablab" warehouse를 등록한다. 이미 되어 있으면 오류 응답을 무시하고 넘어간다.
CAT=http://iceberg-rest:8181

curl -s -X POST "$CAT/management/v1/bootstrap" \
  -H "Content-Type: application/json" \
  -d '{"accept-terms-of-use": true}' ; echo

curl -s -X POST "$CAT/management/v1/warehouse" \
  -H "Content-Type: application/json" \
  -d '{
    "warehouse-name": "fablab",
    "storage-profile": {
      "type": "s3",
      "bucket": "warehouse",
      "key-prefix": "lake",
      "endpoint": "http://rustfs:9000",
      "region": "us-east-1",
      "path-style-access": true,
      "flavor": "s3-compat",
      "sts-enabled": false,
      "remote-signing-enabled": false
    },
    "storage-credential": {
      "type": "s3",
      "credential-type": "access-key",
      "aws-access-key-id": "'"$S3_ACCESS_KEY"'",
      "aws-secret-access-key": "'"$S3_SECRET_KEY"'"
    }
  }' ; echo
curl -s "$CAT/management/v1/warehouse" ; echo
