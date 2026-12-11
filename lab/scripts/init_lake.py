"""레이크하우스 namespace(bronze, silver, gold)를 만든다.

dagster-iceberg IO manager는 namespace를 만들어 주지 않기 때문에, 실무에서도 보통
플랫폼 쪽에서 namespace를 미리 준비해 둔다. start.sh가 이 스크립트를 실행한다.
"""
import os

from pyiceberg.catalog import load_catalog

props = {
    "type": "rest",
    "uri": os.environ["FABLAB_CATALOG_URI"],
    "warehouse": os.environ["FABLAB_WAREHOUSE"],
    "s3.endpoint": os.environ["FABLAB_S3_ENDPOINT"],
    "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
    "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
    "s3.region": os.environ["AWS_REGION"],
    "s3.path-style-access": "true",
}
catalog = load_catalog("lake", **props)
for ns in ("bronze", "silver", "gold"):
    catalog.create_namespace_if_not_exists(ns)
print("namespace 준비 완료:", [".".join(n) for n in catalog.list_namespaces()])
