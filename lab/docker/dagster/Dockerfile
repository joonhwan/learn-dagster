FROM python:3.13-slim

RUN pip install --no-cache-dir "uv==0.13.14"

# 컨테이너 전용 가상환경. workspace(호스트 폴더) 밖에 둬서
# 호스트에서 만든 Windows용 .venv와 섞이지 않게 한다.
ENV VIRTUAL_ENV=/opt/venv \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy

# 세 사람이 다른 날 빌드해도 같은 환경이 되도록 버전을 모두 고정한다 (2026-12 검증).
RUN uv venv /opt/venv --python 3.13 && \
    uv pip install --python /opt/venv \
      "dagster==1.13.33" \
      "dagster-webserver==1.13.33" \
      "dagster-dg-cli==1.13.33" \
      "dagster-postgres==0.29.33" \
      "dagster-iceberg[pandas]==0.3.14" \
      "pyiceberg[pyarrow,sql-sqlite]==0.11.1" \
      "pyarrow==26.0.1" \
      "pandas==3.1.2" \
      "psycopg[binary]==3.3.10" \
      "duckdb==2.0.1" \
      "pytest==9.2.0" \
      "debugpy==1.8.22"

COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
