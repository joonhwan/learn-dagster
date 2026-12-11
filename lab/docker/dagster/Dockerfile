FROM python:3.13-slim

RUN pip install --no-cache-dir "uv>=0.9"

# 컨테이너 전용 가상환경. workspace(호스트 폴더) 밖에 둬서
# 호스트에서 만든 Windows용 .venv와 섞이지 않게 한다.
ENV VIRTUAL_ENV=/opt/venv \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy

RUN uv venv /opt/venv --python 3.13 && \
    uv pip install --python /opt/venv \
      "dagster==1.13.33" \
      "dagster-webserver==1.13.33" \
      "dagster-dg-cli==1.13.33" \
      "dagster-postgres" \
      "dagster-iceberg[pandas]==0.3.14" \
      "pyiceberg[pyarrow,sql-sqlite]" \
      "pandas>=2.2" \
      "psycopg[binary]>=3.2" \
      "duckdb>=1.4" \
      "pytest>=8" \
      "debugpy>=1.8"

COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
