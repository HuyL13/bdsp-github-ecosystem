# Superset + Trino and Postgres drivers (the official image ships without them).
FROM apache/superset:5.0.0
USER root
RUN uv pip install --python /app/.venv/bin/python "trino==0.336.0" psycopg2-binary
USER superset
