# Based on paulavrahami/kafka-python-lesson @ fe0271c (superset_stack/Dockerfile).
FROM apache/superset:6.1.0@sha256:16b50bbef6648912a79e3293d418fefa743ce555d36c5af6b85d859119ed7f88

USER root
# The 6.1.0 lean image omits database drivers; Cube's SQL API speaks the
# Postgres wire protocol. Install into Superset's own environment.
RUN . /app/.venv/bin/activate && uv pip install --no-cache psycopg2-binary==2.9.10
COPY --chown=superset:superset superset_config.py /app/pythonpath/superset_config.py
USER superset
