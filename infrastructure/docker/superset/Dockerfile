# Superset for the `bi` profile (M6, spec §15.2).
#
# Official 6.1.0 lean image, pinned by digest; record changes in infrastructure/VERSIONS.md.
# The official lean image does NOT include the Trino SQLAlchemy driver, nor psycopg2 for
# the Postgres metadata database. Superset 6.1.0 lists Trino as the optional extra
# `trino = ["trino>=0.328.0"]`; the `trino` package provides the `trino` SQLAlchemy dialect.
#
# uv is present in the runtime image: the official Dockerfile installs uv in its python-base
# stage, and the final `lean` stage inherits it. The image's virtual environment is
# /app/.venv (on PATH), and `uv pip install` there targets /app/.venv. This follows the
# 6.1.0 docker-builds guide (`uv pip install psycopg2-binary`); 2.9.9 is the version in
# 6.1.0's `postgres` extra in pyproject.toml.
#
# Build this image through compose with the bi profile (see docs/runbooks/rb-superset.md).

FROM apache/superset:6.1.0@sha256:16b50bbef6648912a79e3293d418fefa743ce555d36c5af6b85d859119ed7f88

USER root
RUN . /app/.venv/bin/activate \
    && uv pip install --no-cache-dir "psycopg2-binary==2.9.9" "trino[sqlalchemy]==0.330.0"
USER superset
