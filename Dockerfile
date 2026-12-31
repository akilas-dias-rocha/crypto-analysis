FROM python:3.11-slim

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*

# Usuário não-root alinhado ao UID/GID do host (1000 por padrão) para que
# arquivos gravados no volume montado (dbt_project/target, dbt.duckdb,
# logs) fiquem do usuário correto — skill data-pipeline §6.
ARG APP_UID=1000
ARG APP_GID=1000
RUN groupadd --gid "${APP_GID}" app \
    && useradd --uid "${APP_UID}" --gid "${APP_GID}" --create-home --shell /bin/bash app

COPY pyproject.toml ./
RUN pip install --no-cache-dir .

COPY . .

RUN chown -R app:app /app

USER app

ENV PYTHONUNBUFFERED=1 \
    HOME=/home/app

CMD ["python", "-c", "print('Use: docker compose run --rm pipeline python pipelines/simple_price/flow.py --executar-uma-vez')"]
