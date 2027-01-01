"""Funções utilitárias genéricas compartilhadas por todos os flows e tasks.

Centraliza setup de logging, limite de concorrência do DuckDB
(single-writer), helpers de artifact Prefect e leitura de variáveis
de ambiente com valor padrão.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from prefect import get_client
from prefect.artifacts import create_markdown_artifact
from prefect.concurrency.sync import concurrency

LIMITE_DUCKDB_WRITE = "duckdb-write"


def configurar_logging() -> None:
    """Configura o logging raiz com formato padrão do projeto."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )


def garantir_limite_concorrencia(limite: int = 1) -> None:
    """Garante o global concurrency limit `duckdb-write` no servidor Prefect.

    Protege o lock single-writer do arquivo .duckdb compartilhado entre o
    scheduler agendado e execuções manuais (`docker compose run pipeline`).
    """
    with get_client(sync_client=True) as client:
        client.upsert_global_concurrency_limit_by_name(
            LIMITE_DUCKDB_WRITE, limit=limite
        )


@contextmanager
def contexto_duckdb_write(
    timeout_seconds: int = 1800,
) -> Iterator[None]:
    """Context manager que ocupa o limite `duckdb-write` (limit=1).

    Deve ser usado em qualquer task que escreva no .duckdb (ex.: dbt build).
    """
    garantir_limite_concorrencia()
    with concurrency(
        LIMITE_DUCKDB_WRITE,
        occupy=1,
        strict=True,
        timeout_seconds=timeout_seconds,
    ):
        yield


def criar_artifact_bronze(
    key: str,
    description: str,
    titulo: str,
    resumo: dict[str, Any],
) -> None:
    """Cria um artifact markdown de resumo de ingestão para a Bronze.

    Args:
        key: Chave única do artifact no Prefect.
        description: Descrição exibida na UI.
        titulo: Título do markdown (ex.: "Ingestão /simple/price").
        resumo: Dict com `dt`, `linhas`, `bucket` e `chave` (retornado
            por `ingestion.bronze.gravar_linhas`).
    """
    create_markdown_artifact(
        key=key,
        description=description,
        markdown=(
            f"## {titulo}\n\n"
            f"- **Partição:** `{resumo['dt']}`\n"
            f"- **Bronze:** {resumo['linhas']} linhas em "
            f"`s3://{resumo['bucket']}/{resumo['chave']}`\n"
        ),
    )


def env_str(nome: str, default: str) -> str:
    """Lê uma variável de ambiente como string, retornando `default` se vazia."""
    return os.getenv(nome) or default


def env_int(nome: str, default: int) -> int:
    """Lê uma variável de ambiente como int, retornando `default` se vazia."""
    valor = os.getenv(nome)
    if not valor:
        return default
    return int(valor)
