"""Gravação de dados brutos (Bronze) no bucket do MinIO.

Serializa linhas em JSONL e grava em
`s3://bronze/coingecko/<entidade>/dt=YYYY-MM-DD/dados.jsonl` de forma
idempotente (sobrescreve a partição do dia).
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from ingestion.client import ErroIngestao

log = logging.getLogger("ingestion.bronze")

BRONZE_BUCKET = "bronze"

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")


def metadados_execucao(agora: datetime, dt: str, source_url: str) -> dict[str, Any]:
    """Retorna os metadados de execução anexados a cada linha da Bronze."""
    return {
        "extracted_at": agora.isoformat(),
        "source_url": source_url,
        "dt": dt,
    }


def serializar_jsonl(linhas: list[dict[str, Any]]) -> bytes:
    """Converte as linhas em bytes JSONL (uma linha JSON por registro)."""
    linhas_json = [json.dumps(linha, ensure_ascii=False) for linha in linhas]
    return ("\n".join(linhas_json) + "\n").encode("utf-8")


def gravar_no_minio(conteudo: bytes, chave: str) -> None:
    """Grava o objeto no bucket bronze do MinIO (sobrescreve se já existir)."""
    try:
        client = boto3.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
            region_name="us-east-1",
        )
        client.put_object(
            Bucket=BRONZE_BUCKET,
            Key=chave,
            Body=conteudo,
            ContentType="application/x-ndjson",
        )
    except (ClientError, BotoCoreError) as exc:
        raise ErroIngestao(f"Falha ao gravar {chave} no MinIO: {exc}") from exc


def chave_particao(entidade: str, dt: str) -> str:
    """Retorna a chave idempotente da partição diária da entidade."""
    return f"coingecko/{entidade}/dt={dt}/dados.jsonl"


def gravar_linhas(
    entidade: str, linhas: list[dict[str, Any]], source_url: str
) -> dict[str, Any]:
    """Serializa as linhas com metadados e grava na partição do dia.

    Returns:
        Dict com `dt`, `linhas`, `bucket` e `chave` do objeto gravado.

    Raises:
        ErroIngestao: lista vazia ou falha na gravação no MinIO.
    """
    if not linhas:
        raise ErroIngestao(
            f"A API retornou payload vazio ou não reconhecido para '{entidade}'."
        )

    agora = datetime.now(timezone.utc)
    dt = agora.strftime("%Y-%m-%d")
    meta = metadados_execucao(agora, dt, source_url)
    linhas_com_meta = [{**linha, **meta} for linha in linhas]

    chave = chave_particao(entidade, dt)
    gravar_no_minio(serializar_jsonl(linhas_com_meta), chave)

    log.info(
        "Ingestão '%s' concluída: %d linhas gravadas em s3://%s/%s",
        entidade,
        len(linhas_com_meta),
        BRONZE_BUCKET,
        chave,
    )
    return {
        "dt": dt,
        "linhas": len(linhas_com_meta),
        "bucket": BRONZE_BUCKET,
        "chave": chave,
    }
