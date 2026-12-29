"""Ingestão de preços da API pública CoinGecko para a camada Bronze.

Coleta o endpoint /simple/price, anexa metadados de execução e grava
um arquivo Parquet particionado por data (dt=YYYY-MM-DD) no bucket
`bronze` do MinIO, de forma idempotente (sobrescreve a partição do dia).
"""

from __future__ import annotations

import io
import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from botocore.exceptions import BotoCoreError, ClientError
from tenacity import (
    retry,
    retry_if_exception_type,
    retry_if_result,
    stop_after_attempt,
    wait_exponential,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S%z",
)
log = logging.getLogger("ingestion.extract")

USER_AGENT = "crypto-analysis-pipeline/1.0 (+https://github.com/akilas-dias-rocha/crypto-analysis)"
SOURCE_URL = "https://api.coingecko.com/api/v3/simple/price"
BRONZE_BUCKET = "bronze"

COINGECKO_IDS = os.getenv("COINGECKO_IDS") or "bitcoin,ethereum,solana"
COINGECKO_VS_CURRENCIES = os.getenv("COINGECKO_VS_CURRENCIES") or "usd"
COINGECKO_API_KEY = os.getenv("COINGECKO_API_KEY") or ""

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")


class ErroIngestao(Exception):
    """Erro de ingestão da API CoinGecko ou do MinIO (mensagem em PT-BR)."""


@retry(
    retry=retry_if_result(lambda r: r.status_code == 429)
    | retry_if_exception_type((requests.Timeout, requests.ConnectionError)),
    wait=wait_exponential(multiplier=2, min=2, max=60),
    stop=stop_after_attempt(5),
    reraise=True,
)
def _buscar_precos(params: dict[str, str], headers: dict[str, str]) -> requests.Response:
    """Busca preços com backoff exponencial para 429, timeout e falha de conexão."""
    return requests.get(SOURCE_URL, params=params, headers=headers, timeout=30)


def extrair_precos() -> tuple[dict[str, Any], str]:
    """Chama a API CoinGecko e retorna (payload_bruto, url_final)."""
    params: dict[str, str] = {
        "ids": COINGECKO_IDS,
        "vs_currencies": COINGECKO_VS_CURRENCIES,
        "include_market_cap": "true",
        "include_24hr_vol": "true",
        "include_24hr_change": "true",
        "include_last_updated_at": "true",
    }
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    if COINGECKO_API_KEY:
        headers["x-cg-demo-api-key"] = COINGECKO_API_KEY

    try:
        response = _buscar_precos(params, headers)
    except (requests.Timeout, requests.ConnectionError) as exc:
        raise ErroIngestao(
            f"Falha ao conectar na CoinGecko após tentativas de backoff: {exc}"
        ) from exc

    if response.status_code == 429:
        raise ErroIngestao(
            "CoinGecko retornou 429 Too Many Requests mesmo após backoff; "
            "tente novamente mais tarde."
        )
    if not response.ok:
        raise ErroIngestao(
            f"CoinGecko retornou HTTP {response.status_code}: {response.text[:300]}"
        )

    try:
        payload = response.json()
    except json.JSONDecodeError as exc:
        raise ErroIngestao("Resposta da CoinGecko não é um JSON válido.") from exc

    return payload, response.url


def converter_para_linhas(
    payload: dict[str, Any], source_url: str, extracted_at: datetime, dt: str
) -> list[dict[str, Any]]:
    """Achata o payload da API em linhas tabulares com metadados de execução.

    Payload real da CoinGecko (simple/price):
        {"bitcoin": {"usd": 76975.1, "usd_market_cap": ..., "last_updated_at": ...}}
    """
    sufixos_meta = ("_market_cap", "_24h_vol", "_24h_change", "last_updated_at")
    linhas: list[dict[str, Any]] = []
    for coin_id, valores in payload.items():
        if not isinstance(valores, dict):
            continue
        moedas = [
            chave
            for chave, valor in valores.items()
            if isinstance(valor, (int, float)) and not chave.endswith(sufixos_meta)
        ]
        for vs_currency in moedas:
            linhas.append(
                {
                    "coin_id": coin_id,
                    "vs_currency": vs_currency,
                    "price": valores.get(vs_currency),
                    "market_cap": valores.get(f"{vs_currency}_market_cap"),
                    "vol_24h": valores.get(f"{vs_currency}_24h_vol"),
                    "change_24h": valores.get(f"{vs_currency}_24h_change"),
                    "last_updated_at": valores.get("last_updated_at"),
                    "extracted_at": extracted_at.isoformat(),
                    "source_url": source_url,
                    "dt": dt,
                }
            )
    return linhas


def serializar_parquet(linhas: list[dict[str, Any]]) -> bytes:
    """Converte as linhas em bytes Parquet com tipagem explícita."""
    schema = pa.schema(
        [
            ("coin_id", pa.string()),
            ("vs_currency", pa.string()),
            ("price", pa.float64()),
            ("market_cap", pa.float64()),
            ("vol_24h", pa.float64()),
            ("change_24h", pa.float64()),
            ("last_updated_at", pa.int64()),
            ("extracted_at", pa.string()),
            ("source_url", pa.string()),
            ("dt", pa.string()),
        ]
    )
    table = pa.Table.from_pylist(linhas, schema=schema)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    return buffer.getvalue()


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
            ContentType="application/vnd.apache.parquet",
        )
    except (ClientError, BotoCoreError) as exc:
        raise ErroIngestao(f"Falha ao gravar {chave} no MinIO: {exc}") from exc


def main() -> int:
    agora = datetime.now(timezone.utc)
    dt = agora.strftime("%Y-%m-%d")
    chave = f"coingecko/simple_price/dt={dt}/dados.parquet"

    log.info("Iniciando ingestão CoinGecko (ids=%s, vs=%s)", COINGECKO_IDS, COINGECKO_VS_CURRENCIES)
    try:
        payload, source_url = extrair_precos()
        linhas = converter_para_linhas(payload, source_url, agora, dt)
        if not linhas:
            raise ErroIngestao("A API retornou payload vazio ou não reconhecido.")
        conteudo = serializar_parquet(linhas)
        gravar_no_minio(conteudo, chave)
    except ErroIngestao as exc:
        log.error("Erro de ingestão: %s", exc)
        return 1

    log.info(
        "Ingestão concluída: %d linhas gravadas em s3://%s/%s",
        len(linhas),
        BRONZE_BUCKET,
        chave,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
