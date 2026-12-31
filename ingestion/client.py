"""Cliente HTTP compartilhado para a API CoinGecko.

Centraliza headers (User-Agent descritivo e chave demo), backoff
exponencial para 429/timeout/falha de conexão e o erro de ingestão
usado por todos os pipelines em `pipelines/`.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

import requests
from tenacity import (
    retry,
    retry_if_exception_type,
    retry_if_result,
    stop_after_attempt,
    wait_exponential,
)

log = logging.getLogger("ingestion.client")

BASE_URL = "https://api.coingecko.com/api/v3"
USER_AGENT = (
    "crypto-analysis-pipeline/1.0 "
    "(+https://github.com/akilas-dias-rocha/crypto-analysis)"
)
COINGECKO_API_KEY = os.getenv("COINGECKO_API_KEY") or ""


class ErroIngestao(Exception):
    """Erro de ingestão da API CoinGecko ou do MinIO (mensagem em PT-BR)."""


def montar_headers() -> dict[str, str]:
    """Monta os headers padrão da requisição CoinGecko."""
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    if COINGECKO_API_KEY:
        headers["x-cg-demo-api-key"] = COINGECKO_API_KEY
    return headers


@retry(
    retry=retry_if_result(lambda r: r.status_code == 429)
    | retry_if_exception_type((requests.Timeout, requests.ConnectionError)),
    wait=wait_exponential(multiplier=2, min=2, max=60),
    stop=stop_after_attempt(5),
    reraise=True,
)
def _get(caminho: str, params: dict[str, Any]) -> requests.Response:
    """Busca um endpoint com backoff exponencial para 429, timeout e conexão."""
    return requests.get(
        f"{BASE_URL}{caminho}",
        params=params,
        headers=montar_headers(),
        timeout=30,
    )


def buscar(caminho: str, params: dict[str, Any] | None = None) -> tuple[Any, str]:
    """Chama um endpoint da CoinGecko e retorna (payload_bruto, url_final).

    Raises:
        ErroIngestao: falha de rede após backoff, HTTP 429/erro ou JSON inválido.
    """
    try:
        response = _get(caminho, params or {})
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
