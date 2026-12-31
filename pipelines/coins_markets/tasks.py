"""Tasks do pipeline de ingestão /coins/markets (CoinGecko).

Cada task realiza uma única atividade (extração — incluindo o loop
de paginação —, transformação, carga) e são encadeadas pelo flow em
`pipelines/coins_markets/flow.py`.
"""

from __future__ import annotations

import os
from typing import Any

from prefect import task

from ingestion.bronze import gravar_linhas
from ingestion.client import buscar

SOURCE_PATH = "/coins/markets"
ENTIDADE = "coins_markets"

COINGECKO_VS_CURRENCIES = os.getenv("COINGECKO_VS_CURRENCIES") or "usd"
COINGECKO_MARKETS_PER_PAGE = int(os.getenv("COINGECKO_MARKETS_PER_PAGE") or "250")
COINGECKO_MARKETS_PAGES = int(os.getenv("COINGECKO_MARKETS_PAGES") or "1")


def montar_params(pagina: int) -> dict[str, Any]:
    """Monta os query params de uma página de /coins/markets (helper puro)."""
    return {
        "vs_currency": COINGECKO_VS_CURRENCIES,
        "order": "market_cap_desc",
        "per_page": COINGECKO_MARKETS_PER_PAGE,
        "page": pagina,
        "sparkline": "true",
        "price_change_percentage": "24h",
    }


def converter_para_linhas(payload: Any) -> list[dict[str, Any]]:
    """Converte a lista de /coins/markets em linhas tabulares.

    Payload real da CoinGecko: lista de objetos com id, symbol, name,
    current_price, market_cap, total_volume, price_change_percentage_24h,
    sparkline_in_7d (lista de preços), etc.
    """
    if not isinstance(payload, list):
        return []

    linhas: list[dict[str, Any]] = []
    for moeda in payload:
        if not isinstance(moeda, dict):
            continue
        linhas.append(
            {
                "coin_id": moeda.get("id"),
                "symbol": moeda.get("symbol"),
                "name": moeda.get("name"),
                "vs_currency": COINGECKO_VS_CURRENCIES,
                "rank": moeda.get("market_cap_rank"),
                "price": moeda.get("current_price"),
                "market_cap": moeda.get("market_cap"),
                "volume_24h": moeda.get("total_volume"),
                "change_24h_pct": moeda.get("price_change_percentage_24h"),
                "high_24h": moeda.get("high_24h"),
                "low_24h": moeda.get("low_24h"),
                "circulating_supply": moeda.get("circulating_supply"),
                "total_supply": moeda.get("total_supply"),
                "max_supply": moeda.get("max_supply"),
                "ath": moeda.get("ath"),
                "ath_change_pct": moeda.get("ath_change_percentage"),
                "last_updated": moeda.get("last_updated"),
                "sparkline_in_7d": (moeda.get("sparkline_in_7d") or {}).get("price"),
            }
        )
    return linhas


@task(
    name="extrair-coins-markets",
    retries=3,
    retry_delay_seconds=[60, 300, 900],
)
def tarefa_extrair() -> tuple[list[dict[str, Any]], str]:
    """Extração: busca todas as páginas configuradas de /coins/markets.

    Retries cobrem falhas transitórias de rede/API (o client já aplica
    backoff interno; aqui é a última linha de defesa).
    """
    payload_todas: list[Any] = []
    source_url = ""
    for pagina in range(1, COINGECKO_MARKETS_PAGES + 1):
        payload, source_url = buscar(SOURCE_PATH, montar_params(pagina))
        if not isinstance(payload, list) or not payload:
            break
        payload_todas.extend(payload)
    return payload_todas, source_url


@task(name="transformar-coins-markets")
def tarefa_transformar(payload: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Transformação: converte a lista de moedas em linhas tabulares.

    Sem retries: operação determinística (skill data-pipeline §4).
    """
    return converter_para_linhas(payload)


@task(
    name="carregar-coins-markets",
    retries=3,
    retry_delay_seconds=[60, 300, 900],
)
def tarefa_carregar(
    linhas: list[dict[str, Any]], source_url: str
) -> dict[str, Any]:
    """Carga: grava as linhas JSONL na partição do dia no MinIO."""
    return gravar_linhas(ENTIDADE, linhas, source_url)
