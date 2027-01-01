"""Tasks do pipeline de ingestão /simple/price (CoinGecko).

Cada task realiza uma única atividade (extração, transformação,
carga) e são encadeadas pelo flow em `pipelines/simple_price/flow.py`.
"""

from __future__ import annotations

from typing import Any

from prefect import task

from ingestion.bronze import gravar_linhas
from ingestion.client import buscar
from utils import env_str

SOURCE_PATH = "/simple/price"
ENTIDADE = "simple_price"

COINGECKO_IDS = env_str("COINGECKO_IDS", "bitcoin,ethereum,solana")
COINGECKO_VS_CURRENCIES = env_str("COINGECKO_VS_CURRENCIES", "usd")


def montar_params() -> dict[str, Any]:
    """Monta os query params de /simple/price (helper puro)."""
    return {
        "ids": COINGECKO_IDS,
        "vs_currencies": COINGECKO_VS_CURRENCIES,
        "include_market_cap": "true",
        "include_24hr_vol": "true",
        "include_24hr_change": "true",
        "include_last_updated_at": "true",
    }


def converter_para_linhas(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Achata o payload de /simple/price em linhas tabulares.

    Payload real da CoinGecko:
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
                }
            )
    return linhas


@task(
    name="extrair-simple-price",
    retries=3,
    retry_delay_seconds=[60, 300, 900],
)
def tarefa_extrair() -> tuple[dict[str, Any], str]:
    """Extração: busca /simple/price na CoinGecko.

    Retries cobrem falhas transitórias de rede/API (o client já aplica
    backoff interno; aqui é a última linha de defesa).
    """
    return buscar(SOURCE_PATH, montar_params())


@task(name="transformar-simple-price")
def tarefa_transformar(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Transformação: achata o payload em linhas tabulares.

    Sem retries: operação determinística (skill data-pipeline §4).
    """
    return converter_para_linhas(payload)


@task(
    name="carregar-simple-price",
    retries=3,
    retry_delay_seconds=[60, 300, 900],
)
def tarefa_carregar(
    linhas: list[dict[str, Any]], source_url: str
) -> dict[str, Any]:
    """Carga: grava as linhas JSONL na partição do dia no MinIO."""
    return gravar_linhas(ENTIDADE, linhas, source_url)
