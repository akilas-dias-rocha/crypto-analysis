"""Tasks do pipeline de ingestão /global (CoinGecko).

Cada task realiza uma única atividade (extração, transformação,
carga) e são encadeadas pelo flow em `pipelines/global_stats/flow.py`.
"""

from __future__ import annotations

from typing import Any

from prefect import task

from ingestion.bronze import gravar_linhas
from ingestion.client import buscar
from utils import env_str

SOURCE_PATH = "/global"
ENTIDADE = "global_stats"

COINGECKO_VS_CURRENCIES = env_str("COINGECKO_VS_CURRENCIES", "usd")


def converter_para_linhas(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Achata o payload de /global em uma linha por data de execução.

    Payload real da CoinGecko:
        {"data": {"active_cryptocurrencies": ..., "markets": ...,
         "total_market_cap": {"usd": ...},
         "market_cap_percentage": {"btc": ..., "eth": ...},
         "market_cap_change_percentage_24h_usd": ...,
         "updated_at": ...}}
    """
    dados = payload.get("data")
    if not isinstance(dados, dict):
        return []

    vs = COINGECKO_VS_CURRENCIES
    total_market_cap = dados.get("total_market_cap") or {}
    total_volume = dados.get("total_volume") or {}
    dominancia = dados.get("market_cap_percentage") or {}

    return [
        {
            "active_cryptocurrencies": dados.get("active_cryptocurrencies"),
            "markets": dados.get("markets"),
            "ongoing_icos": dados.get("ongoing_icos"),
            "ended_icos": dados.get("ended_icos"),
            "vs_currency": vs,
            "total_market_cap": total_market_cap.get(vs),
            "total_volume_24h": total_volume.get(vs),
            "btc_dominance": dominancia.get("btc"),
            "eth_dominance": dominancia.get("eth"),
            "market_cap_change_24h_pct": dados.get(
                "market_cap_change_percentage_24h_usd"
            ),
            "updated_at": dados.get("updated_at"),
        }
    ]


@task(
    name="extrair-global-stats",
    retries=3,
    retry_delay_seconds=[60, 300, 900],
)
def tarefa_extrair() -> tuple[dict[str, Any], str]:
    """Extração: busca /global na CoinGecko.

    Retries cobrem falhas transitórias de rede/API (o client já aplica
    backoff interno; aqui é a última linha de defesa).
    """
    return buscar(SOURCE_PATH)


@task(name="transformar-global-stats")
def tarefa_transformar(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Transformação: achata o payload em linhas tabulares.

    Sem retries: operação determinística (skill data-pipeline §4).
    """
    return converter_para_linhas(payload)


@task(
    name="carregar-global-stats",
    retries=3,
    retry_delay_seconds=[60, 300, 900],
)
def tarefa_carregar(
    linhas: list[dict[str, Any]], source_url: str
) -> dict[str, Any]:
    """Carga: grava as linhas JSONL na partição do dia no MinIO."""
    return gravar_linhas(ENTIDADE, linhas, source_url)
