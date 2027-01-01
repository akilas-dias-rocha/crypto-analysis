"""Registro dos deployments Prefect do pipeline crypto-analysis.

Registra via `serve()` os 4 pipelines com schedules independentes:
3 ingestões CoinGecko (03:00 UTC) e a modelagem medalhão/dbt (04:00 UTC).
Também garante o global concurrency limit `duckdb-write` (limit=1).
"""

from __future__ import annotations

from prefect import serve

from pipelines.coins_markets.flow import coins_markets_flow
from pipelines.global_stats.flow import global_stats_flow
from pipelines.modelagem_medalhao.flow import modelagem_medalhao_flow
from pipelines.simple_price.flow import simple_price_flow
from utils import configurar_logging, garantir_limite_concorrencia

configurar_logging()

CRON_INGESTAO = "0 3 * * *"  # todos os dias às 03:00 UTC
CRON_MODELAGEM = "0 4 * * *"  # todos os dias às 04:00 UTC (1h após ingestões)


def registrar_deployments() -> None:
    """Registra no Prefect os 4 deployments com schedules independentes."""
    garantir_limite_concorrencia()

    serve(
        simple_price_flow.to_deployment(
            name="ingestao-simple-price",
            cron=CRON_INGESTAO,
        ),
        global_stats_flow.to_deployment(
            name="ingestao-global-stats",
            cron=CRON_INGESTAO,
        ),
        coins_markets_flow.to_deployment(
            name="ingestao-coins-markets",
            cron=CRON_INGESTAO,
        ),
        modelagem_medalhao_flow.to_deployment(
            name="modelagem-medalhao",
            cron=CRON_MODELAGEM,
        ),
    )


if __name__ == "__main__":
    registrar_deployments()
