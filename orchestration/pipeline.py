"""Orquestração do pipeline crypto-analysis com Prefect.

Flow diário (cron 03:00 UTC) que executa as três ingestões CoinGecko
(/simple/price, /global, /coins/markets) para o bucket bronze e, em
seguida, o `dbt build` das camadas silver/gold.

O entrypoint também registra os flows individuais de ingestão SEM cron,
disponíveis para execução manual pela UI/CLI do Prefect — apenas o
agregador tem schedule, para não duplicar chamadas à API nem criar
corrida entre extração e dbt build.
"""

from __future__ import annotations

import logging
import subprocess
import sys

from prefect import flow, get_client, get_run_logger, serve, task
from prefect.artifacts import create_markdown_artifact
from prefect.concurrency.sync import concurrency

from pipelines.coins_markets.flow import coins_markets_flow
from pipelines.global_stats.flow import global_stats_flow
from pipelines.simple_price.flow import simple_price_flow

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S%z",
)

CRON_DIARIO = "0 3 * * *"  # todos os dias às 03:00 UTC
LIMITE_DUCKDB_WRITE = "duckdb-write"


def garantir_limite_concorrencia() -> None:
    """Garante o global concurrency limit `duckdb-write` (limit=1) no servidor.

    Protege o lock single-writer do arquivo .duckdb compartilhado entre o
    scheduler agendado e execuções manuais (`docker compose run pipeline`).
    """
    with get_client(sync_client=True) as client:
        client.upsert_global_concurrency_limit_by_name(LIMITE_DUCKDB_WRITE, limit=1)


@task(name="dbt-build")
def tarefa_dbt_build() -> None:
    """Executa `dbt build` sob exclusão mútua do .duckdb (duckdb-write=1).

    Sem retries: falha de SQL ou teste dbt é determinística e não deve
    ser repetida (skill data-pipeline §4).
    """
    with concurrency(
        LIMITE_DUCKDB_WRITE,
        occupy=1,
        strict=True,
        timeout_seconds=1800,
    ):
        resultado = subprocess.run(
            [
                "dbt",
                "build",
                "--project-dir",
                "dbt_project",
                "--profiles-dir",
                "dbt_project",
            ],
            check=False,
        )
        if resultado.returncode != 0:
            raise RuntimeError(
                "dbt build falhou; consulte os logs do task para detalhes."
            )


@flow(name="crypto-analysis-diario", log_prints=True)
def crypto_pipeline() -> None:
    """Flow principal: ingestões CoinGecko -> dbt build (silver/gold)."""
    logger = get_run_logger()
    logger.info("Iniciando pipeline diário de criptomoedas")

    garantir_limite_concorrencia()

    resumo_simple = simple_price_flow()
    resumo_global = global_stats_flow()
    resumo_markets = coins_markets_flow()
    tarefa_dbt_build()

    # Próxima fase (fora do escopo atual):
    # 1. build/refresh do Evidence lendo s3://gold/marts/*.parquet

    create_markdown_artifact(
        key="resumo-execucao",
        description="Resumo da última execução do pipeline diário",
        markdown=(
            "## Pipeline diário — crypto-analysis\n\n"
            f"- **Partição:** `{resumo_simple['dt']}`\n"
            f"- **Bronze simple_price:** {resumo_simple['linhas']} linhas em "
            f"`s3://{resumo_simple['bucket']}/{resumo_simple['chave']}`\n"
            f"- **Bronze global_stats:** {resumo_global['linhas']} linhas em "
            f"`s3://{resumo_global['bucket']}/{resumo_global['chave']}`\n"
            f"- **Bronze coins_markets:** {resumo_markets['linhas']} linhas em "
            f"`s3://{resumo_markets['bucket']}/{resumo_markets['chave']}`\n"
            "- **Silver/Gold:** `dbt build` concluído (modelos + testes)\n"
        ),
    )

    logger.info("Pipeline concluído com sucesso")


def agendar_flows() -> None:
    """Registra no Prefect o flow diário (cron) e os flows de ingestão (sem cron)."""
    serve(
        crypto_pipeline.to_deployment(
            name="crypto-analysis-diario",
            cron=CRON_DIARIO,
        ),
        simple_price_flow.to_deployment(name="ingestao-simple-price"),
        global_stats_flow.to_deployment(name="ingestao-global-stats"),
        coins_markets_flow.to_deployment(name="ingestao-coins-markets"),
    )


if __name__ == "__main__":
    if "--executar-uma-vez" in sys.argv:
        crypto_pipeline()
    else:
        agendar_flows()
