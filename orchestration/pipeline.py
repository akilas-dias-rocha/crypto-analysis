"""Orquestração do pipeline crypto-analysis com Prefect.

Flow diário (cron 03:00 UTC) que executa a ingestão CoinGecko para o
bucket bronze e, em seguida, o `dbt build` das camadas silver/gold.
O build do Evidence será encadeado aqui numa próxima fase.
"""

from __future__ import annotations

import logging
import subprocess
import sys

from prefect import flow, get_run_logger, task

from ingestion.extract import main as executar_ingestao

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S%z",
)

CRON_DIARIO = "0 3 * * *"  # todos os dias às 03:00 UTC


@task(name="ingestao-coingecko", retries=3, retry_delay_seconds=[60, 300, 900])
def tarefa_ingestao() -> None:
    """Executa a ingestão Bronze; falha o flow se a extração retornar erro."""
    codigo_saida = executar_ingestao()
    if codigo_saida != 0:
        raise RuntimeError(
            "Ingestão CoinGecko falhou; consulte os logs do task para detalhes."
        )


@task(name="dbt-build", retries=2, retry_delay_seconds=[60, 180])
def tarefa_dbt_build() -> None:
    """Executa `dbt build` (bronze -> silver -> gold + testes + export Parquet)."""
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
    """Flow principal: ingestão CoinGecko -> dbt build (silver/gold)."""
    logger = get_run_logger()
    logger.info("Iniciando pipeline diário de criptomoedas")

    tarefa_ingestao()
    tarefa_dbt_build()

    # Próxima fase (fora do escopo atual):
    # 1. build/refresh do Evidence lendo s3://gold/marts/*.parquet

    logger.info("Pipeline concluído com sucesso")


if __name__ == "__main__":
    if "--executar-uma-vez" in sys.argv:
        crypto_pipeline()
    else:
        crypto_pipeline.serve(
            name="crypto-analysis-diario",
            cron=CRON_DIARIO,
        )
