"""Orquestração do pipeline crypto-analysis com Prefect.

Flow diário (cron 03:00 UTC) que executa a ingestão CoinGecko para o
bucket bronze e, em seguida, o `dbt build` das camadas silver/gold.
O build do Evidence será encadeado aqui numa próxima fase.
"""

from __future__ import annotations

import logging
import subprocess
import sys

from prefect import flow, get_client, get_run_logger, task
from prefect.artifacts import create_markdown_artifact
from prefect.concurrency.sync import concurrency

from ingestion.extract import executar_ingestao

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


@task(name="ingestao-coingecko", retries=3, retry_delay_seconds=[60, 300, 900])
def tarefa_ingestao() -> dict:
    """Executa a ingestão Bronze e retorna o resumo da execução.

    Retries cobrem falhas transitórias de rede/API CoinGecko/MinIO (a
    extração já aplica backoff interno; aqui é a última linha de defesa).
    """
    return executar_ingestao()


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
    """Flow principal: ingestão CoinGecko -> dbt build (silver/gold)."""
    logger = get_run_logger()
    logger.info("Iniciando pipeline diário de criptomoedas")

    garantir_limite_concorrencia()

    resumo = tarefa_ingestao()
    tarefa_dbt_build()

    # Próxima fase (fora do escopo atual):
    # 1. build/refresh do Evidence lendo s3://gold/marts/*.parquet

    create_markdown_artifact(
        key="resumo-execucao",
        description="Resumo da última execução do pipeline diário",
        markdown=(
            "## Pipeline diário — crypto-analysis\n\n"
            f"- **Partição:** `{resumo['dt']}`\n"
            f"- **Bronze:** {resumo['linhas']} linhas gravadas em "
            f"`s3://{resumo['bucket']}/{resumo['chave']}`\n"
            "- **Silver/Gold:** `dbt build` concluído (modelos + testes)\n"
        ),
    )

    logger.info("Pipeline concluído com sucesso")


if __name__ == "__main__":
    if "--executar-uma-vez" in sys.argv:
        crypto_pipeline()
    else:
        crypto_pipeline.serve(
            name="crypto-analysis-diario",
            cron=CRON_DIARIO,
        )
