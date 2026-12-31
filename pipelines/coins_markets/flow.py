"""Flow Prefect do pipeline de ingestão /coins/markets.

Encadeia as tasks de extração -> transformação -> carga e registra
o artifact de resumo da execução.

Execução única:
    python pipelines/coins_markets/flow.py --executar-uma-vez
"""

from __future__ import annotations

import logging
import sys

from prefect import flow, get_run_logger
from prefect.artifacts import create_markdown_artifact

from pipelines.coins_markets.tasks import (
    tarefa_carregar,
    tarefa_extrair,
    tarefa_transformar,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S%z",
)


@flow(name="ingestao-coins-markets", log_prints=True)
def coins_markets_flow() -> dict:
    """Flow fino: extração -> transformação -> carga na Bronze."""
    logger = get_run_logger()

    payload, source_url = tarefa_extrair()
    linhas = tarefa_transformar(payload)
    resumo = tarefa_carregar(linhas, source_url)

    create_markdown_artifact(
        key="resumo-coins-markets",
        description="Resumo da ingestão /coins/markets",
        markdown=(
            "## Ingestão /coins/markets\n\n"
            f"- **Partição:** `{resumo['dt']}`\n"
            f"- **Bronze:** {resumo['linhas']} linhas em "
            f"`s3://{resumo['bucket']}/{resumo['chave']}`\n"
        ),
    )
    logger.info(
        "Ingestão coins-markets concluída: %d linhas", resumo["linhas"]
    )
    return resumo


if __name__ == "__main__":
    if "--executar-uma-vez" in sys.argv:
        coins_markets_flow()
    else:
        coins_markets_flow.serve(name="ingestao-coins-markets")
