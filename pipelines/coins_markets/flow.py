"""Flow Prefect do pipeline de ingestão /coins/markets.

Encadeia as tasks de extração -> transformação -> carga e registra
o artifact de resumo da execução.

Execução única:
    python pipelines/coins_markets/flow.py --executar-uma-vez
"""

from __future__ import annotations

import sys

from prefect import flow, get_run_logger

from pipelines.coins_markets.tasks import (
    tarefa_carregar,
    tarefa_extrair,
    tarefa_transformar,
)
from utils import configurar_logging, criar_artifact_bronze

configurar_logging()


@flow(name="ingestao-coins-markets", log_prints=True)
def coins_markets_flow() -> dict:
    """Flow fino: extração -> transformação -> carga na Bronze."""
    logger = get_run_logger()

    payload, source_url = tarefa_extrair()
    linhas = tarefa_transformar(payload)
    resumo = tarefa_carregar(linhas, source_url)

    criar_artifact_bronze(
        key="resumo-coins-markets",
        description="Resumo da ingestão /coins/markets",
        titulo="Ingestão /coins/markets",
        resumo=resumo,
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
