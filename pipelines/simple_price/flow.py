"""Flow Prefect do pipeline de ingestão /simple/price.

Encadeia as tasks de extração -> transformação -> carga e registra
o artifact de resumo da execução.

Execução única:
    python pipelines/simple_price/flow.py --executar-uma-vez
"""

from __future__ import annotations

import sys

from prefect import flow, get_run_logger

from pipelines.simple_price.tasks import (
    tarefa_carregar,
    tarefa_extrair,
    tarefa_transformar,
)
from utils import configurar_logging, criar_artifact_bronze

configurar_logging()


@flow(name="ingestao-simple-price", log_prints=True)
def simple_price_flow() -> dict:
    """Flow fino: extração -> transformação -> carga na Bronze."""
    logger = get_run_logger()

    payload, source_url = tarefa_extrair()
    linhas = tarefa_transformar(payload)
    resumo = tarefa_carregar(linhas, source_url)

    criar_artifact_bronze(
        key="resumo-simple-price",
        description="Resumo da ingestão /simple/price",
        titulo="Ingestão /simple/price",
        resumo=resumo,
    )
    logger.info(
        "Ingestão simple-price concluída: %d linhas", resumo["linhas"]
    )
    return resumo


if __name__ == "__main__":
    if "--executar-uma-vez" in sys.argv:
        simple_price_flow()
    else:
        simple_price_flow.serve(name="ingestao-simple-price")
