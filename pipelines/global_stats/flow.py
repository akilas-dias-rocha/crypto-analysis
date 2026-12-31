"""Flow Prefect do pipeline de ingestão /global.

Encadeia as tasks de extração -> transformação -> carga e registra
o artifact de resumo da execução.

Execução única:
    python pipelines/global_stats/flow.py --executar-uma-vez
"""

from __future__ import annotations

import logging
import sys

from prefect import flow, get_run_logger
from prefect.artifacts import create_markdown_artifact

from pipelines.global_stats.tasks import (
    tarefa_carregar,
    tarefa_extrair,
    tarefa_transformar,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S%z",
)


@flow(name="ingestao-global-stats", log_prints=True)
def global_stats_flow() -> dict:
    """Flow fino: extração -> transformação -> carga na Bronze."""
    logger = get_run_logger()

    payload, source_url = tarefa_extrair()
    linhas = tarefa_transformar(payload)
    resumo = tarefa_carregar(linhas, source_url)

    create_markdown_artifact(
        key="resumo-global-stats",
        description="Resumo da ingestão /global",
        markdown=(
            "## Ingestão /global\n\n"
            f"- **Partição:** `{resumo['dt']}`\n"
            f"- **Bronze:** {resumo['linhas']} linhas em "
            f"`s3://{resumo['bucket']}/{resumo['chave']}`\n"
        ),
    )
    logger.info(
        "Ingestão global-stats concluída: %d linhas", resumo["linhas"]
    )
    return resumo


if __name__ == "__main__":
    if "--executar-uma-vez" in sys.argv:
        global_stats_flow()
    else:
        global_stats_flow.serve(name="ingestao-global-stats")
