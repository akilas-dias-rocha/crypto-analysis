"""Flow Prefect do pipeline de modelagem medalhão (dbt build).

Encadeia a task de `dbt build` das camadas silver/gold e registra
o artifact de resumo da execução.

Execução única:
    python pipelines/modelagem_medalhao/flow.py --executar-uma-vez
"""

from __future__ import annotations

import sys

from prefect import flow, get_run_logger
from prefect.artifacts import create_markdown_artifact

from pipelines.modelagem_medalhao.tasks import tarefa_dbt_build
from utils import configurar_logging

configurar_logging()


@flow(name="modelagem-medalhao", log_prints=True)
def modelagem_medalhao_flow() -> None:
    """Flow fino: executa o dbt build das camadas silver/gold."""
    logger = get_run_logger()
    logger.info("Iniciando modelagem medalhão (dbt build)")

    tarefa_dbt_build()

    create_markdown_artifact(
        key="resumo-modelagem-medalhao",
        description="Resumo da execução do dbt build (silver/gold)",
        markdown=(
            "## Modelagem medalhão — crypto-analysis\n\n"
            "- **Silver/Gold:** `dbt build` concluído (modelos + testes)\n"
        ),
    )

    logger.info("Modelagem medalhão concluída com sucesso")


if __name__ == "__main__":
    if "--executar-uma-vez" in sys.argv:
        modelagem_medalhao_flow()
    else:
        modelagem_medalhao_flow.serve(name="modelagem-medalhao")
