"""Tasks do pipeline de modelagem medalhão (dbt + DuckDB).

A task `tarefa_dbt_build` executa o `dbt build` das camadas silver/gold
sob exclusão mútua do arquivo .duckdb (global concurrency limit
`duckdb-write=1`).
"""

from __future__ import annotations

import subprocess

from prefect import task

from utils import contexto_duckdb_write


@task(name="dbt-build")
def tarefa_dbt_build() -> None:
    """Executa `dbt build` sob exclusão mútua do .duckdb (duckdb-write=1).

    Sem retries: falha de SQL ou teste dbt é determinística e não deve
    ser repetida (skill data-pipeline §4).
    """
    with contexto_duckdb_write():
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
