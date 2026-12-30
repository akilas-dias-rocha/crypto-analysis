---
name: data-pipeline
description: Convenções e guardrails para desenvolver, testar e operar pipelines de dados com arquitetura Medalhão (Bronze JSON, Silver/Gold Parquet no MinIO), Python, Prefect 3.x (self-hosted), dbt-core e DuckDB em Docker Compose. Use ao criar ou revisar flows, tasks, modelos dbt, scripts de ingestão ou configuração de containers.
---

# Data Pipeline Skill (Prefect + dbt + DuckDB + MinIO + Docker Compose)

## 1. Arquitetura Medalhão e Fluxo de Dados

* **Stack alvo:** single-node, self-hosted via Docker Compose (`prefect-server`, `postgres`, `worker`, `minio`).
* **Não introduzir over-engineering:** evite Kubernetes, Celery, Dask, Spark ou múltiplos work pools distribuídos, a menos que solicitado explicitamente.
* **Backend do Prefect:** `prefect-server` deve sempre usar **PostgreSQL** (`PREFECT_API_DATABASE_CONNECTION_URL`), nunca o SQLite padrão, para evitar travamentos de API sob concorrência de schedules e workers.
* **Camadas no Object Storage (MinIO / S3-compatível):**
  * **Bronze (`raw` — JSON):** arquivos JSON/NDJSON brutos gravados pelo Python (Extract/Load). **Imutável** — nunca altere ou enriqueça dados na Bronze; apenas adicione metadados de ingestão no caminho (ex.: `s3://bronze/<fonte>/<entidade>/dt=YYYY-MM-DD/run_id.json`).
  * **Silver (Parquet):** dados limpos, tipados, deduplicados e normalizados, lidos da Bronze e gravados como **Parquet** no MinIO (`s3://silver/<dominio>/<tabela>/...`).
  * **Gold (Parquet):** tabelas analíticas, agregações e *data marts* prontos para consumo, gravados como **Parquet** no MinIO (`s3://gold/<dominio>/<tabela>/...`).
* **DuckDB como engine de transformação:** o dbt + DuckDB lê os JSONs da Bronze e os Parquets da Silver/Gold via extensão `httpfs` (API S3 do MinIO), usando o arquivo `.duckdb` apenas como catálogo/engine de execução (ou exportando o resultado final diretamente para Parquet no MinIO via `COPY ... TO 's3://...'`).

## 2. Integração DuckDB + MinIO (S3)

* **Extensão `httpfs` e secrets:** configure o acesso ao MinIO usando `CREATE SECRET` (no `profiles.yml` ou em hook `on-run-start` do dbt) com variáveis de ambiente (`MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `USE_SSL false`, `URL_STYLE 'path'`). Nunca faça *hardcode* de chaves.
* **Leitura da Bronze (JSON):** prefira `read_json_auto('s3://bronze/.../*.json', union_by_name=true)` ou especificação explícita de schema para tolerar evolução de campos sem quebrar o pipeline.
* **Escrita em Silver/Gold (Parquet):** prefira materializações `external` (ex.: `dbt-duckdb` com `location` apontando para `s3://silver/...` ou `s3://gold/...`) ou macros de `COPY (...) TO 's3://...' (FORMAT PARQUET, OVERWRITE_OR_IGNORE 1)`.
* **Consumo downstream:** BI, notebooks e APIs devem consumir prioritariamente os arquivos **Parquet da Gold no MinIO** (sem abrir o arquivo `.duckdb` em modo de escrita).

## 3. Regras Críticas do DuckDB (Single-Writer)

* **Lock de escrita:** apenas **1 processo** pode escrever no mesmo arquivo `.duckdb` por vez.
* **Concurrency limit obrigatório:** todo `@flow` ou `@task` que execute dbt/escrita no mesmo `.duckdb` deve usar controle de concorrência do Prefect (`concurrency_limit=1` no work pool/deployment ou global concurrency limit / tag `duckdb-write`) para evitar `IO Error: Could not set lock on file`.
* **Leitura local do `.duckdb`:** se algum script precisar inspecionar o catálogo `.duckdb` diretamente, abra sempre em modo `read_only=True`.
* **Conexões curtas:** ao usar DuckDB em Python, sempre utilize `with duckdb.connect(...) as con:` para liberar o lock imediatamente.

## 4. Prefect 3.x — Boas Práticas

* **Estrutura de flows:** mantenha `@flow` como orquestrador fino e `@task` para unidades atômicas (extração para Bronze JSON, validação básica do arquivo, execução do `dbt build` Silver/Gold).
* **Política de retries:**
  * **Usar `retries`** apenas em falhas transitórias de I/O, rede, APIs externas ou comunicação com o MinIO (ex.: `retries=3, retry_delay_seconds=[10, 30, 60]`).
  * **Não usar `retries`** em falhas determinísticas (erros de sintaxe SQL, falha de teste dbt, JSON malformado/schema inválido).
* **Idempotência:** todo flow deve poder ser reexecutado para a mesma data/partição sem duplicar registros (chaves de objeto determinísticas na Bronze e sobrescrita de partição ou `incremental` com `unique_key` na Silver/Gold).
* **Segredos e configuração:** credenciais do MinIO, Postgres e APIs devem vir sempre de variáveis de ambiente (`.env` não versionado) ou Prefect Blocks/Secrets.
* **Observabilidade:** registre quantidade de arquivos/linhas gravados e o prefixo `s3://...` nos logs do Prefect; use artefatos (`create_markdown_artifact` / `create_table_artifact`) para resumir execuções.

## 5. dbt-core — Padrões de Execução

* **Preferir `dbt build`:** use `dbt build` em vez de `dbt run` isolado, para rodar modelos e testes juntos e interromper modelos *downstream* (Gold) se um teste crítico na Silver falhar.
* **Organização de modelos:** separe claramente `models/silver/` (lendo JSON da Bronze e gravando Parquet) e `models/gold/` (lendo Parquet da Silver e gravando Parquet).
* **Execução seletiva:** utilize `--select` (ex.: `dbt build --select tag:silver`) quando o flow atualizar apenas uma camada ou domínio.
* **Targets claros:** separe `dev` e `prod` no `profiles.yml` (versionando apenas `profiles.yml.example` se houver caminhos ou credenciais sensíveis).
* **Testes mínimos:** todo modelo Silver e Gold deve ter ao menos `unique` e `not_null` nas chaves primárias.

## 6. Docker Compose e Volumes

* **Rede interna:** o `worker` e o `dbt` devem acessar o MinIO pelo nome do serviço na rede do Docker Compose (ex.: `http://minio:9000`), nunca por `localhost`.
* **Volumes compartilhados:** o volume do `.duckdb` (se persistido) e o projeto dbt devem ser montados de forma consistente no `worker` com `UID`/`GID` alinhados.
* **Sem mutação manual durante runs:** nunca execute comandos `dbt` manuais que escrevam no mesmo `.duckdb` ou nas mesmas partições do MinIO enquanto um deployment agendado estiver em execução.

## 7. Checklist antes de finalizar qualquer mudança

1. A Bronze recebe JSON bruto e imutável no MinIO, e Silver/Gold gravam Parquet?
2. O acesso ao MinIO usa `httpfs` + `CREATE SECRET` via variáveis de ambiente (com `URL_STYLE 'path'` e endpoint de rede do Docker)?
3. O flow/task de escrita no DuckDB está protegido com `concurrency_limit=1`?
4. Os `retries` estão aplicados apenas a tarefas de rede/API/MinIO?
5. A reexecução para a mesma partição/data é idempotente sem duplicar dados?