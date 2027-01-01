# AGENTS.md

## Visão geral do projeto
Pipeline de engenharia de dados em arquitetura medalhão (Bronze, Prata e Ouro) rodando em Docker.
- **Ingestão:** Python (`requests` + `boto3`) consumindo a API pública da CoinGecko.
- **Orquestração:** Prefect (`@flow` e `@task` com retries e idempotência).
- **Storage:** MinIO (S3 compatível) com buckets `bronze`, `silver` e `gold`.
- **Engine SQL & Transformação:** DuckDB + `dbt-duckdb` (extensão `httpfs`).
- **Dataviz:** Evidence (`@evidence-dev/duckdb`), lendo diretamente arquivos **Parquet** no bucket `gold`.
- **Idioma padrão:** PT-BR para documentação, comentários, commits e mensagens de erro.

## Convenções de Engenharia de Dados
Sempre siga as diretrizes definidas em `.opencode/skills/data-pipeline/SKILL.md` ao criar, editar ou revisar flows Prefect, modelos dbt, scripts DuckDB/MinIO ou o `docker-compose.yml`.

## Estrutura do repositório
```text
crypto-analysis/
├── .opencode/
│   ├── AGENTS.md               # Este arquivo
│   └── skills/data-pipeline/   # Skill com convenções do pipeline
├── docker-compose.yml          # MinIO, Postgres, Prefect, pipeline e scheduler
├── .env                        # Variáveis de ambiente (nunca commitar)
├── pyproject.toml              # Dependências Python (requests, boto3, prefect, duckdb, dbt-duckdb)
├── ingestion/
│   ├── client.py               # Cliente CoinGecko (headers, backoff 429, ErroIngestao)
│   └── bronze.py               # JSONL + gravação idempotente no bucket bronze
├── utils.py                    # Funções genéricas globais (logging, concorrência, artifacts, env)
├── pipelines/                  # Um pipeline por finalidade, cada um com tasks.py + flow.py
│   ├── simple_price/           # GET /simple/price
│   ├── global_stats/           # GET /global
│   ├── coins_markets/          # GET /coins/markets
│   └── modelagem_medalhao/     # dbt build silver/gold
├── orchestration/
│   └── serve.py                # Registro via serve() dos 4 deployments com schedules independentes
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml            # DuckDB + httpfs apontando para o MinIO
│   └── models/
│       ├── bronze/
│       ├── silver/
│       └── gold/
└── evidence_app/
    ├── sources/gold/           # Conexão DuckDB lendo s3://gold/**/*.parquet
    └── pages/
        └── index.md            # Relatórios em Markdown + SQL
Fonte de dados (CoinGecko)
Endpoints ingeridos (demo):
- GET /simple/price?ids=bitcoin,ethereum,solana&vs_currencies=usd
- GET /global
- GET /coins/markets?vs_currency=usd&order=market_cap_desc&per_page=250&sparkline=true

## Pull Request
Use o template pull_request_template.md para gerar o texto do Pull Request.

Requisitos de ingestão:

Incluir User-Agent descritivo e tratamento de 429 Too Many Requests / timeout com backoff.

Registrar metadados de execução junto ao payload (extracted_at, source_url, dt=YYYY-MM-DD).

Gravar em s3://bronze/coingecko/<entidade>/dt=YYYY-MM-DD/dados.jsonl, onde `<entidade>` é simple_price, global_stats ou coins_markets (JSONL com metadados de extração por linha; Parquet fica para a camada seguinte, mantendo partição por data).

Regras de storage, DuckDB e dbt
MinIO local em Docker: usar http://minio:9000 dentro da rede Docker, s3_use_ssl = false e s3_url_style = 'path'.

Camada Bronze: leitura dos dados crus particionados; não aplicar regra de negócio destrutiva.

Camada Prata (silver): tipagem explícita, normalização de nomes (snake_case), deduplicação por chave + timestamp e testes (not_null, unique, accepted_values).

Camada Ouro (gold): tabelas/marts analíticos materializados em Parquet no bucket gold para consumo do Evidence.

Idempotência: reexecuções para a mesma partição (dt) devem sobrescrever/atualizar de forma determinística sem duplicar linhas.

Regras para o Evidence
A fonte em evidence_app/sources/gold/ deve consultar os arquivos Parquet do MinIO (via httpfs no DuckDB ou sincronização controlada no step de build do pipeline), evitando dependência de lock de arquivo .duckdb concorrente.

Manter queries SQL versionadas e reprodutíveis em evidence_app/pages/.

Comandos operacionais (Docker)
Subir serviços: docker compose up -d

Verificar logs: docker compose logs -f

Rodar ingestão isolada: docker compose run --rm pipeline python pipelines/<entidade>/flow.py --executar-uma-vez

Rodar testes e modelos dbt: docker compose run --rm pipeline dbt build --project-dir dbt_project --profiles-dir dbt_project

Build do Evidence (fase futura): docker compose run --rm evidence npm run build

Limites e segurança para agentes
Nunca editar ou sugerir commit de credenciais reais em .env ou profiles.yml.

Não alterar contratos de partição (dt=YYYY-MM-DD) ou nomes de buckets sem atualizar pipelines/, ingestion/, dbt_project/ e evidence_app/ juntos.

Ao criar ou alterar modelos dbt, sempre adicionar/atualizar testes básicos e rodar dbt compile / dbt build quando o ambiente estiver disponível.

Preferir mudanças pequenas, explícitas e fáceis de validar via docker compose.