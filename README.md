# crypto-analysis

Pipeline de engenharia de dados em arquitetura medalhão (Bronze, Prata e Ouro) para dados de criptomoedas da API pública da CoinGecko.

## Visão geral

| Camada | Tecnologia | Responsabilidade |
|---|---|---|
| Ingestão | Python (`requests` + `boto3`) | Coleta da API CoinGecko |
| Orquestração | Prefect 3 | Agendamento e execução do pipeline (diário às 03:00 UTC) |
| Estado do Prefect | PostgreSQL | Backend do `prefect server` (nunca SQLite) |
| Storage | MinIO (S3 compatível) | Buckets `bronze`, `silver` e `gold` |
| Transformação | DuckDB + `dbt-duckdb` | Modelos e testes das camadas Prata e Ouro |
| Dataviz | Evidence | Relatórios lendo Parquet do bucket `gold` |

## Estrutura

```text
crypto-analysis/
├── .opencode/
│   ├── AGENTS.md               # Convenções do projeto
│   └── skills/data-pipeline/   # Skill com as diretrizes do pipeline
├── docker-compose.yml          # MinIO, Postgres, Prefect, pipeline e scheduler
├── Dockerfile                  # Imagem Python do pipeline (usuário não-root)
├── .env.example                # Template de variáveis de ambiente
├── pyproject.toml              # Dependências Python
├── dbt_project/
│   ├── dbt_project.yml         # Projeto dbt (bronze/silver/gold)
│   ├── profiles.yml            # DuckDB + httpfs (targets dev/prod)
│   └── models/                 # Modelos e testes dbt
├── ingestion/
│   ├── client.py               # Cliente CoinGecko (headers, backoff 429, ErroIngestao)
│   └── bronze.py               # JSONL + gravação idempotente no bucket bronze
├── utils.py                    # Funções genéricas globais (logging, concorrência, artifacts, env)
├── pipelines/                  # Um pipeline por finalidade, cada um com tasks.py + flow.py
│   ├── simple_price/           # GET /simple/price (cron 03:00 UTC)
│   ├── global_stats/           # GET /global (mcap, volume, dominância BTC/ETH) (cron 03:00 UTC)
│   ├── coins_markets/          # GET /coins/markets (rankings + sparkline) (cron 03:00 UTC)
│   └── modelagem_medalhao/     # dbt build silver/gold (cron 04:00 UTC)
└── orchestration/
    └── serve.py                # Registro via serve() dos 4 deployments com schedules independentes
```

## Pré-requisitos

- Docker + Docker Compose
- Integração WSL habilitada (se estiver no WSL)

## Comandos operacionais

```bash
# Subir serviços (MinIO + Postgres + Prefect + scheduler)
docker compose up -d

# Ver logs
docker compose logs -f

# Rodar uma ingestão isolada (uma vez)
docker compose run --rm pipeline python pipelines/simple_price/flow.py --executar-uma-vez
docker compose run --rm pipeline python pipelines/global_stats/flow.py --executar-uma-vez
docker compose run --rm pipeline python pipelines/coins_markets/flow.py --executar-uma-vez

# Rodar a modelagem medalhão (dbt build silver/gold) isolada
docker compose run --rm pipeline python pipelines/modelagem_medalhao/flow.py --executar-uma-vez

# Rodar dbt build (modelos + testes silver/gold)
docker compose run --rm pipeline dbt build --project-dir dbt_project --profiles-dir dbt_project

# Rodar dbt build no target prod
docker compose run --rm pipeline dbt build --project-dir dbt_project --profiles-dir dbt_project --target prod

# Interface do Prefect
# http://localhost:4200

# Interface do MinIO Console
# http://localhost:9001
```

> **Atenção:** nunca rode `dbt build` manualmente enquanto o scheduler estiver
> gravando no mesmo `dbt.duckdb` — o flow usa o global concurrency limit
> `duckdb-write=1`, mas comandos manuais fora do Prefect não passam por ele.

## Agendamento

Schedules independentes por pipeline (sem chaining):

| Pipeline | Cron (UTC) |
|---|---|
| `ingestao-simple-price` | `0 3 * * *` |
| `ingestao-global-stats` | `0 3 * * *` |
| `ingestao-coins-markets` | `0 3 * * *` |
| `modelagem-medalhao` | `0 4 * * *` (1h após ingestões) |

## Configuração

Copie o template e ajuste os valores:

```bash
cp .env.example .env
```

> **Nunca** commite o arquivo `.env` com credenciais reais.

## Contratos de dados

- Partição: `dt=YYYY-MM-DD`
- Bronze:
  - `s3://bronze/coingecko/simple_price/dt=YYYY-MM-DD/dados.jsonl`
  - `s3://bronze/coingecko/global_stats/dt=YYYY-MM-DD/dados.jsonl`
  - `s3://bronze/coingecko/coins_markets/dt=YYYY-MM-DD/dados.jsonl`
- Silver:
  - `s3://silver/coingecko_price/silver_coingecko_price.parquet`
  - `s3://silver/coingecko_global_stats/silver_coingecko_global_stats.parquet`
  - `s3://silver/coingecko_coins_markets/silver_coingecko_coins_markets.parquet`
- Gold:
  - `s3://gold/marts/mart_daily_price.parquet`
  - `s3://gold/marts/mart_daily_market_overview.parquet`
  - `s3://gold/marts/mart_daily_coin_ranking.parquet`
- Idempotência: reexecuções no mesmo `dt` sobrescrevem a partição sem duplicar linhas
