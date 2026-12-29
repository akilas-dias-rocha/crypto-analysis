# crypto-analysis

Pipeline de engenharia de dados em arquitetura medalhão (Bronze, Prata e Ouro) para dados de criptomoedas da API pública da CoinGecko.

## Visão geral

| Camada | Tecnologia | Responsabilidade |
|---|---|---|
| Ingestão | Python (`requests` + `boto3`) | Coleta da API CoinGecko |
| Orquestração | Prefect | Agendamento e execução do pipeline (diário às 03:00 UTC) |
| Storage | MinIO (S3 compatível) | Buckets `bronze`, `silver` e `gold` |
| Transformação | DuckDB + `dbt-duckdb` | Modelos e testes das camadas Prata e Ouro |
| Dataviz | Evidence | Relatórios lendo Parquet do bucket `gold` |

## Estrutura

```text
crypto-analysis/
├── AGENTS.md
├── docker-compose.yml          # MinIO, Prefect, pipeline e scheduler
├── Dockerfile                  # Imagem Python do pipeline
├── .env.example                # Template de variáveis de ambiente
├── pyproject.toml              # Dependências Python
├── ingestion/
│   └── extract.py              # Coleta CoinGecko → Parquet particionado no bronze
└── orchestration/
    └── pipeline.py             # Flow Prefect com execução diária agendada
```

## Pré-requisitos

- Docker + Docker Compose
- Integração WSL habilitada (se estiver no WSL)

## Comandos operacionais

```bash
# Subir serviços (MinIO + Prefect + scheduler)
docker compose up -d

# Ver logs
docker compose logs -f

# Rodar ingestão isolada
docker compose run --rm pipeline python ingestion/extract.py

# Interface do Prefect
# http://localhost:4200

# Interface do MinIO Console
# http://localhost:9001
```

## Configuração

Copie o template e ajuste os valores:

```bash
cp .env.example .env
```

> **Nunca** commite o arquivo `.env` com credenciais reais.

## Contratos de dados

- Partição: `dt=YYYY-MM-DD`
- Bronze: `s3://bronze/coingecko/simple_price/dt=YYYY-MM-DD/dados.parquet`
- Idempotência: reexecuções no mesmo `dt` sobrescrevem a partição sem duplicar linhas
