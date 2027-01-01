-- Bronze: leitura crua do JSONL no MinIO, sem transformação de negócio.
-- select * preserva todos os campos do payload (inclusive metadados
-- extracted_at, source_url, dt) e a coluna filename injetada pelo
-- read_json_auto. Tipagem e deduplicação acontecem na camada silver.
select *
from {{ source('bronze', 'coingecko_coins_markets') }}
