"""Pipeline de modelagem medalhão (dbt build silver/gold).

Executa o `dbt build` após as ingestões CoinGecko, transformando
os dados da Bronze em Silver e Gold no MinIO via DuckDB.
"""
