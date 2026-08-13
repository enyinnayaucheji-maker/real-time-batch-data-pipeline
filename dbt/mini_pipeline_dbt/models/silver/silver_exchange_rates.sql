{{ config(materialized='table') }}

SELECT
    rate_date,
    currency,
    exchange_rate,
    source_file,
    ingestion_time
FROM {{ source('mini_pipeline', 'bronze_exchange_rates') }}
WHERE exchange_rate IS NOT NULL