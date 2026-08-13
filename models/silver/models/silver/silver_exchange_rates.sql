{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='(rate_date, currency)'
) }}

SELECT
    rate_date,
    upper(trim(currency)) AS currency,
    exchange_rate,
    source_file,
    ingestion_time,
    now() AS dbt_processed_at
FROM {{ source('mini_pipeline', 'bronze_exchange_rates') }}
WHERE exchange_rate IS NOT NULL
  AND exchange_rate > 0