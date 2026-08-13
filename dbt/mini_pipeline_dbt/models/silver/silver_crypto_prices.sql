{{ config(materialized='table') }}

SELECT
    symbol,
    last_price,
    price_change,
    price_change_percent,
    high_price,
    low_price,
    volume,
    quote_volume,
    trade_count,
    toDateTime(open_time / 1000) AS open_time,
    toDateTime(close_time / 1000) AS close_time,
    ingestion_time
FROM {{ source('mini_pipeline', 'bronze_crypto_prices') }}
WHERE
    symbol IS NOT NULL
    AND symbol != ''
    AND last_price > 0