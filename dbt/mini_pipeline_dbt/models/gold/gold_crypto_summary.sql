{{ config(materialized='table') }}

SELECT
    symbol,
    argMax(last_price, ingestion_time) AS latest_price,
    avg(last_price) AS average_price,
    max(high_price) AS highest_price,
    min(low_price) AS lowest_price,
    sum(volume) AS total_volume,
    avg(price_change_percent) AS average_price_change_percent,
    count() AS total_observations,
    max(ingestion_time) AS latest_ingestion_time
FROM {{ ref('silver_crypto_prices') }}
GROUP BY symbol