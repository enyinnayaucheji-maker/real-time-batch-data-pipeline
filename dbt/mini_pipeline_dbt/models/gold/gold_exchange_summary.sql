{{ config(materialized='table') }}

SELECT
    rate_date,
    COUNT(DISTINCT currency) AS currency_count,
    AVG(exchange_rate) AS average_exchange_rate,
    MIN(exchange_rate) AS minimum_exchange_rate,
    MAX(exchange_rate) AS maximum_exchange_rate
FROM {{ ref('silver_exchange_rates') }}
GROUP BY rate_date
ORDER BY rate_date