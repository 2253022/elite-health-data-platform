SELECT
    country,
    year,
    indicator,
    value
FROM {{ source('warehouse','health_raw') }}
