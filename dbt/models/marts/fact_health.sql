SELECT
    country,
    year,
    indicator,
    AVG(value) AS avg_health_score,
    COUNT(*) AS observations
FROM {{ ref('stg_health') }}
GROUP BY 1,2,3
