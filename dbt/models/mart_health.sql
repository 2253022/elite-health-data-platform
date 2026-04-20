SELECT country, AVG(value) as avg_value
FROM health
GROUP BY country
