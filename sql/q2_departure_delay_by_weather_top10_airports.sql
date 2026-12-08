WITH top_airports AS (
    SELECT origin_airport_code
    FROM fact_flights
    WHERE origin_airport_code <> 'UNK'
    GROUP BY origin_airport_code
    ORDER BY COUNT(*) DESC, origin_airport_code
    LIMIT 10
)

SELECT
    ap.airport_code,
    ap.city,
    w.precipitation_category,
    w.wind_category,
    COUNT(f.dep_delay) AS flights,
    ROUND(AVG(f.dep_delay), 2) AS avg_dep_delay_min

FROM fact_flights f
JOIN top_airports t ON f.origin_airport_code = t.origin_airport_code
JOIN dim_airport ap ON f.origin_airport_code = ap.airport_code
JOIN dim_weather w ON f.weather_key = w.weather_key

WHERE w.weather_key <> -1
    AND f.is_cancelled = 0
    AND f.dep_delay IS NOT NULL

GROUP BY
    ap.airport_code,
    ap.city,
    w.precipitation_category,
    w.precipitation_rank,
    w.wind_category,
    w.wind_rank

ORDER BY
    ap.airport_code,
    w.precipitation_rank,
    w.wind_rank