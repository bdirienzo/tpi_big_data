SELECT
    f.origin_airport_code,
    org.city AS origin_city,
    f.dest_airport_code,
    dst.city AS dest_city,
    COUNT(*) AS flights,
    COUNT(f.is_arr_delayed) AS completed_flights,

    ROUND(AVG(
        CASE WHEN f.is_arr_delayed IS NOT NULL
        THEN f.arr_delay END
    ), 2) AS avg_arr_delay_min

FROM fact_flights f
JOIN dim_airport org ON f.origin_airport_code = org.airport_code
JOIN dim_airport dst ON f.dest_airport_code = dst.airport_code

WHERE f.origin_airport_code <> 'UNK'
    AND f.dest_airport_code <> 'UNK'

GROUP BY
    f.origin_airport_code,
    org.city,
    f.dest_airport_code,
    dst.city

HAVING COUNT(*) >= 1000

ORDER BY avg_arr_delay_min DESC NULLS LAST

LIMIT 10