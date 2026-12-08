SELECT
    a.airline_name,
    d.month,
    d.month_name,
    COUNT(f.is_arr_delayed) AS completed_flights,
    SUM(f.is_arr_delayed) AS delayed_flights,
    ROUND(AVG(f.is_arr_delayed) * 100, 2) AS delayed_pct
FROM fact_flights f
JOIN dim_airline a ON f.airline_code = a.airline_code
JOIN dim_date d ON f.date_key = d.date_key
WHERE f.is_arr_delayed IS NOT NULL
GROUP BY a.airline_name, d.month, d.month_name
ORDER BY a.airline_name, d.month