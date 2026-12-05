SELECT
    CAST(tpep_pickup_datetime AS DATE) AS trip_date,
    COUNT(*) AS trip_count,
    ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_minutes
FROM local.taxi.trips
WHERE
    tpep_pickup_datetime >=
        CAST('${hivevar:processing_month}-01' AS DATE)
    AND
    tpep_pickup_datetime <
        ADD_MONTHS(
            CAST('${hivevar:processing_month}-01' AS DATE),
            1
        )
GROUP BY CAST(tpep_pickup_datetime AS DATE)
ORDER BY trip_date;