WITH period_calendar AS (
    SELECT
        congestion_period,
        COUNT(*) AS calendar_days
    FROM {{ ref('dim_date') }}
    WHERE congestion_period != 'other_period'
    GROUP BY congestion_period
)

SELECT
    d.congestion_period,
    z.borough,
    CASE
        WHEN f.payment_type_id = 0 THEN 'Flex Fare (0)'
        ELSE 'Standard Metered (1-6)'
    END AS fare_segment,
    pc.calendar_days,
    COUNT(*) AS trip_count,
    ROUND(COUNT(*) * 1.0 / NULLIF(pc.calendar_days, 0), 1) AS avg_daily_trips,
    ROUND(SUM(f.total_amount), 2) AS total_revenue,
    ROUND(AVG(f.fare_amount), 2) AS avg_fare_amount,
    ROUND(AVG(f.tip_amount), 2) AS avg_tip_amount,
    ROUND(AVG(f.total_amount), 2) AS avg_total_amount,
    ROUND(AVG(f.cbd_congestion_fee), 2) AS avg_cbd_fee,
    ROUND(SUM(f.cbd_congestion_fee), 2) AS total_cbd_fee_collected,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE f.cbd_congestion_fee > 0) / COUNT(*),
        2
    ) AS pct_trips_with_cbd_fee
FROM {{ ref('fct_trips') }} f
INNER JOIN {{ ref('dim_date') }} d
    ON f.pickup_date_key = d.date_key
INNER JOIN period_calendar pc
    ON d.congestion_period = pc.congestion_period
INNER JOIN {{ ref('dim_zone') }} z
    ON f.pu_location_id = z.location_id
WHERE f.pickup_month = f.source_month
  AND d.congestion_period != 'other_period'
GROUP BY
    d.congestion_period,
    z.borough,
    fare_segment,
    pc.calendar_days
ORDER BY
    z.borough,
    fare_segment,
    d.congestion_period
