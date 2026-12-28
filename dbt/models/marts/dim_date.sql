WITH bounds AS (
    SELECT
        LEAST(DATE '2024-01-01', DATE_TRUNC('month', MIN(pickup_date))::DATE) AS start_date,
        GREATEST(
            DATE '2025-01-31',
            (DATE_TRUNC('month', MAX(pickup_date)) + INTERVAL 1 MONTH - INTERVAL 1 DAY)::DATE
        ) AS end_date
    FROM {{ ref('stg_silver_trips') }}
),
calendar AS (
    SELECT UNNEST(generate_series(start_date, end_date, INTERVAL 1 DAY))::DATE AS full_date
    FROM bounds
)

SELECT
    CAST(strftime(full_date, '%Y%m%d') AS INTEGER) AS date_key,
    full_date,
    EXTRACT(YEAR FROM full_date)::INTEGER AS year,
    EXTRACT(MONTH FROM full_date)::INTEGER AS month,
    strftime(full_date, '%B') AS month_name,
    EXTRACT(DAY FROM full_date)::INTEGER AS day,
    EXTRACT(ISODOW FROM full_date)::INTEGER AS iso_day_of_week,
    strftime(full_date, '%A') AS day_name,
    EXTRACT(ISODOW FROM full_date) IN (6, 7) AS is_weekend,
    CASE
        WHEN full_date BETWEEN DATE '2024-01-01' AND DATE '2024-01-04' THEN 'jan_2024_new_year'
        WHEN full_date BETWEEN DATE '2024-01-05' AND DATE '2024-01-31' THEN 'jan_2024_yoy_matched'
        WHEN full_date BETWEEN DATE '2024-11-01' AND DATE '2024-12-31' THEN 'nov_dec_2024_holiday'
        WHEN full_date BETWEEN DATE '2025-01-01' AND DATE '2025-01-04' THEN 'jan_2025_new_year'
        WHEN full_date BETWEEN DATE '2025-01-05' AND DATE '2025-01-31' THEN 'jan_2025_post_cbd'
        ELSE 'other_period'
    END AS congestion_period,
    full_date >= DATE '2025-01-05' AS is_post_congestion_fee
FROM calendar
ORDER BY full_date
