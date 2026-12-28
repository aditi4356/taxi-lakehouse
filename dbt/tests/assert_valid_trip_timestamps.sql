-- Step 1 found clock-skew rows (2002/2008), stray future rows (e.g. Mar 2025 in Dec 2024),
-- and dropoff < pickup timestamps. Validate dynamically against each row's source_month
-- (allowing a 1-day midnight/timezone boundary spillover) so 2026+ months remain valid.
SELECT trip_id, source_month, pickup_date, trip_duration_minutes
FROM {{ ref('fct_trips') }}
WHERE pickup_date < (strptime(source_month || '-01', '%Y-%m-%d')::DATE - INTERVAL 1 DAY)
   OR pickup_date >= ((strptime(source_month || '-01', '%Y-%m-%d')::DATE + INTERVAL 1 MONTH) + INTERVAL 1 DAY)
   OR trip_duration_minutes < 0
   OR trip_duration_minutes > 1440
