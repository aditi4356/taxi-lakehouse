-- Step 1 found 2002/2008 clock-skew rows and dropoff < pickup timestamps.
-- Gold fact table must only contain valid trip durations in the active window.
SELECT trip_id, pickup_date, trip_duration_minutes
FROM {{ ref('fct_trips') }}
WHERE pickup_date < DATE '2024-01-01'
   OR pickup_date >= DATE '2026-01-01'
   OR trip_duration_minutes < 0
   OR trip_duration_minutes > 1440
