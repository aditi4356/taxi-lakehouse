-- Step 1 found 68k-90k rows/month with trip_distance <= 0 and ~100 extreme > 500 mi.
SELECT trip_id, trip_distance
FROM {{ ref('fct_trips') }}
WHERE trip_distance <= 0
   OR trip_distance > 500
