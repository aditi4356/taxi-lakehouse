-- For Flex Fare (payment_type_id = 0), total_amount is what the passenger actually paid;
-- fare_amount is back-calculated and can legitimately be negative when total_amount > 0.
-- Standard metered trips must have non-negative fare_amount, and no trip may have negative
-- total_amount, tip_amount, tolls_amount, or cbd_congestion_fee.
SELECT trip_id, payment_type_id, fare_amount, total_amount, cbd_congestion_fee
FROM {{ ref('fct_trips') }}
WHERE total_amount < 0
   OR tip_amount < 0
   OR tolls_amount < 0
   OR cbd_congestion_fee < 0
   OR (payment_type_id != 0 AND fare_amount < 0)
   OR (payment_type_id = 0 AND fare_amount < 0 AND total_amount <= 0)
