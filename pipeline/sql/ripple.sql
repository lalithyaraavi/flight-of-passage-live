-- The ripple: when one ride breaks down (20+ min), how much longer do the other lines get?
-- "Extra minutes" compares each ride to its normal wait at the same time on the other days,
-- so a line that always grows mid-morning doesn't count as a ripple.
--   before = 30 min before the outage, during = the outage plus 20 min after it reopens
--   extra  = (during vs normal) minus (before vs normal)
WITH slots AS (  -- one value per ride per 10-minute slot
    SELECT park_date, ride_id, any_value(ride) AS ride,
           (CAST(split_part(local_time, ':', 1) AS INT) * 60 + CAST(split_part(local_time, ':', 2) AS INT)) // 10 * 10 AS slot,
           avg(wait_min) AS wait
    FROM good WHERE status = 'open'
    GROUP BY park_date, ride_id, slot
),
events AS (SELECT * FROM outages WHERE kind = 'breakdown' AND duration_min >= 20),
compared AS (
    SELECT e.ride AS down_ride, e.park_date, e.starts, e.ends, e.duration_min,
           s.ride_id, s.ride, s.slot, s.wait,
           s.wait - (SELECT avg(n.wait) FROM slots n
                      WHERE n.ride_id = s.ride_id AND n.slot = s.slot AND n.park_date <> s.park_date) AS vs_normal,
           s.slot BETWEEN e.start_m - 30 AND e.start_m - 10 AS is_before,
           s.slot BETWEEN e.start_m // 10 * 10 AND e.end_m + 20 AS is_during
    FROM events e
    JOIN slots s ON s.park_date = e.park_date AND s.ride_id <> e.ride_id
)
SELECT down_ride, park_date, starts, ends, duration_min, ride,
       round(avg(wait) FILTER (WHERE is_before), 0)                                        AS before_wait,
       max(wait) FILTER (WHERE is_during)                                                  AS peak_wait,
       round(avg(vs_normal) FILTER (WHERE is_during) - avg(vs_normal) FILTER (WHERE is_before), 1) AS extra_min
FROM compared
GROUP BY down_ride, park_date, starts, ends, duration_min, ride
HAVING count(*) FILTER (WHERE is_during AND vs_normal IS NOT NULL) >= 3
   AND count(*) FILTER (WHERE is_before AND vs_normal IS NOT NULL) >= 1
   AND max(wait) FILTER (WHERE is_during) > 5          -- skip walk-on attractions
ORDER BY park_date, starts, extra_min DESC;
