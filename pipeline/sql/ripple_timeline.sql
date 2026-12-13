-- The ripple over time: for each breakdown, every other line's "minutes above normal" in 10-minute steps,
-- from 30 min before the ride went down to 60 min after it reopened. This is what the page animates,
-- so you can watch the crowd move: which lines swell while the ride is down, and when they settle again.
--   vs_normal = this line's wait minus its average at the same 10-minute slot on the other days
WITH slots AS (
    SELECT park_date, ride_id, any_value(ride) AS ride,
           (CAST(split_part(local_time, ':', 1) AS INT) * 60 + CAST(split_part(local_time, ':', 2) AS INT)) // 10 * 10 AS slot,
           avg(wait_min) AS wait
    FROM good WHERE status = 'open'
    GROUP BY park_date, ride_id, slot
),
normal AS (  -- one baseline per ride, day and slot: the same slot on every other day
    SELECT s.park_date, s.ride_id, s.slot, avg(n.wait) AS usual
    FROM slots s JOIN slots n ON n.ride_id = s.ride_id AND n.slot = s.slot AND n.park_date <> s.park_date
    GROUP BY s.park_date, s.ride_id, s.slot
),
events AS (SELECT * FROM outages WHERE kind = 'breakdown' AND duration_min >= 20)
SELECT e.ride AS down_ride, e.park_date, e.starts,
       s.ride, s.slot - e.start_m // 10 * 10 AS offset_min,
       round(s.wait, 0) AS wait,
       round(s.wait - n.usual, 1) AS vs_normal
FROM events e
JOIN slots s ON s.park_date = e.park_date AND s.ride_id <> e.ride_id
             AND s.slot BETWEEN e.start_m // 10 * 10 - 30 AND e.end_m + 60
JOIN normal n ON n.park_date = s.park_date AND n.ride_id = s.ride_id AND n.slot = s.slot
ORDER BY e.park_date, e.starts, s.ride, offset_min;
