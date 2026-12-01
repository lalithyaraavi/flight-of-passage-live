-- Every time a ride closed during its own operating hours, labelled by kind.
--   scheduled   : the same ride also closed within 20 min of this time on 2+ other days (a planned break)
--   park_wide   : 3+ rides closed in the same 10 minutes (weather, park event)
--   breakdown   : just this ride went down; these are the ones whose ripple we measure
WITH readings AS (
    SELECT park_date, ride_id, ride, status,
           CAST(split_part(local_time, ':', 1) AS INT) * 60 + CAST(split_part(local_time, ':', 2) AS INT) AS m
    FROM good
    WHERE ride_id IN (SELECT ride_id FROM good WHERE status = 'open' GROUP BY ride_id HAVING count(*) >= 20)
),
hours AS (  -- a ride's operating window for the day: first to last open reading
    SELECT park_date, ride_id,
           min(m) FILTER (WHERE status = 'open') AS opens,
           max(m) FILTER (WHERE status = 'open') AS closes
    FROM readings GROUP BY park_date, ride_id
),
inside AS (
    SELECT r.*,
           sum(CASE WHEN r.status = 'closed' THEN 0 ELSE 1 END)
               OVER (PARTITION BY r.ride_id, r.park_date ORDER BY r.m) AS grp
    FROM readings r JOIN hours h USING (park_date, ride_id)
    WHERE r.m BETWEEN h.opens AND h.closes
),
runs AS (  -- consecutive closed readings form one outage
    SELECT ride_id, any_value(ride) AS ride, park_date, min(m) AS start_m, max(m) AS last_closed_m, count(*) AS readings
    FROM inside WHERE status = 'closed'
    GROUP BY ride_id, park_date, grp
),
ended AS (  -- outage ends at the first open reading after it
    SELECT r.*,
           (SELECT min(i.m) FROM inside i
             WHERE i.ride_id = r.ride_id AND i.park_date = r.park_date AND i.m > r.last_closed_m AND i.status <> 'closed') AS end_m
    FROM runs r
),
labelled AS (
    SELECT e.*,
           coalesce(e.end_m, e.last_closed_m + 10) - e.start_m AS duration_min,
           (SELECT count(DISTINCT o.ride_id) FROM runs o
             WHERE o.park_date = e.park_date AND abs(o.start_m - e.start_m) <= 10) AS rides_closed_together,
           (SELECT count(DISTINCT o.park_date) FROM runs o
             WHERE o.ride_id = e.ride_id AND o.park_date <> e.park_date AND abs(o.start_m - e.start_m) <= 20) >= 2 AS repeats
    FROM ended e
)
SELECT ride_id, ride, park_date,
       printf('%02d:%02d', start_m // 60, start_m % 60) AS starts,
       printf('%02d:%02d', (start_m + duration_min) // 60, (start_m + duration_min) % 60) AS ends,
       start_m, start_m + duration_min AS end_m, duration_min,
       CASE WHEN rides_closed_together >= 3 THEN 'park_wide'
            WHEN repeats THEN 'scheduled'
            ELSE 'breakdown' END AS kind
FROM labelled
ORDER BY park_date, start_m, ride;
