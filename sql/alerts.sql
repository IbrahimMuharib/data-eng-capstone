WITH judged AS (
  SELECT * FROM capstone.camera_daily WHERE status IN ('silent', 'spike', 'normal')
),
groups AS (
  SELECT day, source, schedule, count(*) FILTER (WHERE status = 'silent') AS silent, count(*) AS judged
  FROM judged GROUP BY day, source, schedule
),
areas AS (
  SELECT day, source, area, count(*) FILTER (WHERE status = 'silent') AS silent, count(*) AS judged
  FROM judged WHERE schedule = 'every day' AND area IS NOT NULL GROUP BY day, source, area
)
SELECT a.day, a.source, a.area AS place, a.silent, a.judged, 'area quiet' AS reading
FROM areas a JOIN groups g ON g.day = a.day AND g.source = a.source AND g.schedule = 'every day'
WHERE a.judged >= 3 AND 2 * a.silent >= a.judged AND (g.judged < 20 OR g.silent <= 0.2 * g.judged)
UNION ALL
SELECT day, source, 'whole source', silent, judged, 'citywide'
FROM groups WHERE schedule = 'every day' AND judged >= 20 AND silent > 0.2 * judged
UNION ALL
SELECT day, source, 'weekday cameras', silent, judged, 'probably schools closed'
FROM groups WHERE schedule = 'weekdays' AND 2 * silent > judged
ORDER BY 1, 2, 4 DESC;
