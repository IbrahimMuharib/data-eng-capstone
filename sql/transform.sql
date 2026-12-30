-- Four sources into one shape, one row per camera per day, then each camera's area.
-- Rows with no camera ID are kept on purpose: the pipeline cleans them out.
\set ON_ERROR_STOP on
SET timezone = 'UTC';
BEGIN;
DROP TABLE IF EXISTS own.camera_days, own.camera_area;
CREATE TABLE own.camera_days AS
WITH shaped AS (
  SELECT 'chi_speed' AS source, 'Chicago' AS city, 'speed' AS camera_type,
         camera_id AS native_id, address, violation_date, violations,
         latitude, longitude, NULL AS area_name
  FROM own.speed_cams
  UNION ALL
  SELECT 'chi_red', 'Chicago', 'red light', regexp_replace(camera_id, '\.0$', ''),
         intersection, violation_date, violations, latitude, longitude, NULL
  FROM own.red_cams
  UNION ALL
  SELECT 'sf_speed', 'San Francisco', 'speed', site_id, location, date,
         coalesce(issued_citations, 0) + coalesce(issued_warnings, 0),
         latitude, longitude, analysis_neighborhood
  FROM own.sf_cams
  UNION ALL
  -- Canberra: a site that was split into N and S later has no entry of its own, so use N's place
  SELECT 'act_fixed', 'Canberra', 'red light and speed', a.camera_location,
         p.location_description, a.offence_date, a.violations,
         p.latitude, p.longitude, NULL
  FROM own.act_cams a
  LEFT JOIN LATERAL (
    SELECT * FROM own.act_places p
    WHERE p.camera_location_code IN (a.camera_location, a.camera_location || 'N')
    ORDER BY p.camera_location_code = a.camera_location DESC LIMIT 1
  ) p ON true
  WHERE a.infringement_type = 'TRF_RLC'
)
SELECT source, city, camera_type, source || ':' || native_id AS camera_id,
       max(address) AS address, violation_date, sum(violations) AS violations,
       max(latitude) AS latitude, max(longitude) AS longitude, max(area_name) AS area_name
FROM shaped
GROUP BY source, city, camera_type, native_id, violation_date;
CREATE UNIQUE INDEX ON own.camera_days (camera_id, violation_date);
CREATE INDEX ON own.camera_days (violation_date);

CREATE TABLE own.camera_area AS
SELECT DISTINCT ON (d.camera_id) d.camera_id, coalesce(d.area_name, a.area) AS area
FROM own.camera_days d
LEFT JOIN own.areas a ON d.city = 'Chicago'
  AND ST_Contains(a.geom, ST_SetSRID(ST_Point(d.longitude, d.latitude), 4326))
WHERE d.camera_id IS NOT NULL AND d.latitude IS NOT NULL
ORDER BY d.camera_id, d.violation_date DESC;
COMMIT;
ANALYZE own.camera_days; ANALYZE own.camera_area;
