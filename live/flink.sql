-- The two things Flink works out from the event stream.
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'camera-health-live';
SET 'parallelism.default' = '2';
SET 'pipeline.auto-watermark-interval' = '50ms';

-- Every ticket and every heartbeat. The watermark lets events arrive up to 20 seconds late.
CREATE TABLE camera_events (
  event_id STRING, camera_id STRING, event_type STRING, event_ts TIMESTAMP_LTZ(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '20' SECOND
) WITH ('connector'='kafka', 'topic'='camera.events.v1', 'properties.bootstrap.servers'='kafka:9092',
  'properties.group.id'='camera-health', 'scan.startup.mode'='earliest-offset',
  'format'='json', 'json.timestamp-format.standard'='ISO-8601');

-- Each camera's usual count in the last hour, worked out beforehand from the 8 Fridays before
CREATE TABLE camera_usual (camera_id STRING, slot INT, usual DOUBLE, days_seen INT)
WITH ('connector'='filesystem', 'path'='file:///data/cameras/nola/usual.csv', 'format'='csv');

CREATE TABLE camera_5min (
  camera_id STRING, window_start TIMESTAMP(3), violations BIGINT,
  PRIMARY KEY (camera_id, window_start) NOT ENFORCED
) WITH ('connector'='upsert-kafka', 'topic'='camera.5min.v1', 'properties.bootstrap.servers'='kafka:9092',
  'key.format'='json', 'value.format'='json');

CREATE TABLE camera_now (
  camera_id STRING, as_of TIMESTAMP(3), last_seen TIMESTAMP_LTZ(3), hour_count BIGINT, usual DOUBLE, status STRING,
  PRIMARY KEY (camera_id) NOT ENFORCED
) WITH ('connector'='upsert-kafka', 'topic'='camera.now.v1', 'properties.bootstrap.servers'='kafka:9092',
  'key.format'='json', 'value.format'='json');

EXECUTE STATEMENT SET BEGIN
-- 1. Tickets per camera per five minutes. DISTINCT event_id: a ticket sent twice counts once.
INSERT INTO camera_5min
SELECT camera_id, window_start, COUNT(DISTINCT event_id) FILTER (WHERE event_type = 'violation')
FROM TUMBLE(TABLE camera_events, DESCRIPTOR(event_ts), INTERVAL '5' MINUTES)
GROUP BY camera_id, window_start, window_end;

-- 2. Status right now. Every minute, look back over the last hour.
--    Nothing at all for 3 minutes, not even a heartbeat, means offline.
INSERT INTO camera_now
SELECT m.camera_id, m.window_end, m.last_seen, m.hour_count, u.usual,
       CASE WHEN TIMESTAMPDIFF(SECOND, CAST(m.last_seen AS TIMESTAMP(3)), m.window_end) >= 180 THEN 'offline'
            WHEN u.days_seen < 6 THEN 'new'
            WHEN u.usual < 5 AND m.hour_count < 20 THEN 'too few'
            WHEN m.hour_count = 0 THEN 'silent'
            WHEN m.hour_count >= 20 AND m.hour_count >= 2 * u.usual THEN 'spike'
            ELSE 'normal' END
FROM (
  SELECT camera_id, window_end, MAX(event_ts) AS last_seen,
         COUNT(DISTINCT event_id) FILTER (WHERE event_type = 'violation') AS hour_count,
         LEAST(96, CAST(TIMESTAMPDIFF(MINUTE, TIMESTAMP '2019-03-01 00:00:00', window_end) AS INT) / 15) AS slot
  FROM HOP(TABLE camera_events, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE, INTERVAL '60' MINUTES)
  GROUP BY camera_id, window_start, window_end
) m JOIN camera_usual u ON u.camera_id = m.camera_id AND u.slot = m.slot;
END;
