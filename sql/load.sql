-- Copy each file into its own raw table. One transaction, so a rerun either
-- replaces everything or changes nothing.
\set ON_ERROR_STOP on
SET timezone = 'UTC';
BEGIN;
CREATE SCHEMA IF NOT EXISTS own;
DROP TABLE IF EXISTS own.speed_cams, own.red_cams, own.sf_cams, own.act_cams, own.act_places, own.areas_in, own.areas, own.source_totals;

CREATE TABLE own.speed_cams (camera_id text, address text, violation_date timestamptz,
  violations float8, latitude float8, longitude float8);
COPY own.speed_cams FROM '/data/cameras/chi_speed.csv' (FORMAT csv, HEADER);

CREATE TABLE own.red_cams (camera_id text, intersection text, address text, violation_date timestamptz,
  violations float8, latitude float8, longitude float8);
COPY own.red_cams FROM '/data/cameras/chi_red_1.csv' (FORMAT csv, HEADER);
COPY own.red_cams FROM '/data/cameras/chi_red_2.csv' (FORMAT csv, HEADER);
COPY own.red_cams FROM '/data/cameras/chi_red_3.csv' (FORMAT csv, HEADER);
COPY own.red_cams FROM '/data/cameras/chi_red_4.csv' (FORMAT csv, HEADER);

CREATE TABLE own.sf_cams (site_id text, location text, date timestamptz, issued_citations float8,
  issued_warnings float8, latitude float8, longitude float8, analysis_neighborhood text);
COPY own.sf_cams FROM '/data/cameras/sf.csv' (FORMAT csv, HEADER);

CREATE TABLE own.act_cams (offence_date timestamptz, camera_location text, infringement_type text, violations float8);
COPY own.act_cams FROM '/data/cameras/act.csv' (FORMAT csv, HEADER);
CREATE TABLE own.act_places (camera_type text, camera_location_code text, location_description text,
  latitude float8, longitude float8, decommissioned_camera_date text);
COPY own.act_places FROM '/data/cameras/act_places.csv' (FORMAT csv, HEADER);

CREATE TABLE own.areas_in (area_id int, area text, wkt text);
COPY own.areas_in FROM '/data/cameras/chicago_areas.csv' (FORMAT csv, HEADER);
CREATE TABLE own.areas AS SELECT area_id, area, ST_GeomFromText(wkt, 4326) AS geom FROM own.areas_in;
CREATE INDEX ON own.areas USING gist (geom);

-- What each publisher said it held at download time
CREATE TABLE own.source_totals (t text, n bigint, total float8);
COPY own.source_totals FROM '/data/cameras/src_speed.csv' (FORMAT csv, HEADER);
COPY own.source_totals FROM '/data/cameras/src_red.csv' (FORMAT csv, HEADER);
COPY own.source_totals FROM '/data/cameras/src_sf.csv' (FORMAT csv, HEADER);
COPY own.source_totals FROM '/data/cameras/src_act.csv' (FORMAT csv, HEADER);
COMMIT;
ANALYZE own.speed_cams; ANALYZE own.red_cams; ANALYZE own.sf_cams; ANALYZE own.act_cams;
