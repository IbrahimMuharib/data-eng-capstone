"""One day of camera data at a time:  copy_day -> clean_day -> check_day -> save_day"""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.timetables.interval import CronDataIntervalTimetable

SOURCE = "own.camera_days"
# The last day that every source covers: San Francisco ends on 30 September 2026
FIRST_DAY, LAST_DAY = "2014-07-01", "2026-09-30"

# Which rows stay
KEEP = """
camera_id IS NOT NULL AND violations >= 0
"""

# Which rows must never reach the table. One of these stops the run.
BAD = """
camera_id IS NULL OR violations IS NULL OR violations < 0
"""

TABLE = "capstone.camera_daily"
ANSWER = """
WITH today AS (
  SELECT max(run_day) AS day FROM rows_today
),
history AS (
  SELECT s.camera_id, s.source, s.city, s.camera_type, s.address,
         (s.violation_date AT TIME ZONE 'UTC')::date AS day, s.violations
  FROM own.camera_days s, today t
  WHERE s.camera_id IS NOT NULL AND s.violations >= 0
    AND s.violation_date >= (t.day - 56)::timestamp AT TIME ZONE 'UTC'
    AND s.violation_date <  t.day::timestamp AT TIME ZONE 'UTC'
),
cameras AS (
  SELECT camera_id, max(source) AS source, max(city) AS city,
         max(camera_type) AS camera_type, max(address) AS address
  FROM (SELECT camera_id, source, city, camera_type, address FROM history
        UNION ALL
        SELECT camera_id, source, city, camera_type, address FROM rows_today) x
  GROUP BY camera_id
),
usual AS (
  SELECT c.camera_id, count(*) FILTER (WHERE h.violations > 0) AS days_seen,
         percentile_cont(0.5) WITHIN GROUP (ORDER BY coalesce(h.violations, 0)) AS usual
  FROM cameras c
  CROSS JOIN today t
  CROSS JOIN generate_series(1, 8) AS w
  LEFT JOIN history h ON h.camera_id = c.camera_id AND h.day = t.day - 7 * w
  GROUP BY c.camera_id
),
schedule AS (
  SELECT c.camera_id,
         CASE WHEN bool_or(extract(isodow FROM h.day) > 5 AND h.violations > 0)
              THEN 'every day' ELSE 'weekdays' END AS schedule
  FROM cameras c LEFT JOIN history h USING (camera_id)
  GROUP BY c.camera_id
),
now AS (
  SELECT camera_id, max(violations) AS violations FROM rows_today GROUP BY camera_id
)
SELECT c.camera_id, c.source, c.city, c.camera_type, c.address, a.area, s.schedule,
       CASE WHEN u.days_seen < 6 THEN 'new'
            WHEN u.usual < 5 AND coalesce(n.violations, 0) < 20 THEN 'too few'
            WHEN coalesce(n.violations, 0) = 0 THEN 'silent'
            WHEN n.violations >= 20 AND n.violations >= 2 * u.usual THEN 'spike'
            ELSE 'normal' END AS status,
       u.days_seen, coalesce(n.violations, 0) AS violations, u.usual,
       abs(coalesce(n.violations, 0) - u.usual) AS gap
FROM cameras c
JOIN usual u USING (camera_id)
JOIN schedule s USING (camera_id)
LEFT JOIN now n USING (camera_id)
LEFT JOIN own.camera_area a USING (camera_id)
"""
RAW, CLEAN = "capstone.camera_days_raw", "capstone.camera_days_clean"


def run(*steps):
    """All the steps in one transaction: every one happens, or none does. Gives back the last step's rows."""
    db = PostgresHook(postgres_conn_id="cameras").get_conn()
    try:
        with db, db.cursor() as cur:
            for sql in steps:
                cur.execute(sql)
            return cur.fetchall() if cur.description else cur.rowcount
    finally:
        db.close()


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.parse(FIRST_DAY, tz="UTC"),
    end_date=pendulum.parse(LAST_DAY, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": pendulum.duration(seconds=5)},
)
def capstone_daily():
    @task
    def copy_day(data_interval_start=None):
        day = data_interval_start.to_date_string()
        n = run(
            "CREATE SCHEMA IF NOT EXISTS capstone",
            f"CREATE TABLE IF NOT EXISTS {RAW} AS SELECT DATE '{day}' AS run_day, s.* FROM {SOURCE} s WITH NO DATA",
            f"CREATE TABLE IF NOT EXISTS {CLEAN} (LIKE {RAW})",
            f"DELETE FROM {RAW} WHERE run_day = '{day}'",
            f"""INSERT INTO {RAW} SELECT DATE '{day}', s.* FROM {SOURCE} s
                WHERE violation_date >= '{day} 00:00+00' AND violation_date < timestamptz '{day} 00:00+00' + interval '1 day'""",
        )
        if n == 0:
            raise AirflowSkipException(f"No rows for {day}")
        print(f"{day}: copied {n} rows")
        return day

    @task
    def clean_day(day):
        n = run(
            f"DELETE FROM {CLEAN} WHERE run_day = '{day}'",
            f"INSERT INTO {CLEAN} SELECT * FROM {RAW} WHERE run_day = '{day}' AND ({KEEP})",
        )
        print(f"{day}: kept {n} rows")
        return day

    @task
    def check_day(day):
        ((rows, bad),) = run(f"SELECT count(*), count(*) FILTER (WHERE {BAD}) FROM {CLEAN} WHERE run_day = '{day}'")
        if rows == 0 or bad:
            why = f"{bad} bad rows" if bad else "no rows left"
            raise AirflowFailException(f"CHECK FAILED for {day}: {why}. {TABLE} was not touched.")
        print(f"{day}: check passed on {rows} rows")
        return day

    @task
    def save_day(day):
        rows = f"SELECT DATE '{day}' AS day, a.* FROM ({ANSWER}) a"
        n = run(
            f"CREATE TEMP TABLE rows_today ON COMMIT DROP AS SELECT * FROM {CLEAN} WHERE run_day = '{day}'",
            f"CREATE TABLE IF NOT EXISTS {TABLE} AS {rows} WITH NO DATA",
            f"DELETE FROM {TABLE} WHERE day = '{day}'",
            f"INSERT INTO {TABLE} {rows}",
        )
        print(f"{day}: saved {n} rows")

    save_day(check_day(clean_day(copy_day())))


capstone_daily()
