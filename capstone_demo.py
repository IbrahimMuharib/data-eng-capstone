import marimo

__generated_with = "0.25.1"
app = marimo.App(width="medium", app_title="Camera health")


@app.cell(hide_code=True)
def _():
    import json
    import os
    import re
    import time
    import urllib.request
    from pathlib import Path

    import altair as alt
    import marimo as mo
    import pandas as pd
    import psycopg

    alt.data_transformers.disable_max_rows()
    APP = Path("/app")
    PIPE = APP / "dags/capstone_daily.py"
    GOOD_KEEP = "camera_id IS NOT NULL AND violations >= 0"
    PROOF_DAY = "2024-08-27"
    OWNER = "Khalid Alotaibi"  # the name of one person in the group

    def ask(sql, *args, db="rides"):
        """Run one query and give back a table."""
        with psycopg.connect(f"host=postgres dbname={db} user=de password=de") as c:
            cur = c.execute(sql, args or None)
            t = pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])
        for k in t.columns:
            if t[k].map(lambda v: hasattr(v, "as_tuple")).any():
                t[k] = t[k].astype(float)
        return t

    def api(path, body=None, timeout=5):
        """Talk to Airflow the same way its web page does."""
        base = "http://airflow:8080"
        token = json.load(urllib.request.urlopen(base + "/auth/token", timeout=timeout))["access_token"]
        req = urllib.request.Request(
            base + path, json.dumps(body).encode() if body else None,
            {"Authorization": f"Bearer {token}", "Content-Type": "application/json", "Accept": "application/json"},
        )
        return json.load(urllib.request.urlopen(req, timeout=timeout))

    def fingerprint():
        """The number of rows, and one short code made from every value in the table."""
        r = ask("SELECT count(*) AS n, md5(string_agg(md5(t::text), '' ORDER BY day, camera_id)) AS code FROM capstone.camera_daily t")
        return int(r.n[0]), r.code[0]

    def run_day(day):
        """Ask Airflow to run one day again, wait, and return {task: state}."""
        t0 = ask("SELECT now() AS t", db="airflow").t[0]
        body = {"dag_id": "capstone_daily", "from_date": f"{day}T00:00:00Z", "to_date": f"{day}T00:00:00Z", "reprocess_behavior": "completed"}
        for attempt in range(12):
            try:
                api("/api/v2/backfills", body, 15)
                break
            except urllib.error.HTTPError as err:
                if err.code != 409 or attempt == 11:  # 409: another backfill is still finishing
                    raise RuntimeError(f"Airflow said {err.code}: {err.read().decode()[:200]}") from None
                time.sleep(3)
        for _ in range(90):
            time.sleep(1)
            run = ask("SELECT run_id, state FROM dag_run WHERE dag_id = 'capstone_daily' AND start_date > %s "
                      "AND state IN ('success', 'failed')", t0, db="airflow")
            if len(run):
                t = ask("SELECT task_id, state FROM task_instance WHERE dag_id = 'capstone_daily' AND run_id = %s", run.run_id[0], db="airflow")
                return dict(zip(t.task_id, t.state)), run.run_id[0]
        raise RuntimeError("Airflow did not finish in 90 seconds. Look at Airflow")

    def box(text, kind):
        """A coloured message: success, warn, danger or info."""
        return mo.callout(mo.md(text), kind=kind)

    def tasks(states):
        """The four tasks as boxes, in order."""
        look = {"success": ("#0aac23", "✓ success"), "failed": ("#dc3c3d", "✗ failed"), "upstream_failed": ("#8a8a86", "never ran")}
        box = "<span style='border:2px solid {c};border-radius:6px;padding:8px 14px'><b>{t}</b><br>{s}</span>"
        order = ["copy_day", "clean_day", "check_day", "save_day"]
        return mo.Html("<div style='display:flex;flex-wrap:wrap;gap:10px;align-items:center'>" + "<span>→</span>".join(box.format(t=t, c=look.get(states.get(t), ("#8a8a86", ""))[0],
                                            s=look.get(states.get(t), ("", str(states.get(t))))[1]) for t in order) + "</div>")

    return APP, GOOD_KEEP, OWNER, PIPE, PROOF_DAY, alt, api, ask, box, fingerprint, json, mo, os, pd, re, run_day, tasks, urllib


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Camera health
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · The scenario

    Every morning, the manager of a traffic camera team decides which cameras to check first.
    A dead camera sends no error. It only stops sending rows, so nobody notices.
    The manager wants to know which cameras went quiet, and if it is one camera, an area or a whole city.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2 · The question

    ### Which traffic cameras went quiet or spiked each day, compared with their own usual day?

    **Too wide:** How can cities make their traffic cameras better?
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3 · The data we read

    | Table | One row is | Columns we need |
    |:---|:---|:---|
    | `own.camera_days` | one camera on one day | `camera_id`, `source`, `city`, `camera_type`, `address`, `violation_date`, `violations` |
    | `own.camera_area` | one camera | `camera_id`, `area` |

    `own.camera_days` is built from four public sources:
    """)
    return


@app.cell(hide_code=True)
def _(ask, mo):
    _n = ask("SELECT count(DISTINCT camera_id) AS cams, count(*) AS n, count(DISTINCT source) AS s, count(DISTINCT city) AS c FROM own.camera_days")
    mo.vstack([
        mo.hstack([
            mo.stat(f"{_n.cams[0]:,}", label="cameras"),
            mo.stat(f"{_n.n[0] / 1e6:.2f} million", label="camera-days"),
            mo.stat(str(_n.s[0]), label="sources"),
            mo.stat(str(_n.c[0]), label="cities"),
        ], justify="start", gap=2),
    ])
    return


@app.cell(hide_code=True)
def _(APP, ask, mo, re):
    _sql = (APP / "sql/transform.sql").read_text()
    _union = _sql[_sql.index("WITH shaped"):_sql.index("SELECT source, city")].strip()
    _one = ask("""SELECT source, city, camera_type, camera_id, address, violation_date::date::text AS day, violations
                  FROM (SELECT *, row_number() OVER (PARTITION BY source ORDER BY violation_date DESC, camera_id) AS k
                        FROM own.camera_days WHERE violation_date < '2026-05-14' AND violation_date >= '2026-05-06' AND violations > 0) x WHERE k <= 2""")
    _totals = ask("""SELECT p.t AS "raw table", d.cameras, d.days AS "camera-days", p.total AS "city's own total", d.total AS "our total",
                            CASE WHEN p.total = d.total THEN '✓ same' ELSE '✗ different' END AS check
                     FROM own.source_totals p
                     JOIN (SELECT source, count(DISTINCT camera_id) AS cameras, count(*) AS days, sum(violations) AS total FROM own.camera_days GROUP BY 1) d
                       ON d.source = CASE p.t WHEN 'speed_cams' THEN 'chi_speed' WHEN 'red_cams' THEN 'chi_red' WHEN 'sf_cams' THEN 'sf_speed' ELSE 'act_fixed' END
                     ORDER BY 3 DESC""")
    _raw = {
        "Chicago speed": ask("SELECT camera_id, address, violation_date::date::text AS violation_date, violations FROM own.speed_cams LIMIT 4"),
        "Chicago red light": ask("SELECT camera_id, intersection, violation_date::date::text AS violation_date, violations FROM own.red_cams LIMIT 4"),
        "San Francisco": ask("SELECT site_id, location, date::date::text AS date, issued_citations, issued_warnings FROM own.sf_cams WHERE issued_warnings > 0 LIMIT 4"),
        "Canberra": ask("SELECT offence_date::date::text AS offence_date, camera_location, infringement_type, violations FROM own.act_cams LIMIT 4"),
    }
    mo.vstack([
        mo.ui.tabs({
            "The result": mo.ui.table(_one, selection=None),
            **{k + " (raw)": mo.ui.table(v, selection=None) for k, v in _raw.items()},
            "The SQL": mo.md(f"```sql\n{_union}\n```"),
        }),
        mo.md("**Do our totals match what the cities publish?**"),
        mo.ui.table(_totals, selection=None),
    ])
    return


@app.cell(hide_code=True)
def _(PROOF_DAY, ask, mo):
    _r = ask("""SELECT count(*) FILTER (WHERE violation_date = %s::timestamp AT TIME ZONE 'UTC') AS day_rows,
                       count(*) FILTER (WHERE violation_date = %s::timestamp AT TIME ZONE 'UTC' AND camera_id IS NULL) AS day_bad,
                       count(*) AS n, count(*) FILTER (WHERE camera_id IS NULL) AS bad FROM own.camera_days""", PROOF_DAY, PROOF_DAY).iloc[0]
    _card = "<div style='flex:1 1 240px;border-left:5px solid {c};background:{c}1f;border-radius:6px;padding:10px 14px'><b>{t}</b><br>{s}</div>"
    mo.vstack([
        mo.md(f"""
## 4 · The rows we trust

On 27 August 2024, **{_r.day_bad:,}** of the {_r.day_rows:,} rows has no camera ID. In all the data, {_r.bad:,} of {_r.n:,} rows have none.
We cannot compare a camera with its own past if we don't know which camera it is, so we leave these rows out.
"""),
        mo.Html("<div style='display:flex;flex-wrap:wrap;gap:12px'>"
                + _card.format(c="#0aac23", t="Keep", s="rows with a camera ID and a count of 0 or more")
                + _card.format(c="#dc3c3d", t="Stop the run if", s="a row with no camera ID, or with a missing or negative count, is still there")
                + "</div>"),
    ])
    return


@app.cell(hide_code=True)
def _(ask, mo):
    _t = ask("""SELECT day::text AS day, address, city, violations, usual, status FROM capstone.camera_daily
                WHERE day = '2026-05-13' AND camera_id IN ('sf_speed:MTAF037', 'chi_speed:CHI213', 'chi_speed:CHI243') ORDER BY gap DESC""")
    mo.vstack([
        mo.md("""
## 5 · The table we make

`capstone.camera_daily`: one row is **one camera on one day**
"""),
        mo.ui.table(_t, selection=None),
        mo.md("""
Bryant Street is the one to check: it usually counts 531, and that day it counted 0.

Usual = the middle value of the last 8 same weekdays

**The whole table for one city and one day:**
"""),
    ])
    return


@app.cell(hide_code=True)
def _(ask, mo):
    _days = ask("SELECT DISTINCT day::text AS day FROM capstone.camera_daily ORDER BY 1").day.tolist()
    city_dd = mo.ui.dropdown(["San Francisco", "Chicago", "Canberra"], value="San Francisco", label="City")
    day_dd = mo.ui.dropdown(_days, value="2026-05-13" if "2026-05-13" in _days else _days[-1], label="Day")
    mo.hstack([city_dd, day_dd], justify="start")
    return city_dd, day_dd


@app.cell(hide_code=True)
def _(ask, json):
    # Where each camera stands, and the outlines for the map. Read once.
    places = ask("SELECT camera_id, max(latitude) AS lat, max(longitude) AS lon FROM own.camera_days WHERE camera_id IS NOT NULL GROUP BY 1")
    _shape = ask("SELECT area, ST_AsGeoJSON(ST_Multi(ST_Simplify(geom, 0.0005)), 5) AS g FROM own.areas")
    _rings = {"Chicago": [r for g in _shape.g for p in json.loads(g)["coordinates"] for r in p]}
    try:
        _sf = json.load(open("/data/cameras/nola/sf_areas.json"))
        _g = ask("SELECT ST_AsGeoJSON(ST_Multi(ST_Simplify(ST_GeomFromGeoJSON(x::text), 0.0003)), 5) AS g FROM jsonb_array_elements(%s::jsonb) x",
                 json.dumps([n["the_geom"] for n in _sf])).g
        _rings["San Francisco"] = [r for g in _g for p in json.loads(g)["coordinates"] for r in p]
    except FileNotFoundError:
        pass
    outlines = {c: [{"lon": x, "lat": y, "ring": i, "step": k} for i, r in enumerate(l) for k, (x, y) in enumerate(r)] for c, l in _rings.items()}
    return outlines, places


@app.cell(hide_code=True)
def _(APP, box, alt, ask, city_dd, day_dd, mo, outlines, pd, places):
    import math

    _rows = ask("""SELECT camera_id, address, area, camera_type, schedule, status, violations AS today, usual, gap
                   FROM capstone.camera_daily WHERE city = %s AND day = %s ORDER BY gap DESC, camera_id""", city_dd.value, day_dd.value)
    mo.stop(_rows.empty, box(f"{city_dd.value} has no records for {day_dd.value} yet. Choose a day in May 2026.", "info"))
    _order = ["silent", "spike", "normal", "too few", "new"]
    _colour = alt.Scale(domain=_order, range=["#f18a59", "#fbb315", "#0aac23", "#a3a3a0", "#a3a3a0"])
    _shape = alt.Scale(domain=_order, range=["diamond", "triangle-up", "circle", "circle", "square"])
    _pts = _rows.merge(places, on="camera_id").dropna(subset=["lat"])
    # Two cameras often share a pole, one for each direction: draw them side by side
    _same = _pts.groupby([(_pts.lat * 500).round(), (_pts.lon * 500).round()]).cumcount()
    _pts["lon"] += _same * (_pts.lon.max() - _pts.lon.min()) * .022
    _pts["size"] = _pts.status.map(lambda s: 130 if s in ("silent", "spike") else 60 if s == "normal" else 22)
    _pts["z"] = _pts.status.map(_order.index)
    _pts = _pts.sort_values("z", ascending=False)
    _line = pd.DataFrame(outlines.get(city_dd.value, []))
    _all = pd.concat([_pts[["lon", "lat"]]] + ([_line[["lon", "lat"]]] if city_dd.value == "Chicago" else []))
    _x0, _x1, _y0, _y1 = _all.lon.min(), _all.lon.max(), _all.lat.min(), _all.lat.max()
    _px, _py = (_x1 - _x0) * .04, (_y1 - _y0) * .04
    _x = alt.X("lon:Q", scale=alt.Scale(domain=[_x0 - _px, _x1 + _px], nice=False), axis=None)
    _y = alt.Y("lat:Q", scale=alt.Scale(domain=[_y0 - _py, _y1 + _py], nice=False), axis=None)
    _layers = []
    if len(_line):
        _layers.append(alt.Chart(_line).mark_line(color="#a9a9a4", strokeWidth=0.8, clip=True).encode(x=_x, y=_y, detail="ring:N", order="step:Q"))
    _layers.append(alt.Chart(_pts).mark_point(filled=True, opacity=1).encode(
        x=_x, y=_y, size=alt.Size("size:Q", scale=None, legend=None),
        color=alt.Color("status:N", scale=_colour, legend=alt.Legend(title=None, orient="top")),
        shape=alt.Shape("status:N", scale=_shape, legend=alt.Legend(title=None, orient="top")),
        tooltip=["address", "area", "status", "today", "usual"]))
    _k = math.cos(math.radians(_y0))
    _w = 420 if city_dd.value == "Chicago" else 540
    _h = min(560, int(_w * (_y1 - _y0) / ((_x1 - _x0) * _k)))
    _map = alt.layer(*_layers).properties(width=_w, height=_h).configure_view(stroke=None)

    _alerts_sql = (APP / "sql/alerts.sql").read_text().strip().rstrip(";")
    _src = {"San Francisco": ("sf_speed",), "Chicago": ("chi_speed", "chi_red"), "Canberra": ("act_fixed",)}[city_dd.value]
    _name = {"sf_speed": "San Francisco cameras", "chi_speed": "Chicago speed cameras", "chi_red": "Chicago red-light cameras", "act_fixed": "Canberra cameras"}
    _alerts = ask(f"SELECT * FROM ({_alerts_sql}) a WHERE day = %s AND source = ANY(%s)", day_dd.value, list(_src))
    _title = {"citywide": "Citywide: check the source.", "probably schools closed": "Probably schools closed: no alert."}
    _lines = [f"- **{_title.get(a.reading, f'Area quiet: {a.place}.')}** {_name[a.source]}: {a.silent} of {a.judged} silent" for a in _alerts.itertuples()]
    _silent = int((_rows.status == "silent").sum())
    if not _lines:
        _lines = ["- Only single cameras. Check them one by one." if _silent else "- Nothing is silent today."]
    _count = " · ".join(f"{s} **{int((_rows.status == s).sum())}**" for s in _order)
    _off = _rows[_rows.status.isin(["silent", "spike"])].head(10).copy()
    _off["camera"] = _off.address.fillna(_off.camera_id)
    _bars = (alt.Chart(_off).mark_bar(cornerRadiusEnd=4, size=14).encode(
        x=alt.X("gap:Q", title="how far from its usual day (violations)"), y=alt.Y("camera:N", sort="-x", title=None),
        color=alt.Color("status:N", scale=_colour, legend=alt.Legend(title=None, orient="top")),
        tooltip=["camera", "status", "today", "usual"]).properties(width=480)) if len(_off) else mo.md("*No silent or spiking cameras.*")
    _lost = len(_rows) - len(_pts)
    mo.vstack([
        mo.md(_count),
        _map,
        mo.md(f"*{_lost} camera(s) have no known place, so they are only in the table.*") if _lost else mo.md(""),
        mo.md("**How wide is the silence?**\n\n" + "\n".join(_lines)),
        mo.md("**The ten furthest from their usual day**"),
        _bars,
        mo.accordion({"All cameras, as a table": mo.ui.table(_rows, selection=None)}),
    ])
    return


@app.cell(hide_code=True)
def _(OWNER, mo):
    mo.md(f"""
## 6 · The owner

**{OWNER or "(write the owner's name)"}** fixes the table when a run fails, and must agree before anyone changes its columns.
""")
    return


@app.cell(hide_code=True)
def _(mo):
    _box = ("<div style='flex:1 1 130px;border:1.5px solid {c};background:{c}1a;border-radius:6px;padding:10px;text-align:center;font-size:14px;line-height:1.4'>"
            "{t}<br><code>{k}</code><br><small>part {p}</small></div>")
    _steps = [
        ("copy one day of <b>camera_days</b>", "&nbsp;", 3, "#257de0"),
        ("leave out rows with no camera ID", "KEEP", 4, "#257de0"),
        ("stop if a bad row is still there", "BAD", 4, "#dc3c3d"),
        ("save <b>camera_daily</b>", "ANSWER", 5, "#0aac23"),
        ("a map and a chart for the manager", "&nbsp;", 2, "#257de0"),
    ]
    mo.vstack([
        mo.md("## How the design becomes our pipeline"),
        mo.Html("<div style='display:flex;flex-wrap:wrap;gap:6px'>" + "<div style='align-self:center'>→</div>".join(
            _box.format(t=t, k=k, p=p, c=c) for t, k, p, c in _steps) + "</div>"),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    def _row(title, steps):
        _box = ("<div style='flex:1 1 120px;border:1.5px solid {c};border-radius:6px;padding:8px 10px;font-size:13px;line-height:1.35'>"
                "<b style='font-size:14px'>{t}</b><br>{s}</div>")
        _boxes = "<div style='align-self:center'>→</div>".join(_box.format(t=t, s=s, c=c) for t, s, c in steps)
        return f"<div style='margin:14px 0 4px;font-weight:600'>{title}</div><div style='display:flex;flex-wrap:wrap;gap:6px'>{_boxes}</div>"

    _g, _b, _r = "#8a8a86", "#257de0", "#dc3c3d"
    mo.vstack([mo.md("**The same pipeline in detail**"), mo.Html(
        _row("Once: load and transform", [
            ("Open files", "Chicago speed, Chicago red light, San Francisco, Canberra", _g),
            ("4 raw tables", "copied as they are, one table for each file", _g),
            ("Transform", "one shape for every city, one row per camera per day", _b),
            ("own.camera_days", "all cameras, all days", _g),
            ("own.camera_area", "each camera matched to its area on the map", _g),
        ])
        + _row("Every day: Airflow runs four tasks", [
            ("1 copy_day", "takes one day", _b),
            ("2 clean_day", "keeps the good rows", _b),
            ("3 check_day", "one bad row stops the run here", _r),
            ("4 save_day", "gives each camera a status and replaces that day", _b),
            ("capstone.camera_daily", "the answer: map and alerts read this", _g),
        ])
        + _row("Live: the same question, every minute", [
            ("Tickets + heartbeats", "real tickets, simulated heartbeats", _g),
            ("Kafka", "keeps the messages, in order for each camera", _b),
            ("Flink", "looks back over the last hour, and notices 3 silent minutes", _b),
            ("camera.now.v1", "the latest status of each camera", _g),
            ("Live map", "red when a camera goes offline", _g),
        ])
    )])
    return


@app.cell(hide_code=True)
def _(ask, mo):
    _days = ask("SELECT DISTINCT day::text AS day FROM capstone.camera_daily ORDER BY 1").day.tolist()
    walk_dd = mo.ui.dropdown(_days, value="2024-08-27" if "2024-08-27" in _days else _days[0], label="**Follow one day through the four tasks:**")
    walk_dd
    return (walk_dd,)


@app.cell(hide_code=True)
def _(PIPE, ask, box, mo, re, walk_dd):
    _d = walk_dd.value
    _t = PIPE.read_text()
    _block = lambda name: re.search(rf'^{name} = """\n(.*?)\n"""', _t, re.S | re.M).group(1).strip()
    _keep, _bad = _block("KEEP"), _block("BAD")
    _n = ask(f"""SELECT (SELECT count(*) FROM own.camera_days
                         WHERE violation_date >= '{_d} 00:00+00' AND violation_date < timestamptz '{_d} 00:00+00' + interval '1 day') AS source,
                        (SELECT count(*) FROM capstone.camera_days_raw WHERE run_day = %s) AS raw,
                        (SELECT count(*) FROM capstone.camera_days_clean WHERE run_day = %s) AS clean,
                        (SELECT count(*) FROM capstone.camera_days_clean WHERE run_day = %s AND ({_bad})) AS bad,
                        (SELECT count(*) FROM capstone.camera_daily WHERE day = %s) AS saved,
                        (SELECT count(*) FROM capstone.camera_daily WHERE day = %s AND camera_id NOT IN
                          (SELECT camera_id FROM capstone.camera_days_clean WHERE run_day = %s AND camera_id IS NOT NULL)) AS missing""",
             _d, _d, _d, _d, _d, _d).iloc[0]
    _time = ask("""SELECT task_id, round(duration::numeric, 1) AS s FROM task_instance WHERE dag_id = 'capstone_daily' AND run_id =
                   (SELECT run_id FROM dag_run WHERE dag_id = 'capstone_daily' AND (logical_date AT TIME ZONE 'UTC')::date = %s ORDER BY start_date DESC LIMIT 1)""",
                _d, db="airflow").set_index("task_id").s.to_dict()
    _s = lambda k: f"{_time[k]:.1f} s" if _time.get(k) == _time.get(k) and _time.get(k) is not None else "–"
    _saved = (f"did not run, so the {_n.saved:,} good rows stayed | –" if _n.bad else
              f"{_n.clean:,} + {_n.missing:,} cameras that sent nothing = **{_n.saved:,}** | {_s('save_day')}")
    _left = ask(f"""SELECT source, coalesce(camera_id, '(empty)') AS camera_id, address, violation_date::date::text AS day, violations
                    FROM capstone.camera_days_raw WHERE run_day = %s AND ({_keep}) IS NOT TRUE""", _d)
    _status = ask("SELECT status, count(*) AS n FROM capstone.camera_daily WHERE day = %s GROUP BY 1 ORDER BY 2 DESC", _d)
    mo.vstack([
        mo.md(f"""
| Task | Reads | Writes | Rows | Time |
|:---|:---|:---|:---|:---|
| **1 copy_day** | `own.camera_days` | `capstone.camera_days_raw` | {_n.source:,} → **{_n.raw:,}** | {_s("copy_day")} |
| **2 clean_day** | `capstone.camera_days_raw` | `capstone.camera_days_clean` | {_n.raw:,} → **{_n.clean:,}** ({_n.raw - _n.clean:,} left out) | {_s("clean_day")} |
| **3 check_day** | `capstone.camera_days_clean` | nothing | **{_n.bad:,}** bad rows | {_s("check_day")} |
| **4 save_day** | clean rows, the last 8 weeks, `own.camera_area` | `capstone.camera_daily` | {_saved} |
"""),
        box("This day was last run by **Proof 2**, with the cleaning off. Press **Proof 1** below, then reload the page.", "warn") if _n.bad else mo.md(""),
        mo.md("**Rows with a problem**" if _n.bad else "**Rows left out by clean_day**") if len(_left) else mo.md("*clean_day left out no rows on this day.*"),
        mo.ui.table(_left, selection=None) if len(_left) else mo.md(""),
        mo.md("**Statuses given by save_day:** " + " · ".join(f"{a} **{b}**" for a, b in zip(_status.status, _status.n))),
        mo.md("**The code of each task**"),
        mo.accordion({
            "1 copy_day: take one day, replacing any earlier copy": mo.md(f"""```sql
DELETE FROM capstone.camera_days_raw WHERE run_day = '{_d}';
INSERT INTO capstone.camera_days_raw
SELECT DATE '{_d}', s.* FROM own.camera_days s
WHERE violation_date >= '{_d} 00:00+00' AND violation_date < timestamptz '{_d} 00:00+00' + interval '1 day';
```"""),
            "2 clean_day: keep the rows that match KEEP": mo.md(f"""```sql
DELETE FROM capstone.camera_days_clean WHERE run_day = '{_d}';
INSERT INTO capstone.camera_days_clean
SELECT * FROM capstone.camera_days_raw WHERE run_day = '{_d}' AND ({_keep});
```"""),
            "3 check_day: stop if any row matches BAD": mo.md(f"""```sql
SELECT count(*), count(*) FILTER (WHERE {_bad})
FROM capstone.camera_days_clean WHERE run_day = '{_d}';
-- no rows, or 1 bad row or more: the run fails, and save_day never starts
```"""),
            "4 save_day: replace the day, in one transaction": mo.md(f"""```sql
BEGIN;
DELETE FROM capstone.camera_daily WHERE day = '{_d}';
INSERT INTO capstone.camera_daily SELECT DATE '{_d}' AS day, answer.* FROM ( ... ) AS answer;
COMMIT;
```"""),
            "The answer inside save_day: usual, schedule and status": mo.md(f"```sql\n{_block('ANSWER')}\n```"),
        }),
    ])
    return


@app.cell(hide_code=True)
def _(ask, mo):
    _runs = ask("""SELECT DISTINCT ON (logical_date) (logical_date AT TIME ZONE 'UTC')::date::text AS day, state
                   FROM dag_run WHERE dag_id = 'capstone_daily' ORDER BY logical_date, start_date DESC""", db="airflow")
    _have = ask("SELECT day::text AS day, count(*) AS n FROM capstone.camera_daily GROUP BY 1 ORDER BY 1")
    _state = dict(zip(_runs.day, _runs.state))
    _cells = "".join(
        f"<span title='{d}: {n} cameras' style='display:inline-block;margin:2px;padding:4px 7px;border-radius:4px;color:#fff;"
        f"background:{'#008a17' if _state.get(d) == 'success' else '#c42f30'}'>{'✓' if _state.get(d) == 'success' else '✗'} {d[8:]}/{d[5:7]}/{d[2:4]}</span>"
        for d, n in zip(_have.day, _have.n)
    )
    mo.vstack([
        mo.md(f"**All the days: {len(_have)} days, {_have.n.sum():,} rows.** The last Airflow run of each day:"),
        mo.Html(f"<div>{_cells}</div>"),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Two proofs that it is reliable
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    twice_btn = mo.ui.run_button(label="Proof 1: run the day twice")
    twice_btn
    return (twice_btn,)


@app.cell(hide_code=True)
def _(PROOF_DAY, box, fingerprint, mo, run_day, tasks, twice_btn):
    mo.stop(not twice_btn.value)
    try:
        _before = fingerprint()
        with mo.status.spinner(title="Airflow is running 27 August again"):
            _states, _ = run_day(PROOF_DAY)
        _after = fingerprint()
        _same = _before == _after and _states.get("save_day") == "success"
        _out = mo.vstack([tasks(_states), box(
            f"**The same table.** All {_after[0]:,} rows are identical before and after." if _same
            else f"**Not the same.** Before: {_before[0]:,} rows. After: {_after[0]:,} rows.", "success" if _same else "danger")])
    except Exception as _e:
        _out = box(f"Could not run it. {_e}", "danger")
    _out
    return


@app.cell(hide_code=True)
def _(mo):
    break_btn = mo.ui.run_button(label="Proof 2: break it on purpose", kind="danger")
    break_btn
    return (break_btn,)


@app.cell(hide_code=True)
def _(GOOD_KEEP, PIPE, PROOF_DAY, box, api, break_btn, fingerprint, mo, re, run_day, tasks, urllib):
    mo.stop(not break_btn.value)
    _good = f'KEEP = """\n{GOOD_KEEP}\n"""'
    _text = PIPE.read_text()
    if _good not in _text:
        _out = box("The cleaning rule in `capstone_daily.py` is not the normal one, so nothing was run. Put the file back first.", "danger")
    else:
        try:
            _before = fingerprint()
            try:
                PIPE.write_text(_text.replace(_good, 'KEEP = """\nTRUE\n"""'))
                with mo.status.spinner(title="Airflow is running 27 August with the cleaning switched off"):
                    _states, _run = run_day(PROOF_DAY)
            finally:
                PIPE.write_text(_text)
            _after = fingerprint()
            _log = ""
            try:
                _log = str(api(f"/api/v2/dags/capstone_daily/dagRuns/{urllib.parse.quote(_run, safe='')}/taskInstances/check_day/logs/"
                               f"{api(f'/api/v2/dags/capstone_daily/dagRuns/{urllib.parse.quote(_run, safe=str())}/taskInstances/check_day')['try_number']}?full_content=true"))
                _log = (re.search(r"\d+ bad rows?[^\"'\\]*", _log) or [""])[0]
            except Exception:
                pass
            _held = _states.get("check_day") == "failed" and _states.get("save_day") != "success" and _before == _after
            _out = mo.vstack([
                tasks(_states),
                mo.md(f"The check said: `{_log}`") if _log else mo.md(""),
                box(f"**The check stopped it.** The save never ran, and all {_after[0]:,} rows are still the good ones. The cleaning is back on.", "success")
                if _held else box("**The check did not stop it.** The cleaning is back on. Press Proof 1 to repair the day, then look at Airflow.", "danger"),
            ])
        except Exception as _e:
            _out = box(f"Could not run it. {_e} The cleaning is back on.", "danger")
    _out
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Live: pull the plug on a camera

    New Orleans, 1 March 2019 · 5,136 real tickets · 74 cameras · simulated heartbeats
    """)
    return


@app.cell(hide_code=True)
def _(live_ok, mo):
    mode = mo.ui.radio(["Live", "Recorded run"], value="Live" if live_ok else "Recorded run", inline=True)
    mode
    return (mode,)


@app.cell(hide_code=True)
def _(APP, box, live_ok, mo, mode, os):
    _file = APP / "live" / "recording.html"
    if mode.value == "Live" and not live_ok:
        _show = box("The live demo is not running. Run `bash start.sh`, then press **Check again** at the bottom. Or choose **Recorded run**.", "warn")
    elif mode.value == "Live":
        _show = mo.Html(f"<iframe src='http://localhost:{os.environ.get("MAPS_PORT", "8095")}/' title='Live map' style='width:100%;height:900px;border:1px solid #8884;border-radius:8px'></iframe>")
    elif _file.exists():
        _show = mo.iframe(_file.read_text(), height="900px")
    else:
        _show = box("There is no recording yet.", "warn")
    mo.vstack([
        _show,
    ])
    return


@app.cell(hide_code=True)
def _(APP, mo):
    _flink = (APP / "live" / "flink.sql").read_text()
    mo.accordion({"How Flink notices it (SQL)": mo.md(f"```sql\n{_flink[_flink.index('-- 2. Status'):]}\n```")})
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## What we learned

    - A long outage can hide itself
    - Silent does not mean broken
    - Big drops are missed
    - Tested live with 74 cameras. 10,000 is a plan
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    ready_btn = mo.ui.button(label="Check again")
    return (ready_btn,)


@app.cell(hide_code=True)
def _(GOOD_KEEP, PIPE, api, ask, mo, ready_btn, urllib):
    ready_btn.value

    def _try(f):
        try:
            return bool(f())
        except Exception:
            return False

    _checks = {
        "Tables are loaded": _try(lambda: ask("SELECT count(*) AS n FROM capstone.camera_daily").n[0]),
        "Airflow answers": _try(lambda: api("/api/v2/dags/capstone_daily")["dag_id"]),
        "The cleaning rule is on": f'KEEP = """\n{GOOD_KEEP}\n"""' in PIPE.read_text(),
        "The live demo answers": _try(lambda: urllib.request.urlopen("http://maps:8095/api/live/state", timeout=2).status == 200),
    }
    _bad = [k for k, v in _checks.items() if not v]
    live_ok = _checks["The live demo answers"]
    mo.accordion({
        ("Status: everything is ready" if not _bad else f"Status: {len(_bad)} thing(s) to fix"): mo.vstack([
            mo.md("\n".join(f"- {'✅' if v else '❌'} {k}" for k, v in _checks.items())),
            ready_btn,
        ])
    })
    return (live_ok,)


if __name__ == "__main__":
    app.run()
