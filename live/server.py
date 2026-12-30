"""The live map and the replay.

Replay: New Orleans tickets of 1 March 2019 go into Kafka 144 times faster than real life, so a day
takes 10 minutes. The tickets are real. The heartbeats (one a minute per camera) are ours."""
import csv, json, threading, time, zlib
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from confluent_kafka import Consumer, Producer

HERE, NOLA = Path(__file__).parent, Path('/data/cameras/nola')
SPEED, DAY, KAFKA = 144, datetime(2019, 3, 1), 'kafka:9092'
lock = threading.Lock()

cams = json.load(open(NOLA / 'cameras.json')) if (NOLA / 'cameras.json').exists() else []
ids = {c['id'] for c in cams}
tickets = sorted(((datetime.fromisoformat(r['vio_datetime']) - DAY).total_seconds(), r['site_id'], f'T{i}')
                 for i, r in enumerate(csv.DictReader(open(NOLA / 'day.csv')))) if cams else []
now, live = {}, {'started': None, 'sent': 0, 'tickets': 0, 'done': False}
unplugged, caught = {}, {}

def replay():
    out = Producer({'bootstrap.servers': KAFKA, 'linger.ms': 5, 'enable.idempotence': True})
    beats = sorted((m * 60 + zlib.crc32(c.encode()) % 60, c, f'H-{c}-{m}') for m in range(1443) for c in ids)
    events = sorted([(*t, 'violation') for t in tickets] + [(*b, 'heartbeat') for b in beats])
    start = time.time(); live['started'] = start
    for at, cam, eid, kind in events:
        while (wait := start + at / SPEED - time.time()) > 0:
            out.poll(0); time.sleep(min(wait, .05))
        with lock: off = cam in unplugged
        if off: continue                                   # a dead camera sends nothing at all
        ts = (DAY + timedelta(seconds=at)).isoformat(timespec='milliseconds') + 'Z'
        out.produce('camera.events.v1', key=cam, value=json.dumps(
            {'event_id': eid, 'camera_id': cam, 'event_type': kind, 'event_ts': ts}))
        live['sent'] += 1
        if kind == 'violation': live['tickets'] += 1
    out.flush(); time.sleep(3); live['done'] = True

def listen():
    """Follow camera_now, the table Flink keeps up to date."""
    c = Consumer({'bootstrap.servers': KAFKA, 'group.id': f'maps-{time.time()}', 'auto.offset.reset': 'earliest',
                  'fetch.wait.max.ms': 50, 'topic.metadata.refresh.interval.ms': 2000})
    c.subscribe(['camera.now.v1'])
    while True:
        m = c.poll(.2)
        if m is None or m.error() or not m.value(): continue
        r = json.loads(m.value()); cam = r['camera_id']
        minute = int((datetime.fromisoformat(r['as_of']) - DAY).total_seconds() // 60)
        if minute > 1440: continue
        new = [r['status'], r['hour_count'], r['usual'], minute]
        with lock:
            old = now.get(cam)
            if old and old[3] >= minute: continue          # never go back in time
            now[cam] = new
            if new[0] == 'offline' and cam in unplugged and cam not in caught:
                caught[cam] = round(time.time() - unplugged[cam], 1)

def state():
    with lock:
        s = live['started']; clock = min(1440, (time.time() - s) * SPEED / 60) if s else 0
        return {**live, 'clock': clock, 'cams': dict(now), 'unplugged': list(unplugged), 'caught': dict(caught)}

def plug(cam, on):
    if cam not in ids or not live['started'] or live['done']: return
    with lock:
        if on: unplugged.pop(cam, None); caught.pop(cam, None)
        else: unplugged.setdefault(cam, time.time())

class Web(BaseHTTPRequestHandler):
    def reply(self, body, kind='application/json', code=200):
        if kind == 'application/json': body = json.dumps(body)
        b = body.encode(); self.send_response(code); self.send_header('Content-Type', kind + '; charset=utf-8')
        self.send_header('Cache-Control', 'no-store'); self.send_header('Content-Length', str(len(b))); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        path = self.path.partition('?')[0]
        try:
            if path == '/': self.reply((HERE / 'live.html').read_text(), 'text/html')
            elif path == '/api/live/state': self.reply(state())
            elif path == '/api/live/setup': self.reply({'cams': cams, 'shapes': json.load(open(NOLA / 'shapes.json'))})
            else: self.reply({'error': 'not found'}, code=404)
        except Exception as e: self.reply({'error': f'{type(e).__name__}: {e}'}, code=500)
    def do_POST(self):
        if self.headers.get('Content-Type') != 'application/json': return self.reply({'error': 'json only'}, code=400)
        b = json.loads(self.rfile.read(int(self.headers.get('Content-Length', 0))) or '{}')
        if self.path == '/api/live/start':
            with lock:
                go = live['started'] is None
                if go: live['started'] = time.time()
            if go: threading.Thread(target=replay, daemon=True).start()
        elif self.path == '/api/live/plug': plug(b.get('camera'), b.get('on'))
        self.reply(state())
    def log_message(self, *a): pass

if cams: threading.Thread(target=listen, daemon=True).start()
print('maps on 8095', flush=True)
ThreadingHTTPServer(('0.0.0.0', 8095), Web).serve_forever()
