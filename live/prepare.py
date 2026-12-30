"""Live part: turn the New Orleans files into three small ones.
  usual.csv    each camera's usual ticket count in the last hour, for every quarter hour of a Friday
  cameras.json where each camera stands, and its neighbourhood
  shapes.json  the neighbourhood outlines for the map"""
import csv, json, statistics
from bisect import bisect_left
from collections import defaultdict
D = '/data/cameras/nola/'
read = lambda f: list(csv.DictReader(open(D + f)))
minute = lambda s: int(s[11:13]) * 60 + int(s[14:16]) + int(s[17:19]) / 60

day, history = read('day.csv'), read('history.csv')
names = {r['site_id']: r['location'] for r in read('names.csv')}
cams = sorted({r['site_id'] for r in day})
fridays = sorted({r['vio_datetime'][:10] for r in history})
assert len(fridays) == 8, fridays
times = defaultdict(list)
for r in history: times[r['site_id'], r['vio_datetime'][:10]].append(minute(r['vio_datetime']))
for t in times.values(): t.sort()
def last_hour(cam, friday, end):
    t = times.get((cam, friday), [])
    return bisect_left(t, end) - bisect_left(t, end - 60)
with open(D + 'usual.csv', 'w', newline='') as f:
    w = csv.writer(f)
    for c in cams:
        seen = sum((c, d) in times for d in fridays)          # Fridays with at least one ticket
        for slot in range(97):
            w.writerow([c, slot, statistics.median(last_hour(c, d, slot * 15) for d in fridays), seen])

shapes = []
for n in json.load(open(D + 'neighbourhoods.json')):
    g = n['the_geom']; polys = g['coordinates'] if g['type'] == 'MultiPolygon' else [g['coordinates']]
    shapes.append({'name': n['gnocdc_lab'], 'rings': [r for p in polys for r in p]})
def inside(x, y, rings):
    hit = False
    for r in rings:
        for (x1, y1), (x2, y2) in zip(r, r[1:]):
            if (y1 > y) != (y2 > y) and x < (x2 - x1) * (y - y1) / (y2 - y1) + x1: hit = not hit
    return hit
places = {(p.get('camid') or '').upper(): p['the_geom']['coordinates']
          for p in json.load(open(D + 'places.json')) if p.get('the_geom')}
out = []
for c in cams:
    xy = places.get(c) or places.get(c.removesuffix('A'))     # the list writes NO120A as NO120
    area = next((s['name'] for s in shapes if xy and inside(*xy, s['rings'])), None)
    out.append({'id': c, 'name': names.get(c, c), 'lon': xy and xy[0], 'lat': xy and xy[1], 'area': area})
json.dump(out, open(D + 'cameras.json', 'w'))
json.dump([{'name': s['name'], 'rings': [[[round(a, 5) for a in p] for p in r[::2] + r[-1:]] for r in s['rings']]}
           for s in shapes], open(D + 'shapes.json', 'w'))
print(len(day), 'tickets,', len(cams), 'cameras,', sum(o['lat'] is None for o in out), 'without a known place,',
      len({o['area'] for o in out if o['area']}), 'neighbourhoods')
