"""WS4 audit: why a surveyed ramp is on no crossing end or on no edge.
Distance from each ramp's SURVEY position to the nearest crossing end and to
the nearest pedestrian vertex of the released v0.3.7 graph. Streaming, read-only."""
import json, math, subprocess, sys
from collections import Counter, defaultdict
ZIP, RAMPS = sys.argv[1], sys.argv[2]; DELIM = b'{"type":"Feature",'
EAST = 111320 * math.cos(math.radians(40.7)); NORTH = 111320
def feats(member):
    p = subprocess.Popen(["unzip", "-p", ZIP, member], stdout=subprocess.PIPE)
    buf, first = b"", True
    while True:
        chunk = p.stdout.read(1 << 22)
        if not chunk: break
        buf += chunk; parts = buf.split(DELIM); buf = parts.pop()
        if first and parts: parts, first = parts[1:], False
        for part in parts: yield json.loads(DELIM + part.rstrip().rstrip(b","))
    yield json.loads(DELIM + buf.rstrip()[:-2]); p.wait()
survey = {}
for line in open(RAMPS):
    line = line.strip().rstrip(",")
    if line.startswith('{ "type": "Feature"'):
        d = json.loads(line); survey[str(d["properties"]["rampid"])] = d["geometry"]["coordinates"][:2]
ramps = {}   # node int -> ramp id
boro = {}
for ft in feats("nyc.nodes.geojson"):
    p = ft["properties"]
    if "ext:ramp_id" in p:
        ramps[int(p["_id"], 16)] = str(p["ext:ramp_id"]); boro[int(p["_id"], 16)] = p.get("ext:borough")
cross_xy, ped_xy, walk, attached = {}, {}, set(), set()
for ft in feats("nyc.edges.geojson"):
    p = ft["properties"]; hw = p.get("highway")
    if hw not in ("footway", "pedestrian", "steps"): continue
    u, v = int(p["_u_id"], 16), int(p["_v_id"], 16); co = ft["geometry"]["coordinates"]
    ped_xy[u] = co[0][:2]; ped_xy[v] = co[-1][:2]
    for n in (u, v):
        if n in ramps: attached.add(n)
    if p.get("footway") == "crossing": cross_xy[u] = co[0][:2]; cross_xy[v] = co[-1][:2]
    else: walk.update((u, v))
for ft in feats("nyc.zones.geojson"):
    ring = ft["geometry"]["coordinates"][0]
    for s, c in zip(ft["properties"]["_w_id"], ring):
        n = int(s, 16); walk.add(n); ped_xy[n] = c[:2]
        if n in ramps: attached.add(n)
ends = {n for n in cross_xy if n in walk}
def grid_of(items):
    g = defaultdict(list)
    for n, (lon, lat) in items:
        x, y = lon * EAST, lat * NORTH; g[(int(x // 5), int(y // 5))].append((x, y, n))
    return g
g_end = grid_of((n, cross_xy[n]) for n in ends); g_ped = grid_of(ped_xy.items())
def near(g, lonlat):
    x, y = lonlat[0] * EAST, lonlat[1] * NORTH; cx, cy = int(x // 5), int(y // 5); best = (9e9, None)
    for dx in (-1, 0, 1):
        for dy in (-1, 0, 1):
            for px, py, n in g.get((cx + dx, cy + dy), ()):
                d = math.hypot(px - x, py - y)
                if d < best[0]: best = (d, n)
    return best
out = Counter(); un_boro = Counter()
for n, rid in ramps.items():
    s = survey[rid]; de, e = near(g_end, s); dp, pn = near(g_ped, s)
    if n not in attached:
        un_boro[boro[n]] += 1
        if dp > 5.0: out["unattached | no pedestrian vertex within 5 m of the survey position"] += 1
        else:
            out["unattached | a pedestrian vertex is within 5 m (taken by another ramp)"] += 1
            if de <= 5.0: out["   of those, a crossing end is within 5 m"] += 1
            out["   of those, the nearest vertex holds a surveyed ramp" if pn in ramps else "   of those, the nearest vertex holds NO surveyed ramp"] += 1
    elif n in ends: out["attached | on a crossing end"] += 1
    else:
        k = "attached | on an inner crossing node" if n in cross_xy else "attached | on no crossing node"
        out[k] += 1
        out[k + (" | a crossing end IS within 5 m of the survey position" if de <= 5.0 else " | no crossing end within 5 m")] += 1
for k in sorted(out): print(f"{out[k]:>8,}  {k}")
print("unattached by ext:borough", dict(un_boro))
