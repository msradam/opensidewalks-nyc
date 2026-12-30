"""WS4 audit: apply the v0.3.7 routing layer's 5 m rule to the 200 crossings
rated for v0.3.2 (evaluation/crossing_rule), using the curb nodes of the
released v0.3.7 file, and score it against the same primary ratings.
Read-only, streaming. Usage: python3 -I rescore_rule.py ZIP SAMPLE_CSV RATINGS_DIR
"""
import csv, glob, json, math, subprocess, sys
from collections import Counter, defaultdict

ZIP, SAMPLE, RDIR = sys.argv[1:4]
DELIM = b'{"type":"Feature",'
EAST = 111320 * math.cos(math.radians(40.7)); NORTH = 111320


def feats(member):
    p = subprocess.Popen(["unzip", "-p", ZIP, member], stdout=subprocess.PIPE)
    buf, first = b"", True
    while True:
        chunk = p.stdout.read(1 << 22)
        if not chunk:
            break
        buf += chunk
        parts = buf.split(DELIM)
        buf = parts.pop()
        if first and parts:
            parts, first = parts[1:], False
        for part in parts:
            yield json.loads(DELIM + part.rstrip().rstrip(b","))
    yield json.loads(DELIM + buf.rstrip()[:-2])
    p.wait()


ends = {}   # (n, end) -> dict
grid = defaultdict(list)
for r in csv.DictReader(open(SAMPLE)):
    for e, k in (("A", "a"), ("B", "b")):
        x, y = float(r[k + "_lon"]) * EAST, float(r[k + "_lat"]) * NORTH
        d = {"node": r[k + "_node"], "x": x, "y": y, "any": 9e9, "survey": 9e9, "in_file": False, "on": None}
        ends[(int(r["n"]), e)] = d
        grid[(int(x // 10), int(y // 10))].append(d)
by_node = {d["node"]: d for d in ends.values()}

for ft in feats("nyc.nodes.geojson"):
    p = ft["properties"]
    d = by_node.get(p["_id"])
    if d is not None:
        d["in_file"] = True
        if p.get("barrier") == "kerb":
            d["on"] = ("surveyed ramp" if "ext:ramp_id" in p else "osm kerb=" + str(p.get("kerb")))
    if p.get("kerb") not in ("lowered", "flush"):
        continue
    lon, lat = ft["geometry"]["coordinates"][:2]
    x, y = lon * EAST, lat * NORTH
    cx, cy = int(x // 10), int(y // 10)
    for dx in (-1, 0, 1):
        for dy in (-1, 0, 1):
            for d in grid.get((cx + dx, cy + dy), ()):
                dist = math.hypot(d["x"] - x, d["y"] - y)
                if dist < d["any"]: d["any"] = dist
                if "ext:ramp_id" in p and dist < d["survey"]: d["survey"] = dist

truth = {}
for path in sorted(glob.glob(RDIR + "/rater_[0-9].csv")):
    for r in csv.DictReader(open(path)):
        truth[(int(r["n"]), r["end"].strip().upper())] = r["ramp_serves"].strip().lower()

print("ends in sample", len(ends), "| end nodes found in v0.3.7 by _id", sum(d["in_file"] for d in ends.values()))
print("v0.3.7 end node is:", dict(Counter(d["on"] for d in ends.values())))
res = {}
for label, key in (("v0.3.7 rule (survey ramps and OSM lowered/flush kerbs within 5 m)", "any"),
                   ("v0.3.7 positions, survey ramps only within 5 m", "survey")):
    tp = fp = fn = tn = skipped = 0
    fps = []
    for n in sorted({k[0] for k in ends}):
        t = [truth.get((n, e)) for e in "AB"]
        if "unclear" in t or None in t:
            skipped += 1; continue
        tr = all(x == "yes" for x in t)
        pr = all(ends[(n, e)][key] <= 5.0 for e in "AB")
        if tr and pr: tp += 1
        elif pr and not tr: fp += 1; fps.append((n, t, [round(ends[(n, e)][key], 2) for e in "AB"]))
        elif tr and not pr: fn += 1
        else: tn += 1
    print(f"{label}: says ramped {tp + fp}, rated ramped among them {tp} (precision {tp / max(tp + fp, 1):.3f}), "
          f"false pass {fp}, missed {fn}, both no {tn}, left out (unclear) {skipped}")
    print("   false passes (n, ratings, nearest m at A and B):", fps)
