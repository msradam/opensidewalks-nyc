"""Names on the cycleway edges kept with no foot tag, and the per-side sidewalk
values on directed twins, in the published v0.3.7 split ZIP. Streaming, read-only.
Usage: python3 -I cycleway_names.py ZIP OUT_JSON"""
import json, subprocess, sys
from collections import Counter
ZIP, OUT = sys.argv[1], sys.argv[2]
DELIM = b'{"type":"Feature",'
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
    tail = buf.strip()
    if tail.endswith(b"]}"):
        tail = tail[:-2].rstrip().rstrip(b",")
    if tail:
        yield json.loads(DELIM + tail)
names, kinds, side, foot_private, n = Counter(), Counter(), {}, Counter(), 0
for f in feats("nyc.edges.geojson"):
    p = f["properties"]; n += 1
    if p.get("ext:osm_highway") == "cycleway" and "foot" not in p:
        names[p.get("name") or "(no name)"] += 1
        kinds[p.get("footway") or "footway"] += 1
    if p.get("ext:sidewalk") in ("left", "right"):
        side[(p["_u_id"], p["_v_id"])] = p["ext:sidewalk"]
    if p.get("foot") == "private":
        foot_private[p.get("highway")] += 1
same = sum(1 for (u, v), s in side.items() if side.get((v, u)) == s)
json.dump({"edges_read": n,
           "cycleway_edges_with_no_foot_tag": sum(names.values()),
           "by_footway_value": dict(kinds),
           "names_top_40": names.most_common(40),
           "one_sided_street_edges": len(side),
           "one_sided_edges_whose_reverse_twin_has_the_same_side": same,
           "edges_with_foot_private_by_highway": dict(foot_private)}, open(OUT, "w"), indent=1)
