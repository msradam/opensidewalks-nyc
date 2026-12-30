"""WS4 audit, second streaming pass: where pedestrian edges that are not
crossings meet a street centreline node (no kerb test applies there), and how
a route gets onto a street walked as a sidewalk stand-in. Read-only; keeps id
tables only. Usage: python3 -I stream_checks2.py ZIP OUT_JSON
"""
import json, subprocess, sys
from collections import Counter, defaultdict

ZIP, OUT = sys.argv[1], sys.argv[2]
DELIM = b'{"type":"Feature",'
HAS_SW = {"both", "left", "right", "yes"}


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


street_cls = {}      # node -> 2 non-service street, 1 service only
proxy_nodes = set()
cross_nodes = set()
ped_deg = defaultdict(int)      # node -> directed non-crossing pedestrian edges leaving it
ped_kind = defaultdict(set)
for ft in feats("nyc.edges.geojson"):
    p = ft["properties"]
    u, v = int(p["_u_id"], 16), int(p["_v_id"], 16)
    hw, fw = p.get("highway"), p.get("footway")
    if hw == "footway" and fw == "crossing":
        cross_nodes.update((u, v))
    elif hw in ("footway", "pedestrian", "steps"):
        k = "sidewalk" if fw == "sidewalk" else hw
        ped_deg[u] += 1
        ped_kind[u].add(k); ped_kind[v].add(k)
    else:
        c = 1 if hw == "service" else 2
        for n in (u, v):
            if street_cls.get(n, 0) < c:
                street_cls[n] = c
        if p.get("ext:sidewalk") in HAS_SW:
            proxy_nodes.update((u, v))

out = Counter()
for n, deg in ped_deg.items():
    c = street_cls.get(n)
    if not c:
        continue
    cls = "non-service street" if c == 2 else "service road only"
    where = "also a crossing node" if n in cross_nodes else "no crossing edge at the node"
    out[f"street nodes touched by a non-crossing pedestrian edge|{cls}|{where}"] += 1
    if n not in cross_nodes:
        # deg counts directed edges leaving n: 1 = a path ends on the roadway, 2+ = it continues across
        out[f"  of those, pedestrian edges on {'two or more sides' if deg >= 2 else 'one side'}|{cls}"] += 1
        if deg >= 2:
            for k in ped_kind[n]:
                out[f"    through nodes by pedestrian kind|{cls}|{k}"] += 1
out["proxy street nodes"] = len(proxy_nodes)
out["proxy street nodes that are a crossing node"] = len(proxy_nodes & cross_nodes)
out["proxy street nodes touched by a non-crossing pedestrian edge"] = sum(1 for n in proxy_nodes if n in ped_deg)
out["proxy street nodes reachable from the pedestrian network (either way)"] = sum(
    1 for n in proxy_nodes if n in ped_deg or n in cross_nodes)
json.dump(dict(out), open(OUT, "w"), indent=1, sort_keys=True)
for k in sorted(out):
    print(f"{out[k]:>9,}  {k}")
