"""WS4 audit: streaming counts on the v0.3.7 split ZIP. Read-only.

Streams each member of the ZIP through `unzip -p` and parses one feature at a
time. Keeps counters and id tables for curb nodes, crossing edges and
pedestrian node ids (ints); never holds a file in memory.
Usage: python3 -I stream_checks.py ZIP CLEAN_RAMPS OUT_JSON
"""
import json, math, subprocess, sys
from collections import Counter, defaultdict

ZIP, RAMPS, OUT = sys.argv[1], sys.argv[2], sys.argv[3]
DELIM = b'{"type":"Feature",'
EAST = 111320 * math.cos(math.radians(40.7))
NORTH = 111320
HAS_SW = {"both", "left", "right", "yes"}
PASSABLE = {"lowered", "flush"}
UP, DOWN = 0.083, -0.1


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
    tail = buf.rstrip()
    assert tail.endswith(b"]}"), tail[-40:]
    yield json.loads(DELIM + tail[:-2])
    p.wait()


def nid(s):
    try:
        return int(s, 16)
    except (TypeError, ValueError):
        return hash(s)


def m(lon, lat):
    return lon * EAST, lat * NORTH


def dist(a, b):
    ax, ay = m(*a); bx, by = m(*b)
    return math.hypot(ax - bx, ay - by)


def hav(p1, p2):
    R = 6371000.0
    lat1, lat2 = math.radians(p1[1]), math.radians(p2[1])
    dlat = lat2 - lat1
    dlon = math.radians(p2[0] - p1[0])
    a = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 2 * R * math.asin(math.sqrt(a))


def bucket(d, edges=(0.01, 1, 2, 3, 4, 5)):
    lo = 0
    for e in edges:
        if d <= e:
            return f"{lo}-{e}"
        lo = e
    return f">{edges[-1]}"


out = {}

# ---- survey positions (one feature per line) ------------------------------
survey = {}
dates = Counter()
with open(RAMPS) as f:
    for line in f:
        line = line.strip().rstrip(",")
        if not line.startswith('{ "type": "Feature"'):
            continue
        d = json.loads(line)
        survey[str(d["properties"]["rampid"])] = tuple(d["geometry"]["coordinates"][:2])
        dates[(d["properties"].get("geocyclora") or "none")[:4]] += 1
out["survey_rows"] = len(survey)
out["survey_capture_year"] = dict(dates)

# ---- nodes -----------------------------------------------------------------
curb = {}            # nid -> dict
lifts = set()
nk = Counter(); n_nodes = 0; no_elev = 0
ramp = Counter(); lift_keys = Counter(); osmkerb_on_ramp = Counter()
for ft in feats("nyc.nodes.geojson"):
    p = ft["properties"]; n_nodes += 1
    nk.update(p.keys())
    if "ext:elevation_m" not in p:
        no_elev += 1
    i = nid(p["_id"]); xy = tuple(ft["geometry"]["coordinates"][:2])
    if p.get("ext:osm_highway") == "elevator":
        lifts.add(i); lift_keys.update(p.keys())
    if p.get("barrier") == "kerb":
        rid = p.get("ext:ramp_id")
        c = {"xy": xy, "kerb": p.get("kerb"), "ramp": rid is not None}
        if rid is not None:
            ramp["n"] += 1
            s = survey.get(str(rid))
            if s is None:
                ramp["not_in_survey_file"] += 1
            else:
                c["moved"] = dist(xy, s)
            ramp["kerb=" + str(p.get("kerb"))] += 1
            if "ext:osm_kerb" in p:
                osmkerb_on_ramp[p["ext:osm_kerb"]] += 1
            ramp["dws=" + str(p.get("ext:dws_condition"))] += 1
            rs = p.get("ext:running_slope_pct"); cs = p.get("ext:cross_slope_pct")
            if rs is not None:
                ramp["with_running"] += 1
                a = abs(float(rs))
                if a in (555, 777, 888, 999): ramp["running_sentinel"] += 1
                if a > 8.33: ramp["running_over_8.33"] += 1
                if a > 10: ramp["running_over_10"] += 1
                if a > 12.5: ramp["running_over_12.5"] += 1
            if cs is not None:
                ramp["with_cross"] += 1
                a = abs(float(cs))
                if a in (555, 777, 888, 999): ramp["cross_sentinel"] += 1
                if a > 2.083: ramp["cross_over_1in48"] += 1
                if a > 5: ramp["cross_over_5"] += 1
        else:
            ramp["osm_only_kerb=" + str(p.get("kerb"))] += 1
        curb[i] = c
out["nodes"] = {"n": n_nodes, "without_elevation": no_elev, "keys": dict(nk),
                "elevators": len(lifts), "elevator_keys": dict(lift_keys),
                "curb": dict(ramp), "osm_kerb_on_surveyed_ramp": dict(osmkerb_on_ramp)}
print("nodes done", n_nodes, flush=True)

# ---- edges -----------------------------------------------------------------
ek = Counter(); kinds = Counter(); klen = Counter()
walk = set(); cross_xy = {}; cross_edges = []
att_ped = set(); att_any = set()
street = Counter(); street_len = Counter()
use = Counter(); use_len = Counter()
unmeasured = Counter(); unmeasured_len = Counter()
marked = Counter()
lift_edges = Counter(); lift_len = Counter()
surf = Counter(); surf_len = Counter()
footv = Counter(); footv_len = Counter()
narrow = Counter(); bad_kerb_edge = Counter()
ROUGH = {"gravel", "grass", "dirt", "sand", "unpaved", "ground", "grass_paver", "compacted"}
n_edges = 0
for ft in feats("nyc.edges.geojson"):
    p = ft["properties"]; n_edges += 1
    ek.update(p.keys())
    co = ft["geometry"]["coordinates"]
    L = sum(hav(co[k], co[k + 1]) for k in range(len(co) - 1))
    u, v = nid(p["_u_id"]), nid(p["_v_id"])
    hw, fw = p.get("highway"), p.get("footway")
    if hw == "footway" and fw == "crossing": kind = "crossing"
    elif hw == "footway" and fw == "sidewalk": kind = "sidewalk"
    elif hw == "footway": kind = "footway"
    elif hw == "pedestrian": kind = "pedestrian"
    elif hw == "steps": kind = "steps"
    else: kind = "street"
    kinds[kind] += 1; klen[kind] += L
    for n in (u, v):
        if n in curb:
            att_any.add(n)
            if kind != "street": att_ped.add(n)
    inc = p.get("incline"); unk = bool(p.get("ext:incline_unknown"))
    if unk: marked[kind] += 1
    inc_ok = not (inc is None and unk) and not (inc is not None and (inc > UP or inc < DOWN))
    at_lift = u in lifts or v in lifts
    if at_lift:
        lift_edges[kind] += 1; lift_len[kind] += L
        if inc is None: lift_edges["no_incline"] += 1
        if unk: lift_edges["marked"] += 1
    if kind == "crossing":
        cross_xy[u] = tuple(co[0][:2]); cross_xy[v] = tuple(co[-1][:2])
        cross_edges.append((u, v, inc_ok, L))
    elif kind != "street":
        walk.add(u); walk.add(v)
    es = p.get("ext:sidewalk")
    if kind == "street":
        street["ext:sidewalk=" + str(es)] += 1
        if es in HAS_SW:
            street["proxy"] += 1; street_len["proxy"] += L
            street["proxy_hw=" + str(hw)] += 1; street_len["proxy_hw=" + str(hw)] += L
            street["proxy_foot=" + str(p.get("foot"))] += 1
            street["proxy_boro=" + str(p.get("ext:borough"))] += 1
            if inc_ok:
                street["proxy_usable"] += 1; street_len["proxy_usable"] += L
    # the cost function's non-crossing tests
    usable = kind != "steps" and not (kind == "street" and es not in HAS_SW) and inc_ok
    if kind != "crossing" and usable:
        use[kind] += 1; use_len[kind] += L
        if inc is None:
            st = p.get("ext:structure")
            why = "tunnel" if st == "tunnel" else ("at_elevator" if at_lift else ("structure_" + st if st else "other"))
            unmeasured[kind + "|" + why] += 1; unmeasured_len[kind + "|" + why] += L
        f = p.get("foot")
        if f is not None:
            footv[kind + "|" + f] += 1; footv_len[kind + "|" + f] += L
        s = p.get("surface")
        surf[str(s)] += 1; surf_len[str(s)] += L
        w = p.get("width")
        if w is not None:
            narrow["with_width|" + kind] += 1
            if w < 0.915: narrow["under_0.915m|" + kind] += 1
            if w < 1.22: narrow["under_1.22m|" + kind] += 1
        oh = p.get("ext:osm_highway")
        if oh: use["osm_highway=" + oh] += 1; use_len["osm_highway=" + oh] += L
        for n in (u, v):
            c = curb.get(n)
            if c and not c["ramp"] and c["kerb"] not in PASSABLE:
                bad_kerb_edge[kind + "|kerb=" + str(c["kerb"])] += 1
out["edges"] = {"n": n_edges, "keys": dict(ek), "by_kind": dict(kinds),
                "km_by_kind_directed": {k: round(v / 1000, 1) for k, v in klen.items()},
                "marked_unknown_by_kind": dict(marked),
                "street": dict(street), "street_km_directed": {k: round(v / 1000, 1) for k, v in street_len.items()},
                "usable_noncrossing": dict(use), "usable_noncrossing_km_directed": {k: round(v / 1000, 1) for k, v in use_len.items()},
                "usable_with_no_incline_and_no_mark": dict(unmeasured),
                "usable_with_no_incline_and_no_mark_km_directed": {k: round(v / 1000, 2) for k, v in unmeasured_len.items()},
                "edges_at_elevator": dict(lift_edges), "edges_at_elevator_m_directed": {k: round(v, 1) for k, v in lift_len.items()},
                "usable_foot_values": dict(footv), "usable_foot_km_directed": {k: round(v / 1000, 2) for k, v in footv_len.items()},
                "usable_surface": dict(surf), "usable_surface_km_directed": {k: round(v / 1000, 1) for k, v in surf_len.items()},
                "usable_rough_surface_km_directed": round(sum(v for k, v in surf_len.items() if k in ROUGH) / 1000, 1),
                "usable_width": dict(narrow),
                "usable_noncrossing_edge_ends_on_osm_raised_generic_rolled_kerb": dict(bad_kerb_edge)}
print("edges done", n_edges, flush=True)

# ---- zones -----------------------------------------------------------------
nz = 0; zk = Counter()
for ft in feats("nyc.zones.geojson"):
    nz += 1; zk.update(ft["properties"].keys())
    for s in ft["properties"].get("_w_id") or []:
        n = nid(s); walk.add(n)
        if n in curb: att_any.add(n); att_ped.add(n)
out["zones"] = {"n": nz, "keys": dict(zk)}

# ---- ramps and the graph -----------------------------------------------------
ends = {n for n in cross_xy if n in walk}
r = Counter(); moved = defaultdict(Counter)
for n, c in curb.items():
    if not c["ramp"]:
        r["osm_only"] += 1
        if n in ends: r["osm_only_on_crossing_end|" + str(c["kerb"])] += 1
        continue
    r["surveyed"] += 1
    if n not in att_any:
        r["on_no_edge_or_zone"] += 1; where = "unattached"
    else:
        r["attached"] += 1
        if n in att_ped: r["attached_pedestrian_or_zone"] += 1
        if n in ends: r["on_crossing_end"] += 1; where = "crossing_end"
        elif n in cross_xy: r["on_crossing_inner_node"] += 1; where = "crossing_inner"
        else: r["on_no_crossing"] += 1; where = "no_crossing"
    if "moved" in c:
        moved[where][bucket(c["moved"])] += 1
out["ramps"] = dict(r)
out["ramp_distance_from_survey_position_m"] = {k: dict(v) for k, v in moved.items()}

# ---- crossing ends and the 5 m rule -----------------------------------------
grid = defaultdict(list)
for n, c in curb.items():
    if c["kerb"] in PASSABLE:
        x, y = m(*c["xy"])
        grid[(int(x // 5), int(y // 5))].append((x, y, n))


def nearest(xy, survey_only=False):
    x, y = m(*xy); cx, cy = int(x // 5), int(y // 5); best = (9e9, None)
    for dx in (-1, 0, 1):
        for dy in (-1, 0, 1):
            for px, py, n in grid.get((cx + dx, cy + dy), ()):
                if survey_only and not curb[n]["ramp"]:
                    continue
                d = math.hypot(px - x, py - y)
                if d < best[0]: best = (d, n)
    return best


endc = Counter(); end_any = {}; end_survey = {}; end_how = {}
for n in ends:
    c = curb.get(n)
    on = ("surveyed ramp" if c["ramp"] else "osm kerb=" + str(c["kerb"])) if c else "no curb node"
    endc["on_node|" + on] += 1
    d, k = nearest(cross_xy[n]); ds, _ = nearest(cross_xy[n], True)
    end_any[n] = d <= 5.0; end_survey[n] = ds <= 5.0
    if c and c["kerb"] in PASSABLE:
        how = "passable curb on the end node"
    elif d <= 5.0:
        kc = curb[k]
        prov = ("surveyed ramp " + ("attached" if k in att_any else "unattached")) if kc["ramp"] else "osm kerb"
        how = "reach|" + prov
        endc["reach_dist|" + bucket(d)] += 1
        endc["reach_end_node_is|" + on] += 1
    else:
        how = "none within 5 m"
        endc["none_end_node_is|" + on] += 1
    end_how[n] = how; endc["how|" + how] += 1
out["crossing_ends"] = {"n": len(ends), **dict(endc)}

parent = {}
def find(x):
    while parent.setdefault(x, x) != x:
        parent[x] = parent[parent[x]]; x = parent[x]
    return x
at_inner = {}
for i, (u, v, ok, L) in enumerate(cross_edges):
    for n in (u, v):
        if n not in walk:
            parent[find(i)] = find(at_inner.setdefault(n, i))
gends = defaultdict(set); gedges = defaultdict(list)
for i, (u, v, ok, L) in enumerate(cross_edges):
    g = find(i); gedges[g].append(i)
    for n in (u, v):
        if n in walk: gends[g].add(n)
x = Counter()
for g, idx in gedges.items():
    e = gends.get(g)
    x["crossings"] += 1; x["edges"] += len(idx)
    if not e:
        x["crossings_with_no_end"] += 1; x["edges_on_crossings_with_no_end"] += len(idx); continue
    x["ends_per_crossing=" + (str(len(e)) if len(e) < 4 else "4+")] += 1
    if all(end_any[n] for n in e):
        x["ramped_crossings"] += 1; x["ramped_edges"] += len(idx)
        x["ramped_edges_incline_ok"] += sum(1 for i in idx if cross_edges[i][2])
        if all(end_how[n] == "passable curb on the end node" for n in e):
            x["ramped_strict_crossings"] += 1; x["ramped_strict_edges"] += len(idx)
        else:
            x["ramped_by_reach_crossings"] += 1; x["ramped_by_reach_edges"] += len(idx)
        if not all(end_survey[n] for n in e):
            x["ramped_only_with_osm_kerbs_crossings"] += 1; x["ramped_only_with_osm_kerbs_edges"] += len(idx)
        if any(n in curb and not curb[n]["ramp"] and curb[n]["kerb"] not in PASSABLE for n in e):
            x["ramped_with_osm_raised_generic_rolled_on_an_end_crossings"] += 1
    else:
        x["unramped_crossings"] += 1; x["unramped_edges"] += len(idx)
out["five_m_rule"] = dict(x)

json.dump(out, open(OUT, "w"), indent=1, sort_keys=True)
print("wrote", OUT)
