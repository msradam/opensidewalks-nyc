"""Streaming union-find over pedestrian edges + zone rings; unreferenced nodes.
Holds only node-id -> int maps (about 1.2M short strings), never the features.
usage: components.py <split.zip>"""
import json, sys
from collections import Counter
from stream_count import opener, features, clean
z = sys.argv[1]
idx = {}; parent = []
def nid(s):
    i = idx.get(s)
    if i is None:
        i = idx[s] = len(parent); parent.append(i)
    return i
def find(i):
    while parent[i] != i:
        parent[i] = parent[parent[i]]; i = parent[i]
    return i
def union(a, b):
    ra, rb = find(a), find(b)
    if ra != rb: parent[ra] = rb
on_edge = set(); on_ped_edge = set(); on_zone = set(); crossing_nodes = set()
ped_edges = 0; ring_segs = 0
PED = {"footway", "pedestrian", "steps"}
with opener(z, "nyc.zones.geojson") as fh:
    for k, raw in features(fh):
        if k == "head": continue
        w = json.loads(clean(raw))["properties"]["_w_id"]
        on_zone.update(w)
        ring = w if w[0] != w[-1] else w[:-1]
        for a, b in zip(w, w[1:] + ([w[0]] if w[0] != w[-1] else [])):
            union(nid(a), nid(b)); ring_segs += 1
with opener(z, "nyc.edges.geojson") as fh:
    for k, raw in features(fh):
        if k == "head": continue
        p = json.loads(clean(raw))["properties"]
        u, v = p["_u_id"], p["_v_id"]
        on_edge.add(u); on_edge.add(v)
        if p["highway"] in PED:
            ped_edges += 1; on_ped_edge.add(u); on_ped_edge.add(v)
            union(nid(u), nid(v))
            if p.get("footway") == "crossing": crossing_nodes.add(u); crossing_nodes.add(v)
sizes = Counter(find(i) for i in range(len(parent)))
big = sizes.most_common(3)
largest_root = big[0][0]
out = {"pedestrian_nodes": len(parent), "pedestrian_edges": ped_edges, "zone_ring_segments": ring_segs,
       "components": len(sizes), "components_10_or_more": sum(1 for s in sizes.values() if s >= 10),
       "largest": big[0][1], "largest_share": round(big[0][1] / len(parent), 4), "second": big[1][1],
       "nodes_referenced_by_any_edge": len(on_edge), "nodes_on_zone_ring": len(on_zone),
       "nodes_only_on_zone_ring": len(on_zone - on_edge)}
unref = Counter(); boro = Counter(); boro_big = Counter(); ramps = Counter(); total = 0
with opener(z, "nyc.nodes.geojson") as fh:
    for k, raw in features(fh):
        if k == "head": continue
        p = json.loads(clean(raw))["properties"]; total += 1
        i = p["_id"]; ref = i in on_edge or i in on_zone
        if not ref: unref[p.get("ext:source")] += 1
        if i in idx:
            b = p.get("ext:borough"); boro[b] += 1
            if find(idx[i]) == largest_root: boro_big[b] += 1
        if "ext:ramp_id" in p:
            ramps["total"] += 1
            if ref: ramps["attached (edge endpoint or zone vertex)"] += 1
            if i in on_ped_edge: ramps["on pedestrian edge endpoint"] += 1
            if i in on_edge: ramps["on any edge endpoint"] += 1
            if i in crossing_nodes: ramps["on a crossing edge endpoint"] += 1
            if ref and i not in on_edge: ramps["on zone ring only"] += 1
        elif p.get("barrier") == "kerb":
            ramps["osm kerb total"] += 1
            if i in crossing_nodes: ramps["osm kerb on a crossing edge endpoint"] += 1
            if not ref: ramps["osm kerb unattached"] += 1
        if p.get("ext:osm_highway") == "elevator" and not ref: ramps["elevator unattached"] += 1
out["nodes_total"] = total
out["nodes_on_no_edge_or_zone_by_source"] = dict(unref)
out["share_of_borough_pedestrian_nodes_in_largest (by ext:borough property)"] = {b: [boro_big[b], boro[b], round(boro_big[b] / boro[b], 4)] for b in boro}
out["ramps"] = dict(ramps)
print(json.dumps(out, indent=1))
