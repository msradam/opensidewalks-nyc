"""Checks the official validator does not do, on a finished build, city-wide
and by borough: zero elevations, cut boroughs, tactile_paving against the
survey, detached and missing ramps, widths, one-way edges, long coordinates,
the Pedestrian Zones (ring vertices on their nodes, nodes only a zone holds),
and heights: terrain "no data" taken as 0 m, nodes inside tunnels, and
edges whose two heights are not a slope.

usage: python validators/post_build_checks.py OSW_GEOJSON OUT_JSON [DATA_DIR]

DATA_DIR (default data) is the build's own data directory: the borough
polygons, the ramp survey as downloaded and the cleaned sidewalk polygons are
read from it. Writes OUT_JSON, a pickle of the node and edge tables beside it,
and the width transect sample as CSV. Exits 1 when a result is outside the
thresholds in validators/gate.py, after writing everything.
"""
import itertools
import json
import math
import pickle
import sys
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
from gate import failures
from pyproj import Transformer
from scipy.sparse import coo_matrix
from scipy.sparse.csgraph import connected_components
from shapely.geometry import LineString, Point

osw, out_path = Path(sys.argv[1]), Path(sys.argv[2])
data = Path(sys.argv[3]) if len(sys.argv) > 3 else Path("data")
CODES = {"manhattan": "MN", "brooklyn": "BK", "queens": "QN", "bronx": "BX", "bronx county": "BX",
         "the bronx": "BX", "staten island": "SI"}
res = {"input": str(osw)}

fc = json.loads(osw.read_text())
res["root"] = {k: v for k, v in fc.items() if k not in ("features", "region")}
nrows, erows, zrows, bad_precision = [], [], [], 0
def dec_ok(x):
    return round(x, 7) == x
for f in fc["features"]:
    p, g = f["properties"], f["geometry"]
    if g["type"] == "Polygon":
        ring = g["coordinates"][0]
        bad_precision += not all(dec_ok(x) for pt in ring for x in pt)
        zrows.append((p["_id"], tuple(p.get("_w_id") or []), p.get("highway"), p.get("ext:borough"), p.get("ext:osm_highway"),
                      p.get("ext:source"), len(ring) - 1, ring))
        continue
    if g["type"] == "Point":
        c = g["coordinates"]
        bad_precision += not (dec_ok(c[0]) and dec_ok(c[1]))
        nrows.append((p["_id"], c[0], c[1], p.get("ext:elevation_m"), p.get("barrier"), p.get("kerb"),
                      p.get("tactile_paving"), p.get("ext:ramp_id"), p.get("ext:borough"), p.get("ext:source"),
                      p.get("ext:running_slope_pct"), p.get("ext:cross_slope_pct"), p.get("ext:counter_slope_pct"),
                      p.get("ext:source_timestamp") is not None, p.get("ext:elevation_source"),
                      p.get("ext:dws_condition"), p.get("ext:osm_highway"), p.get("ext:osm_kerb"), p.get("ext:osm_tactile_paving")))
    else:
        c = g["coordinates"]
        bad_precision += not all(dec_ok(x) for pt in c for x in pt)
        L = sum(math.hypot((c[i + 1][0] - c[i][0]) * 111320 * math.cos(math.radians(c[i][1])),
                           (c[i + 1][1] - c[i][1]) * 111320) for i in range(len(c) - 1))
        hw, fw = p.get("highway"), p.get("footway")
        # A Pedestrian Road is walked like a footway and counted with them.
        kind = fw if (hw == "footway" and fw in ("sidewalk", "crossing")) else ("footway" if hw in ("footway", "pedestrian") else ("steps" if hw == "steps" else "street"))
        erows.append((p["_id"], p["_u_id"], p["_v_id"], kind, hw, p.get("ext:borough"), p.get("ext:source"),
                      p.get("incline"), p.get("width"), L, p.get("name"), c[0][0], c[0][1], c[-1][0], c[-1][1], len(c),
                      p.get("surface"), p.get("crossing:markings"), p.get("ext:osm_id") is not None,
                      p.get("ext:source_timestamp") is not None, p.get("ext:structure"), p.get("foot"),
                      p.get("ext:incline_unknown"), p.get("ext:sidewalk"), p.get("ext:osm_highway")))
del fc
N = pd.DataFrame(nrows, columns=["id", "lon", "lat", "elev", "barrier", "kerb", "tactile", "ramp", "borough", "source",
                                 "run", "cross", "counter", "has_ts", "elev_source", "dws", "osm_highway", "osm_kerb", "osm_tactile"])
E = pd.DataFrame(erows, columns=["id", "u", "v", "kind", "highway", "borough", "source", "incline", "width", "length",
                                 "name", "x0", "y0", "x1", "y1", "npts", "surface", "markings", "has_osm_id", "has_ts",
                                 "structure", "foot", "unknown", "sidewalk", "osm_highway"])
Z = pd.DataFrame(zrows, columns=["id", "w", "highway", "borough", "osm_highway", "source", "nvert", "ring"])
del nrows, erows, zrows

# --- counts and form -------------------------------------------------------
res["counts"] = {"features": len(N) + len(E) + len(Z), "nodes": len(N), "edges": len(E), "zones": len(Z),
                 "zones_by_osm_highway": Z.osm_highway.fillna("pedestrian").value_counts().to_dict(),
                 "zones_by_borough": Z.borough.fillna("none").value_counts().to_dict(),
                 "zone_ring_vertices": {"sum": int(Z.nvert.sum()), "median": float(Z.nvert.median()) if len(Z) else None,
                                        "max": int(Z.nvert.max()) if len(Z) else None},
                 "edges_by_kind": E.kind.value_counts().to_dict(),
                 "edges_by_source": E.source.value_counts().to_dict(),
                 "edges_by_borough": E.borough.fillna("none").value_counts().to_dict(),
                 "street_edges_by_highway": E[E.kind == "street"].highway.value_counts().to_dict(),
                 "pedestrian_road_edges": int((E.highway == "pedestrian").sum()),
                 "crossing_markings": E[E.kind == "crossing"].markings.fillna("none").value_counts().to_dict(),
                 "foot_by_kind": {k: d.foot.fillna("none").value_counts().to_dict() for k, d in E.groupby("kind")},
                 "duplicate_node_ids": int(N.id.duplicated().sum()), "duplicate_edge_ids": int(E.id.duplicated().sum())}
nid = pd.Index(N.id)
ncoord0 = N.set_index("id")[["lon", "lat"]]
zone_bad_ref, zone_bad_vertex = 0, 0
for z in Z.itertuples():
    if any(n not in ncoord0.index for n in z.w):
        zone_bad_ref += 1
        continue
    if len(z.w) != z.nvert or any(list(ncoord0.loc[n]) != list(pt[:2]) for n, pt in zip(z.w, z.ring[:-1])):
        zone_bad_vertex += 1
res["form"] = {"coordinates_over_7_decimals": int(bad_precision),
               "edges_with_unresolved_node": int((~E.u.isin(nid) | ~E.v.isin(nid)).sum()),
               "zones_with_unresolved_node": zone_bad_ref,
               "zones_whose_ring_vertex_is_off_its_node": zone_bad_vertex,
               "self_loop_edges": int((E.u == E.v).sum()),
               "zero_length_edges": int((E.length == 0).sum()),
               "edges_over_500m": int((E.length > 500).sum())}
res["edge_length_m"] = {f"p{int(q * 100):02d}": round(float(E.length.quantile(q)), 2) for q in (0.01, 0.05, 0.5, 0.95, 0.99)}
res["edge_length_m"]["max"] = round(float(E.length.max()), 1)
ncoord = N.set_index("id")[["lon", "lat"]]
eu = ncoord.reindex(E.u.values).values; ev = ncoord.reindex(E.v.values).values
res["form"]["edge_ends_off_their_node"] = int(((eu[:, 0] != E.x0.values) | (eu[:, 1] != E.y0.values) |
                                               (ev[:, 0] != E.x1.values) | (ev[:, 1] != E.y1.values)).sum())
pairs = set(zip(E.u, E.v))
rev = np.fromiter(((b, a) in pairs for a, b in zip(E.u, E.v)), bool, len(E))
res["one_direction_only"] = E[~rev].kind.value_counts().to_dict()
res["provenance"] = {"edges_with_source": int(E.source.notna().sum()), "edges_with_timestamp": int(E.has_ts.sum()),
                     "nodes_with_source": int(N.source.notna().sum()), "nodes_with_timestamp": int(N.has_ts.sum()),
                     "osm_edges_with_osm_id": int((E.has_osm_id & (E.source == "osm_walk")).sum()),
                     "osm_edges": int((E.source == "osm_walk").sum())}

# --- borough of every node, by point in polygon ----------------------------
boro = gpd.read_file(data / "raw/nyc_boroughs/boroughs.geojson")
name_col = next(c for c in ("boro_name", "BoroName", "name") if c in boro.columns)
boro["code"] = boro[name_col].str.lower().str.replace("_", " ").map(CODES)
pts = gpd.GeoDataFrame(N[["id"]], geometry=gpd.points_from_xy(N.lon, N.lat), crs=4326)
j = gpd.sjoin(pts, boro[["code", "geometry"]], how="left", predicate="within")
j = j[~j.index.duplicated()]
N["poly_boro"] = j["code"].values
res["nodes_by_borough_polygon"] = N.poly_boro.fillna("outside").value_counts().to_dict()

# --- elevation and incline -------------------------------------------------
el = {}
for b, d in list(N.groupby(N.poly_boro.fillna("outside"))) + [("all", N)]:
    el[b] = {"nodes": len(d), "with_elevation": int(d.elev.notna().sum()),
             "exactly_zero": int((d.elev == 0).sum()), "share_zero": round(float((d.elev == 0).mean()), 4),
             "min": None if d.elev.notna().sum() == 0 else float(d.elev.min()),
             "max": None if d.elev.notna().sum() == 0 else float(d.elev.max()),
             "median": None if d.elev.notna().sum() == 0 else float(d.elev.median())}
res["elevation"] = el
inc = {}
for k, d in list(E.groupby("kind")) + [("all", E)]:
    x = d.incline.dropna()
    inc[k] = {"edges": len(d), "with_incline": len(x), "share_with_incline": round(len(x) / len(d), 4),
              "exactly_zero": int((x == 0).sum()), "share_zero": round(float((x == 0).mean()), 4),
              "p01": round(float(x.quantile(.01)), 4), "p50_abs": round(float(x.abs().median()), 4), "p99": round(float(x.quantile(.99)), 4),
              "share_abs_over_5pct": round(float((x.abs() > .05).mean()), 4),
              "share_outside_wheelchair_limits": round(float(((x > .083) | (x < -.1)).mean()), 4)}
res["incline"] = inc
walk = E[E.kind.isin(["sidewalk", "crossing", "footway"]) & E.incline.notna()]
bins = [0, 2, 5, 10, 20, 50, 1e9]
res["incline_outside_limits_by_edge_length"] = {
    f"{lo} to {hi if hi < 1e9 else 'inf'} m": {"edges": len(d), "share_outside": round(float(((d.incline > .083) | (d.incline < -.1)).mean()), 4)}
    for lo, hi in itertools.pairwise(bins) for d in [walk[(walk.length >= lo) & (walk.length < hi)]] if len(d)}
res["incline_by_borough"] = {b: {"edges": len(d), "share_with_incline": round(float(d.incline.notna().mean()), 4),
                                 "share_zero": round(float((d.incline == 0).mean()), 4)}
                             for b, d in E[E.kind != "street"].groupby(E.borough.fillna("none"))}

# --- heights that are not heights, and grades that are not slopes -----------
# A plain edge does not climb at a staircase's pitch (1 in 2): the pipeline
# writes no incline there and marks the edge. A node all of whose edges are
# tunnel edges is underground and has no height. The terrain service writes
# "no data" as exactly 0.0, which is not a height.
zmap0 = N.set_index("id").elev
tun = E.structure == "tunnel"
only_tunnel = (set(E.u[tun]) | set(E.v[tun])) - (set(E.u[~tun]) | set(E.v[~tun]))
# The outline of a Pedestrian Zone is open ground, so a node on one is a
# tunnel's mouth, not its inside, and keeps its height.
on_a_zone = {n for w in Z.w for n in w}
no_inc = E[E.incline.isna()]
end_missing = zmap0.reindex(no_inc.u.values).isna().values | zmap0.reindex(no_inc.v.values).isna().values
reason = np.where(no_inc.unknown.notna(), "marked ext:incline_unknown",
                  np.where(no_inc.structure == "tunnel", "tunnel edge",
                           np.where(end_missing, "an end has no height", "other")))
res["heights"] = {
    "plain_edges_at_stair_pitch_or_steeper": int(((E.kind != "steps") & (E.incline.abs() >= 0.5)).sum()),
    "edges_with_incline_beyond_1": int((E.incline.abs() > 1).sum()),
    "edges_marked_incline_unknown": int(E.unknown.notna().sum()),
    "marked_by_kind": E[E.unknown.notna()].kind.value_counts().to_dict(),
    "marked_by_structure": E[E.unknown.notna()].structure.fillna("none").value_counts().to_dict(),
    "marked_edges_that_carry_an_incline": int((E.unknown.notna() & E.incline.notna()).sum()),
    "edges_without_incline": len(no_inc),
    "edges_without_incline_by_reason": pd.Series(reason).value_counts().to_dict(),
    "nodes_only_on_tunnel_edges": len(only_tunnel),
    "of_those_on_a_zone_outline": len(only_tunnel & on_a_zone),
    "nodes_inside_a_tunnel_with_a_height": int(N[N.id.isin(only_tunnel - on_a_zone)].elev.notna().sum()),
    "nodes_without_a_height": int(N.elev.isna().sum())}
# Each terrain node against its tile: is any of the four pixels it is
# interpolated from "no data", and if so, does its height match the blend
# with those zeros (the defect) or the pixels that hold data?
tiles = sorted((data / "raw/dem_nyc").glob("dem*.tif"))
if tiles:
    import rasterio
    T0 = N[N.elev_source.isna()]
    lon, lat, elev = T0.lon.values, T0.lat.values, T0.elev.values
    seen = np.zeros(len(T0), bool)
    stencil_has_nodata = np.zeros(len(T0), bool); blend = np.full(len(T0), np.nan); clean = np.full(len(T0), np.nan)
    for t in tiles:
        with rasterio.open(t) as src:
            b = src.bounds
            m = ~seen & (b.left <= lon) & (lon < b.right) & (b.bottom < lat) & (lat <= b.top)
            if not m.any():
                continue
            band = src.read(1).astype("float64")
            c, r = ~src.transform * (lon[m], lat[m])
            c, r = c - 0.5, r - 0.5
            c0 = np.clip(np.floor(c).astype(int), 0, band.shape[1] - 1); r0 = np.clip(np.floor(r).astype(int), 0, band.shape[0] - 1)
            c1 = np.clip(c0 + 1, 0, band.shape[1] - 1); r1 = np.clip(r0 + 1, 0, band.shape[0] - 1)
            fc_, fr = np.clip(c - c0, 0, 1), np.clip(r - r0, 0, 1)
            px = np.stack([band[r0, c0], band[r0, c1], band[r1, c0], band[r1, c1]])
            wt = np.stack([(1 - fr) * (1 - fc_), (1 - fr) * fc_, fr * (1 - fc_), fr * fc_])
            ok = px != 0.0
            stencil_has_nodata[m] = ~ok.all(axis=0)
            blend[m] = (px * wt).sum(axis=0)
            with np.errstate(invalid="ignore", divide="ignore"):
                clean[m] = (px * wt * ok).sum(axis=0) / (wt * ok).sum(axis=0)
            seen |= m
    near = stencil_has_nodata & ~np.isnan(elev)
    is_blend = near & (np.abs(elev - np.round(blend, 1)) < 0.05) & ~(np.abs(elev - np.round(clean, 1)) < 0.05)
    res["heights"]["terrain_no_data"] = {
        "terrain_nodes_checked": int(seen.sum()),
        "nodes_with_a_no_data_pixel_among_their_four": int(stencil_has_nodata.sum()),
        "of_those_with_no_height": int((stencil_has_nodata & np.isnan(elev)).sum()),
        "of_those_with_a_height": int(near.sum()),
        "heights_that_match_the_blend_with_no_data_zeros": int(is_blend.sum()),
        "nodes_in_a_tile_with_no_no_data_pixel_and_no_height": int((seen & ~stencil_has_nodata & np.isnan(elev)).sum())}

# --- structures: deck heights and their inclines ----------------------------
# Bridges and elevated ways take their height from LiDAR returns, not the
# terrain model. A walkway does not climb at 15% over 3 m or more, so such an
# edge touching a deck node is either a real change of level OSM joins by a
# plain edge (a station entrance without steps) or a wrong height.
deck = N[N.elev_source.notna()]
zmap = N.set_index("id").elev
T = E[(E.u.isin(deck.id) | E.v.isin(deck.id)) & (E.kind != "steps") & (E.structure != "tunnel")]
raw_grade = (zmap.reindex(T.v.values).values - zmap.reindex(T.u.values).values) / T.length.values
res["structure"] = {
    "edges_by_structure": E.structure.fillna("none").value_counts().to_dict(),
    "share_with_incline_by_structure": {k: round(float(d.incline.notna().mean()), 4) for k, d in E.groupby(E.structure.fillna("none"))},
    "nodes_by_elevation_source": N.elev_source.fillna("terrain model or none").value_counts().to_dict(),
    "structure_nodes_without_elevation": int(N[N.id.isin(set(E[E.structure.isin(["bridge", "elevated"])].u)
                                                            | set(E[E.structure.isin(["bridge", "elevated"])].v))].elev.isna().sum()),
    "edges_touching_a_deck_node": len(T),
    "of_those_3m_or_longer_and_steeper_than_15pct_raw": int(((T.length.values >= 3) & (np.abs(raw_grade) > 0.15)).sum()),
    "deck_elevation_m": {"min": float(deck.elev.min()) if len(deck) else None, "max": float(deck.elev.max()) if len(deck) else None}}

# --- pedestrian graph components -------------------------------------------
# A zone joins every node of its ring; its ring is enough for connectivity.
ZR = pd.DataFrame([(z.w[i], z.w[(i + 1) % len(z.w)]) for z in Z.itertuples() for i in range(len(z.w))], columns=["u", "v"])
P = E[E.kind != "street"]
PZ = pd.concat([P[["u", "v"]], ZR], ignore_index=True)
codes, uniq = pd.factorize(np.r_[PZ.u.values, PZ.v.values]); m = len(PZ)
k, lab = connected_components(coo_matrix((np.ones(m), (codes[:m], codes[m:])), shape=(len(uniq), len(uniq))), directed=False)
sizes = np.bincount(lab); order = np.argsort(-sizes); giant = order[0]
pn = pd.DataFrame({"id": uniq, "comp": lab}).merge(N[["id", "poly_boro"]], on="id", how="left")
comp = {"pedestrian_nodes": len(uniq), "pedestrian_edges": len(P), "zone_ring_edges": len(ZR), "components": int(k),
        "largest": int(sizes[giant]), "largest_share": round(float(sizes[giant] / len(uniq)), 4),
        "next_five": [int(sizes[i]) for i in order[1:6]],
        "components_of_10_or_more_nodes": int((sizes >= 10).sum()), "by_borough": {}}
for b, d in pn.groupby(pn.poly_boro.fillna("outside")):
    top = d.comp.value_counts()
    comp["by_borough"][b] = {"pedestrian_nodes": len(d), "in_citywide_largest": int((d.comp == giant).sum()),
                             "share_in_citywide_largest": round(float((d.comp == giant).mean()), 4),
                             "largest_component_of_this_borough_is_citywide_largest": bool(top.index[0] == giant),
                             "share_in_own_largest": round(float(top.iloc[0] / len(d)), 4)}
res["components"] = comp
node_comp = dict(zip(uniq, lab))

# Pedestrian edges whose two ends are in different boroughs: the joins.
pb = N.set_index("id").poly_boro
X = P.assign(bu=pb.reindex(P.u.values).values, bv=pb.reindex(P.v.values).values)
X = X[X.bu.notna() & X.bv.notna() & (X.bu != X.bv)]
joins = []
for (pair, name), d in X.assign(pair=[" and ".join(sorted(t)) for t in zip(X.bu, X.bv)]).groupby(["pair", X.name.fillna("(unnamed)")]):
    cs = {node_comp[a] for a in d.u} | {node_comp[b] for b in d.v}
    joins.append({"boroughs": pair, "name": name, "edges": len(d), "in_citywide_largest_component": bool(giant in cs),
                  "lon": round(float(d.x0.mean()), 5), "lat": round(float(d.y0.mean()), 5)})
res["borough_crossing_pedestrian_edges"] = {"edges": len(X), "by_pair": X.assign(pair=[" and ".join(sorted(t)) for t in zip(X.bu, X.bv)]).pair.value_counts().to_dict(),
                                            "named_crossings": sorted(joins, key=lambda r: (r["boroughs"], -r["edges"]))}

# --- curb ramps ------------------------------------------------------------
# The survey's ramps. OSM's own kerb nodes (from v0.3.7) are counted below.
curb = N[(N.barrier == "kerb") & N.ramp.notna()].copy()
zref = set(ZR.u)
ref = set(E.u) | set(E.v) | zref; pref = set(P.u) | set(P.v) | zref
cr = E[E.kind == "crossing"]; xref = set(cr.u) | set(cr.v)
raw = pd.DataFrame([f["properties"] for f in json.loads((data / "raw/nyc_dot_ramps/nyc_dot_ramps.geojson").read_text())["features"]])
raw = raw.rename(columns={"rampid": "RampID", "dws_conditions": "DWS_CONDITIONS"}).astype({"RampID": str}).set_index("RampID")
exp = {"Good Condition": "yes", "Defective": "yes", "Off Ramp - Good": "yes", "Off Ramp-Defective": "yes", "Missing": "no"}
want = curb.ramp.map(raw.DWS_CONDITIONS.map(exp))
got = curb.tactile
S = {555.0, 777.0, 888.0, 999.0}
res["curb"] = {
    "survey_rows": len(raw), "curb_nodes": len(curb), "distinct_ramp_ids": int(curb.ramp.nunique()),
    "ramp_ids_not_in_survey": int((~curb.ramp.isin(raw.index)).sum()),
    "survey_ramps_missing_from_file": len(set(raw.index) - set(curb.ramp)),
    "attached_to_any_edge": int(curb.id.isin(ref).sum()), "attached_to_pedestrian_edge": int(curb.id.isin(pref).sum()),
    "attached_to_crossing": int(curb.id.isin(xref).sum()),
    "share_attached_to_pedestrian_edge": round(float(curb.id.isin(pref).mean()), 4),
    "tactile_in_file": curb.tactile.fillna("untagged").value_counts().to_dict(),
    "survey_dws": raw.DWS_CONDITIONS.fillna("blank").value_counts().to_dict(),
    "tactile_agrees_with_survey": int(((want == got) | (want.isna() & got.isna())).sum()),
    "tactile_disagrees": int((~((want == got) | (want.isna() & got.isna()))).sum()),
    "nodes_with_sentinel_slope": int((curb.run.isin(S) | curb.cross.isin(S) | curb.counter.isin(S)).sum()),
    "counter_slope_over_100_pct": int((curb.counter.abs() > 100).sum()),
    "dws_condition": curb.dws.fillna("none").value_counts().to_dict(),
    "dws_condition_agrees_with_survey": int((curb.dws == curb.ramp.map(raw.DWS_CONDITIONS)).sum()),
    "with_running_slope": int(curb.run.notna().sum()),
    "running_within_1_in_12": int((curb.run.abs() <= 100 / 12).sum()),
    "cross_within_1_in_48": int((curb.cross.abs() <= 100 / 48).sum()), "with_cross_slope": int(curb.cross.notna().sum()),
    "crossing_edges": len(cr), "crossing_edges_with_curb_node": int((cr.u.isin(set(curb.id)) | cr.v.isin(set(curb.id))).sum()),
    "by_borough": {b: {"curb_nodes": len(d), "attached_to_pedestrian_edge": int(d.id.isin(pref).sum()),
                       "share": round(float(d.id.isin(pref).mean()), 4),
                       "tactile_yes": int((d.tactile == "yes").sum()), "tactile_no": int((d.tactile == "no").sum())}
                   for b, d in curb.groupby(curb.poly_boro.fillna("outside"))}}
res["nodes_not_on_any_edge"] = int((~N.id.isin(ref)).sum())
res["nodes_not_on_any_edge_by_source"] = N[~N.id.isin(ref)].source.fillna("none").value_counts().to_dict()
res["nodes_only_on_a_zone_ring"] = int((N.id.isin(zref) & ~N.id.isin(set(E.u) | set(E.v))).sum())
res["curb"]["attached_only_through_a_zone_ring"] = int((curb.id.isin(zref) & ~curb.id.isin(set(E.u) | set(E.v))).sum())
res["curb"]["source_on_attached_ramps"] = curb[curb.id.isin(ref)].source.fillna("none").value_counts().to_dict()

# --- v0.3.7: where a ramp sits, OSM's kerbs and elevators, streets' sidewalks, shared paths
# A crossing's ends are the nodes where it meets a sidewalk, footway or zone
# ring. A surveyed ramp should sit on one; up to v0.3.6 three in ten attached
# ramps sat on a sidewalk vertex beside the crossing instead.
walk_nodes = set(P[P.kind != "crossing"].u) | set(P[P.kind != "crossing"].v) | zref
cr_ends = xref & walk_nodes
surveyed = curb[curb.ramp.notna()]
att = surveyed[surveyed.id.isin(ref)]
res["ramp_position"] = {
    "surveyed_ramps_attached": len(att), "on_a_crossing_node": int(att.id.isin(xref).sum()),
    "on_a_crossing_end": int(att.id.isin(cr_ends).sum()), "on_no_crossing": int((~att.id.isin(xref)).sum()),
    "share_on_a_crossing_end": round(float(att.id.isin(cr_ends).mean()), 4) if len(att) else None,
    "crossing_ends": len(cr_ends), "crossing_ends_with_a_surveyed_ramp": int(pd.Index(list(cr_ends)).isin(att.id).sum()),
    "by_borough": {b: {"attached": len(d), "on_a_crossing_end": int(d.id.isin(cr_ends).sum()),
                       "share": round(float(d.id.isin(cr_ends).mean()), 4)}
                   for b, d in att.groupby(att.poly_boro.fillna("outside"))}}
osm_kerb = N[(N.barrier == "kerb") & N.ramp.isna()]
res["osm_kerbs"] = {
    "curb_nodes_from_osm_only": len(osm_kerb), "by_kerb": osm_kerb.kerb.fillna("none (generic curb)").value_counts().to_dict(),
    "with_tactile_paving": int(osm_kerb.tactile.notna().sum()), "attached_to_any_edge": int(osm_kerb.id.isin(ref).sum()),
    "on_a_crossing_end": int(osm_kerb.id.isin(cr_ends).sum()),
    "surveyed_ramps_on_an_osm_kerb_node": int((surveyed.osm_kerb.notna() | surveyed.osm_tactile.notna()).sum()),
    "osm_kerb_where_the_survey_has_a_ramp": surveyed.osm_kerb.fillna("no value").value_counts().to_dict(),
    "of_those_disagreeing_with_the_survey_kerb": int((surveyed.osm_kerb.notna() & (surveyed.osm_kerb != surveyed.kerb)).sum()),
    "osm_tactile_where_the_survey_has_a_ramp": surveyed.osm_tactile.fillna("no value").value_counts().to_dict(),
    "of_those_disagreeing_with_the_survey_tactile": int((surveyed.osm_tactile.notna() & surveyed.tactile.notna() & (surveyed.osm_tactile != surveyed.tactile)).sum()),
    "surveyed_ramps_with_osm_tactile_and_no_survey_value": int((surveyed.osm_tactile.notna() & surveyed.tactile.isna()).sum()),
    "sources_of_curb_nodes": N[N.barrier == "kerb"].source.fillna("none").value_counts().to_dict()}
lift = N[N.osm_highway == "elevator"]
lift_edges = E[E.u.isin(lift.id) | E.v.isin(lift.id)]
res["elevators"] = {"nodes": len(lift), "attached": int(lift.id.isin(ref).sum()), "edges_at_an_elevator": len(lift_edges),
                    "of_those_with_an_incline": int(lift_edges.incline.notna().sum()),
                    "of_those_marked_unknown": int(lift_edges.unknown.notna().sum())}
st = E[E.kind == "street"]
res["street_sidewalk_tags"] = {
    "street_edges": len(st), "by_value": st.sidewalk.fillna("untagged").value_counts().to_dict(),
    "share_tagged": round(float(st.sidewalk.notna().mean()), 4),
    "walkable_for_the_wheelchair_profile": int(st.sidewalk.isin(["both", "left", "right", "yes"]).sum()),
    "by_borough": {b: d.sidewalk.fillna("untagged").value_counts().to_dict() for b, d in st.groupby(st.borough.fillna("none"))}}
sp = E[E.osm_highway.isin(["cycleway", "track"])]
res["shared_paths"] = {"edges": len(sp), "by_osm_highway_and_foot": {f"{h}|{f}": n for (h, f), n in sp.groupby([sp.osm_highway, sp.foot.fillna("no tag")]).size().items()},
                       "km_one_direction_with_no_foot_tag": round(float(sp[sp.foot.isna()].length.sum() / 2000), 1)}

# --- widths ----------------------------------------------------------------
sw = E[(E.kind == "sidewalk")]
res["width"] = {"sidewalk_edges": len(sw), "with_width": int(sw.width.notna().sum()),
                "edges_with_width_0_or_less": int((E.width <= 0).sum()),
                "median_m": round(float(sw.width.median()), 2),
                "by_borough": {b: {"with_width": int(d.width.notna().sum()), "median_m": round(float(d.width.median()), 2)}
                               for b, d in sw.groupby(sw.borough.fillna("none"))}}
plan = gpd.read_file(data / "clean/nyc_planimetric_sidewalks.geojson").to_crs(32618)
res["planimetric_polygons"] = len(plan)
osm_sw = sw[(sw.source == "osm_walk") & sw.width.notna() & (sw.npts == 2)]
rng = np.random.default_rng(7)
tr = Transformer.from_crs(4326, 32618, always_xy=True)
sidx = plan.sindex; rows = []
for b, d in osm_sw.groupby("borough"):
    take = d.iloc[rng.choice(len(d), min(1500, len(d)), replace=False)]
    for r in take.itertuples():
        x0, y0 = tr.transform(r.x0, r.y0); x1, y1 = tr.transform(r.x1, r.y1)
        L = math.hypot(x1 - x0, y1 - y0)
        if L < 1:
            continue
        mx, my = (x0 + x1) / 2, (y0 + y1) / 2; nx_, ny_ = -(y1 - y0) / L, (x1 - x0) / L
        cut = LineString([(mx - 30 * nx_, my - 30 * ny_), (mx + 30 * nx_, my + 30 * ny_)]); mid = Point(mx, my)
        for jx in sidx.query(mid, predicate="within"):
            inter = plan.geometry.iloc[jx].intersection(cut)
            parts = list(inter.geoms) if hasattr(inter, "geoms") else [inter]
            chord = [q for q in parts if q.geom_type == "LineString" and q.distance(mid) < 1e-6]
            if chord and chord[0].length < 29:
                rows.append((b, r.id, chord[0].length, r.width)); break
W = pd.DataFrame(rows, columns=["borough", "id", "transect", "width"])
W.to_csv(out_path.with_suffix(".width_transects.csv"), index=False)
def wsum(d):
    return {"n": len(d), "median_transect_m": round(float(d.transect.median()), 2), "median_width_m": round(float(d.width.median()), 2),
            "median_abs_error_m": round(float((d.width - d.transect).abs().median()), 2),
            "median_ratio": round(float((d.width / d.transect).median()), 2)}
res["width_vs_transect"] = {"all": wsum(W), **{b: wsum(d) for b, d in W.groupby("borough")}}

# --- gap-fill ---------------------------------------------------------------
gf = E[E.source == "nyc_planimetric_sidewalks"]
gp = set(zip(gf.u, gf.v))
sidecar = osw.with_name("nyc-gapfill-sidewalks.geojson")
res["gap_fill"] = {"edges_in_graph": len(gf), "segments": len(gf) // 2, "with_reverse": int(sum((b, a) in gp for a, b in gp)),
                   "km_one_direction": round(float(gf.length.sum() / 2000), 1),
                   "by_borough": gf.borough.fillna("none").value_counts().to_dict(),
                   "ends_on_an_osm_node": int((gf.u.isin(set(E[E.source == "osm_walk"].u) | set(E[E.source == "osm_walk"].v))).sum()),
                   "sidecar_file": str(sidecar) if sidecar.exists() else None,
                   "sidecar_features": len(json.loads(sidecar.read_text())["features"]) if sidecar.exists() else None}
out_path.with_suffix(".tables.pkl").write_bytes(pickle.dumps((N, E)))
out_path.write_text(json.dumps(res, indent=1, default=str))
print(json.dumps({k: v for k, v in res.items() if k not in ("borough_crossing_pedestrian_edges",)}, indent=1, default=str)[:6000])
failed = failures(res)
for line in failed:
    print("FAIL", line)
sys.exit(1 if failed else 0)
