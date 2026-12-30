"""Checks for the v0.3.8 fixes: a street's sidewalk side follows the edge's
direction, per-side sidewalk keys win over sidewalk=*, foot=private is not
walked, an elevator OSM closes to wheelchairs is refused, a crossing that
ends on a raised kerb is not ramped, a ramp carries its survey date, a kerb
tag on a crossing node is not a curb, the topology report counts the merged
graph, the validator ZIP is the same bytes every time, the build gate, and
what Stage 1 keeps and names itself as.

Run: python tests/test_v038.py
"""

import hashlib
import importlib.util
import json
import os
import sys
import tempfile
from pathlib import Path

import geopandas as gpd
import osmnx as ox
import pandas as pd
import yaml
from shapely.geometry import LineString, Point

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "validators"))
import osw_to_osm
import osw_to_unweaver
import snap_endpoints

from pipeline.stages import acquire, assemble, schema_map

M = 1 / 111320      # one metre of latitude, in degrees


def _street(**tags):
    """One two-way residential street as OSMnx gives it: the edge drawn the
    way's way, and its reversed twin."""
    a, b = (-73.95, 40.65), (-73.95, 40.651)
    rows = [{"key": 0, "osmid": 7, "highway": "residential", "reversed": False, **tags},
            {"key": 0, "osmid": 7, "highway": "residential", "reversed": True, **tags}]
    return a, b, gpd.GeoDataFrame(rows, geometry=[LineString([a, b]), LineString([b, a])], crs="EPSG:4326")


def _by_start(streets, keys=("ext:sidewalk", "ext:sidewalk_left", "ext:sidewalk_right")):
    """{an edge's first coordinate: its sidewalk fields, None where absent}."""
    get = lambda r, k: None if k not in streets.columns or r[k] != r[k] or r[k] is None else r[k]
    return {r.geometry.coords[0]: tuple(get(r, k) for k in keys) for _, r in streets.iterrows()}


def test_a_sidewalk_side_follows_the_direction_of_the_edge():
    # Walking the way as drawn the sidewalk is on the left; walking it the
    # other way the same sidewalk is on the right.
    a, b, osm = _street(sidewalk="left")
    got = _by_start(schema_map._osm_edges_to_osw(osm, "test", {})[3])
    assert got[a][0] == "left" and got[b][0] == "right", got
    # The raw sides swap with it.
    a, b, osm = _street(**{"sidewalk:left": "separate", "sidewalk:right": "yes"})
    got = _by_start(schema_map._osm_edges_to_osw(osm, "test", {})[3])
    assert got[a] == ("right", "separate", "yes") and got[b] == ("left", "yes", "separate"), got
    # A value with no side in it is the same both ways.
    a, b, osm = _street(sidewalk="both")
    assert {v[0] for v in _by_start(schema_map._osm_edges_to_osw(osm, "test", {})[3]).values()} == {"both"}


def test_the_reverse_copy_of_a_one_way_street_has_the_other_side():
    a, b, osm = _street(sidewalk="right")
    got = _by_start(schema_map._osm_edges_to_osw(osm.iloc[[0]], "test", {})[3])
    assert got == {a: ("right", None, None), b: ("left", None, None)}, got


def test_the_osm_export_writes_the_side_for_the_way_it_writes():
    # The two directed edges of one street; the export writes one way, in the
    # direction of the first, with that edge's side.
    a, b = [-73.95, 40.65], [-73.95, 40.651]
    point = lambda i, c: {"type": "Feature", "geometry": {"type": "Point", "coordinates": c}, "properties": {"_id": i}}
    edge = lambda i, u, v, c, side: {"type": "Feature", "geometry": {"type": "LineString", "coordinates": c},
                                     "properties": {"_id": i, "_u_id": u, "_v_id": v, "highway": "residential", "ext:sidewalk": side}}
    for order in ([edge("ab", "a", "b", [a, b], "left"), edge("ba", "b", "a", [b, a], "right")],
                  [edge("ba", "b", "a", [b, a], "right"), edge("ab", "a", "b", [a, b], "left")]):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "out.osm.pbf"
            osw_to_osm.convert([point("a", a), point("b", b)] + order, out)
            import osmium
            ways = [(dict(o.tags), [n.ref for n in o.nodes]) for o in osmium.FileProcessor(str(out)) if o.is_way()]
        assert len(ways) == 1
        tags, refs = ways[0]
        # Node 1 is a, node 2 is b: left of a to b is right of b to a.
        assert (tags["sidewalk"], refs) in (("left", [1, 2]), ("right", [2, 1])), ways


def test_per_side_sidewalk_keys_win_over_the_general_tag():
    tags = lambda **t: schema_map._sidewalk_tags({k.replace("_", ":"): v for k, v in t.items()})
    assert tags(sidewalk="both", sidewalk_both="separate")["ext:sidewalk"] == "separate"
    assert tags(sidewalk="both", sidewalk_left="no")["ext:sidewalk"] == "right", "the general tag speaks for the other side"
    assert tags(sidewalk="no", sidewalk_right="yes")["ext:sidewalk"] == "right"
    assert tags(sidewalk="both") == {"ext:sidewalk": "both"} and tags(sidewalk="yes") == {"ext:sidewalk": "yes"}
    # A side value the fold cannot read leaves the general tag standing.
    assert tags(sidewalk="left", sidewalk_right="lane")["ext:sidewalk"] == "both"
    assert tags(sidewalk="left", sidewalk_right="unknown")["ext:sidewalk"] == "left"


def test_foot_private_is_not_walked():
    custom = yaml.safe_load((ROOT / "config/sources.yaml").read_text())["sources"]["osm_walk"]["retrieval"]["custom_filter"]
    assert " " not in custom, "the filter must stay on one line"
    tests = acquire._parse_filter(custom)
    assert not acquire._way_passes({"highway": "footway", "foot": "private"}, tests)
    assert not acquire._way_passes({"highway": "footway", "foot": "no"}, tests)
    assert acquire._way_passes({"highway": "footway", "access": "no", "foot": "designated"}, tests), "the Queensboro walkway"
    assert acquire._way_passes({"highway": "footway", "access": "customers"}, tests)
    assert acquire._way_passes({"highway": "footway"}, tests)


def test_an_elevator_keeps_the_tags_that_say_who_can_use_it():
    assert {"wheelchair", "access", "indoor"} <= set(acquire.EXTRA_NODE_TAGS)
    nodes = gpd.GeoDataFrame({
        "_id": list("abc"), "highway": ["elevator", "elevator", "crossing"],
        "wheelchair": ["No", None, "no"], "access": ["private", None, "private"], "indoor": ["yes", None, "yes"]},
        geometry=[Point(0, i) for i in range(3)], crs="EPSG:4326")
    out = assemble._osm_node_tags(nodes).set_index("_id")
    assert (out.loc["a", "ext:osm_wheelchair"], out.loc["a", "ext:osm_access"], out.loc["a", "ext:osm_indoor"]) == ("no", "private", "yes")
    # An elevator with no such tag has none, and no other node carries them.
    for i in "bc":
        assert out.loc[i, ["ext:osm_wheelchair", "ext:osm_access", "ext:osm_indoor"]].isna().all(), out.loc[i]


def _layer(feats):
    """The Unweaver layer osw_to_unweaver writes for these features, by edge id."""
    with tempfile.TemporaryDirectory() as tmp:
        Path(tmp, "in.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": feats}))
        argv, sys.argv = sys.argv, ["x", "--input", f"{tmp}/in.geojson", "--output-layer", f"{tmp}/layer.geojson",
                                    "--output-region", f"{tmp}/region.geojson"]
        try:
            osw_to_unweaver.main()
        finally:
            sys.argv = argv
        return {f["properties"]["fid"]: f["properties"] for f in json.loads(Path(tmp, "layer.geojson").read_text())["features"]}


def _node(i, y, **props):
    return {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-74.0, 40.7 + y * M]}, "properties": {"_id": i, **props}}


def _edge(i, u, v, y0, y1, **props):
    return {"type": "Feature", "geometry": {"type": "LineString", "coordinates": [[-74.0, 40.7 + y0 * M], [-74.0, 40.7 + y1 * M]]},
            "properties": {"_id": i, "_u_id": u, "_v_id": v, "highway": "footway", **props}}


def _cost():
    spec = importlib.util.spec_from_file_location("cost_wheelchair", ROOT / "unweaver-project/cost-wheelchair.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.cost_fun_generator(None)


def test_the_wheelchair_profile_refuses_an_elevator_osm_closes():
    lift = {"ext:osm_highway": "elevator"}
    feats = [_node("a", 0), _node("no", 10, **lift, **{"ext:osm_wheelchair": "no"}),
             _node("private", 20, **lift, **{"ext:osm_access": "private"}),
             _node("open", 30, **lift, **{"ext:osm_wheelchair": "yes"}), _node("bare", 40, **lift),
             # wheelchair=no on a node that is not an elevator closes nothing here.
             _node("other", 50, **{"ext:osm_wheelchair": "no"}),
             _edge("e1", "a", "no", 0, 10), _edge("e2", "no", "private", 10, 20), _edge("e3", "private", "open", 20, 30),
             _edge("e4", "open", "bare", 30, 40), _edge("e5", "bare", "other", 40, 50)]
    layer = _layer(feats)
    assert [layer[e]["elevator_barred"] for e in ("e1", "e2", "e3", "e4", "e5")] == [1, 1, 1, 0, 0]
    cost = _cost()
    edge = {"subclass": "footway", "footway": None, "curbramps": 0, "incline": None, "incline_unknown": 0, "length": 5.0}
    assert cost("u", "v", {**edge, "elevator_barred": 1}) is None
    assert cost("u", "v", {**edge, "elevator_barred": 0}) == 5.0
    assert cost("u", "v", edge) == 5.0, "a layer with no such field refuses no elevator"


def test_a_crossing_that_ends_on_a_raised_kerb_is_not_ramped():
    # Sidewalk s - a, crossing a - b, sidewalk b - t. A lowered kerb node r
    # sits 3 m along the sidewalk from a, in reach of it; b has its own ramp.
    xy = {"s": (0, 0), "r": (0, 7 * M), "a": (0, 10 * M), "b": (0, 22 * M), "t": (0, 32 * M)}
    e = lambda i, u, v, footway=None: {"type": "Feature", "geometry": {"type": "LineString", "coordinates": [xy[u], xy[v]]},
                                        "properties": {"_id": i, "_u_id": u, "_v_id": v, "highway": "footway", "footway": footway}}
    feats = [e("e1", "s", "r"), e("e2", "r", "a"), e("c", "a", "b", "crossing"), e("e3", "b", "t")]
    ramped = osw_to_unweaver.crossings_with_ramps
    assert ramped(feats, {"r", "b"}, xy, 5.0) == {"c"}, "a plain end takes the ramp beside it"
    assert ramped(feats, {"r", "b"}, xy, 5.0, raised_ids={"a"}) == set(), "an end mapped as a raised kerb does not"
    # Through the converter: a's own node says kerb=raised.
    point = lambda i, **p: {"type": "Feature", "geometry": {"type": "Point", "coordinates": list(xy[i])}, "properties": {"_id": i, **p}}
    nodes = [point("s"), point("r", barrier="kerb", kerb="lowered"), point("a", barrier="kerb", kerb="raised"),
             point("b", barrier="kerb", kerb="lowered"), point("t")]
    assert _layer(nodes + feats)["c"]["curbramps"] == 0
    # A surveyed ramp that landed on the OSM kerb node: the node's kerb is
    # the survey's (lowered) and OSM's raised is beside it. That end is ramped.
    nodes[2] = point("a", barrier="kerb", kerb="lowered", **{"ext:osm_kerb": "raised", "ext:ramp_id": "1"})
    assert _layer(nodes + feats)["c"]["curbramps"] == 1
    # The OSM export follows the same rule.
    nodes[2] = point("a", barrier="kerb", kerb="raised")
    assert osw_to_osm.kerb_tags(nodes + feats)["a"]["kerb"] == "raised"


def test_a_ramp_carries_the_date_the_survey_captured_it():
    ramps = gpd.GeoDataFrame({"rampid": ["1", "2", "3"], "geocyclora": ["2018-03-27T00:00:00", None, "not a date"]},
                             geometry=[Point(-74 + i * 1e-4, 40.7) for i in range(3)], crs="EPSG:4326")
    out = schema_map._ramps_to_curb_nodes(ramps, "test", {})
    assert out["ext:survey_date"].tolist()[0] == "2018-03-27"
    assert out["ext:survey_date"].isna().tolist() == [False, True, True]
    # The date stays on the node when the ramp is merged onto an OSM vertex.
    assert "ext:survey_date" in assemble.CURB_FIELDS
    osm = gpd.GeoDataFrame({"_id": ["n"], "ext:source": ["osm_walk"]}, geometry=[Point(-74, 40.7)], crs="EPSG:4326")
    ramp = out.iloc[[0]].assign(_id="n")
    merged = assemble._dedup_nodes(gpd.GeoDataFrame(pd.concat([osm, ramp], ignore_index=True), geometry="geometry", crs="EPSG:4326"))
    assert len(merged) == 1 and merged.iloc[0]["ext:survey_date"] == "2018-03-27" and merged.iloc[0]["_id"] == "n"


def test_a_kerb_tag_on_a_crossing_node_is_not_a_curb():
    nodes = gpd.GeoDataFrame({
        "_id": list("abcd"),
        "highway": ["crossing", "traffic_signals", "crossing", None],
        "barrier": [None, None, "kerb", None],
        "kerb": ["lowered", "flush", "lowered", "lowered"],
        "tactile_paving": ["yes", None, None, None]},
        geometry=[Point(0, i) for i in range(4)], crs="EPSG:4326")
    out = assemble._osm_node_tags(nodes).set_index("_id")
    # kerb=* on the node where a crossing meets the centreline describes the
    # crossing's ends, not a kerb in the roadway.
    assert out.loc[["a", "b"], ["barrier", "kerb", "tactile_paving"]].isna().all().all(), out
    # barrier=kerb says a kerb is at that point; kerb=* on a plain node too.
    assert list(out.loc[["c", "d"], "kerb"]) == ["lowered", "lowered"] and list(out.loc[["c", "d"], "barrier"]) == ["kerb", "kerb"]


def test_the_topology_report_counts_the_graph_after_the_endpoint_merge():
    # Two sidewalks 1 m apart: the staged frames hold two components, the
    # merged edges one. A street is not a pedestrian edge.
    line = LineString([(0, 0), (0, 1)])
    staged = gpd.GeoDataFrame({"_id": ["s1", "s2"], "_u_id": ["a", "c"], "_v_id": ["b", "d"]}, geometry=[line, line], crs="EPSG:4326")
    streets = gpd.GeoDataFrame({"_id": ["r"], "_u_id": ["d"], "_v_id": ["z"]}, geometry=[line], crs="EPSG:4326")
    merged = gpd.GeoDataFrame(pd.concat([staged.assign(_u_id=["a", "b"]), streets], ignore_index=True), geometry="geometry", crs="EPSG:4326")
    walked = assemble._pedestrian_edges(merged, streets)
    assert list(walked["_id"]) == ["s1", "s2"] and list(walked["_u_id"]) == ["a", "b"]
    with tempfile.TemporaryDirectory() as tmp:
        assemble._topology_report(walked, None, Path(tmp), 3)
        assert "- Connected components: 1" in Path(tmp, "topology_report.md").read_text()
        assemble._topology_report(staged, None, Path(tmp), 3)
        assert "- Connected components: 2" in Path(tmp, "topology_report.md").read_text()


def test_the_validator_zip_is_the_same_bytes_whenever_it_is_written():
    with tempfile.TemporaryDirectory() as tmp:
        paths = []
        for name in ("nyc.nodes.geojson", "nyc.edges.geojson"):
            paths.append(Path(tmp) / name)
            paths[-1].write_text(json.dumps({"features": [name] * 50}))
        snap_endpoints.write_zip(Path(tmp) / "a.zip", paths)
        for p in paths:                 # the same files, written on another day
            os.utime(p, (1_000_000_000, 1_000_000_000))
        snap_endpoints.write_zip(Path(tmp) / "b.zip", paths)
        digest = lambda n: hashlib.sha256(Path(tmp, n).read_bytes()).hexdigest()
        assert digest("a.zip") == digest("b.zip")
        import zipfile
        with zipfile.ZipFile(Path(tmp) / "a.zip") as zf:
            assert zf.namelist() == [p.name for p in paths]
            assert all(i.date_time == (1980, 1, 1, 0, 0, 0) for i in zf.infolist())
            assert zf.read("nyc.edges.geojson") == paths[1].read_bytes()


def _checks():
    """A build that passes: the shape of post_build_checks.py's JSON, with v0.3.7's values."""
    share = lambda s: {"share_in_citywide_largest": s}
    return {"elevation": {"MN": {"share_zero": 0.0001}, "SI": {"share_zero": 0.0}, "all": {"share_zero": 0.0}},
            "components": {"by_borough": {"MN": share(0.896), "BK": share(0.9647), "SI": share(0.0), "outside": share(0.0)}},
            "gap_fill": {"edges_in_graph": 0, "sidecar_features": 2348},
            "form": {"edge_ends_off_their_node": 0, "coordinates_over_7_decimals": 0, "edges_over_500m": 86},
            "curb": {"nodes_with_sentinel_slope": 0},
            "one_direction_only": {}}


def test_the_build_gate_fails_a_build_the_validator_would_pass():
    import gate
    assert gate.failures(_checks()) == [], "Staten Island at 0% is not a failure"
    broken = [("elevation", lambda c: c["elevation"].update(BK={"share_zero": 0.8})),
              ("components", lambda c: c["components"]["by_borough"]["BK"].update(share_in_citywide_largest=0.0)),
              ("gap_fill", lambda c: c["gap_fill"].update(edges_in_graph=4640)),
              ("form", lambda c: c["form"].update(edge_ends_off_their_node=3)),
              ("form", lambda c: c["form"].update(coordinates_over_7_decimals=1)),
              ("curb", lambda c: c["curb"].update(nodes_with_sentinel_slope=2)),
              ("one_direction_only", lambda c: c["one_direction_only"].update(street=12)),
              ("curb", lambda c: c.pop("curb")),              # a check that never ran is not a pass
              ("form", lambda c: c["form"].pop("edge_ends_off_their_node"))]
    for name, breaks in broken:
        checks = _checks()
        breaks(checks)
        failed = gate.failures(checks)
        assert len(failed) == 1 and failed[0].startswith(name + ":"), (name, failed)


def test_stage_one_names_itself_to_nominatim_and_records_where_the_boroughs_came_from():
    # Socrata fails, so the boundaries come from the geocoder. No network:
    # the geocoder is replaced, and writes a cache file as OSMnx does.
    square = gpd.GeoDataFrame({"name": ["x"]}, geometry=[Point(-74, 40.7).buffer(0.01)], crs="EPSG:4326")
    seen = {}
    with tempfile.TemporaryDirectory() as tmp:
        def geocode(query, fresh):
            seen["agent"] = ox.settings.http_user_agent
            if fresh:
                Path(tmp, "cache", "answer.json").write_text("{}")
            return square.copy()
        def fail(*a, **k):
            raise RuntimeError("404")
        keep = (ox.geocode_to_gdf, acquire._socrata_fetch_all, ox.settings.cache_folder, ox.settings.http_user_agent)
        Path(tmp, "cache").mkdir()
        ox.settings.cache_folder, acquire._socrata_fetch_all = str(Path(tmp, "cache")), fail
        cfg = {"retrieval": {"domain": "d", "dataset_id": "i", "geometry_field": "g", "fallback_queries": ["Queens, New York"]}}
        try:
            for fresh in (True, False):
                ox.geocode_to_gdf = lambda q, fresh=fresh: geocode(q, fresh)
                manifest = {}
                acquire.acquire_boroughs(cfg, Path(tmp), None, manifest)
                entry = manifest["nyc_boroughs"]
                assert entry["method"] == "osmnx_geocode" and entry["from_osmnx_cache"] is (not fresh), entry
                assert entry["content_hash"] == hashlib.sha256(Path(tmp, "boroughs.geojson").read_bytes()).hexdigest()
        finally:
            ox.geocode_to_gdf, acquire._socrata_fetch_all, ox.settings.cache_folder, ox.settings.http_user_agent = keep
    assert seen["agent"].startswith("opensidewalks-nyc/"), seen


def test_the_schema_is_pinned_to_the_version_the_build_writes():
    cfg = yaml.safe_load((ROOT / "config/build.yaml").read_text())
    assert f"/OpenSidewalks-Schema/{cfg['osw_schema_version']}/" in cfg["osw_schema_url"], cfg["osw_schema_url"]


def test_pandas_and_numpy_are_declared_and_the_dead_modules_are_gone():
    import tomllib
    deps = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["dependencies"]
    names = {d.split(">")[0].split("[")[0] for d in deps}
    assert {"pandas", "numpy"} <= names, names
    assert not (ROOT / "pipeline/sources").exists() and not (ROOT / "pipeline/utils/export_binary.py").exists()
    assert "nyc_address_points" not in yaml.safe_load((ROOT / "config/sources.yaml").read_text())["sources"]


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
