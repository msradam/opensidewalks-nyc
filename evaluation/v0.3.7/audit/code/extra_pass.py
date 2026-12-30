"""Second streaming pass: extra counters. usage: extra_pass.py <zip> <member>"""
import json, sys
from collections import Counter
from stream_count import opener, features, clean
path, member = sys.argv[1], sys.argv[2]
c = Counter(); cls = Counter(); mark = Counter(); struct = Counter(); surf = Counter(); foot = Counter(); unk = Counter(); noinc = Counter()
with opener(path, member) as fh:
    for kind, raw in features(fh):
        if kind == "head": continue
        p = json.loads(clean(raw))["properties"]
        if member.endswith("nodes.geojson"):
            k, t = "ext:osm_kerb" in p, "ext:osm_tactile_paving" in p
            if "ext:ramp_id" in p:
                c[("ramp", "osm_kerb" if k else "-", "osm_tactile" if t else "-")] += 1
            elif k or t:
                c[("non-ramp with ext:osm_*",)] += 1
            if p.get("ext:source") == "osm_walk" and p.get("barrier") == "kerb":
                c[("osm kerb node", "tactile" if "tactile_paving" in p else "no tactile")] += 1
            if "ext:running_slope_pct" in p: c[("running_slope",)] += 1
            if "ext:cross_slope_pct" in p: c[("cross_slope",)] += 1
        else:
            hw, fw = p.get("highway"), p.get("footway")
            kindname = fw if fw in ("sidewalk", "crossing") else hw
            cls[(kindname, p.get("ext:osm_highway"), "foot" if "foot" in p else "no foot")] += 1
            if fw == "crossing": mark[p.get("crossing:markings")] += 1
            struct[p.get("ext:structure")] += 1
            if "surface" in p: surf[p["surface"]] += 1
            if "foot" in p: foot[("road" if hw not in ("footway","steps","pedestrian") else "ped", p["foot"])] += 1
            if p.get("ext:incline_unknown"): unk[(kindname, p.get("ext:structure"))] += 1
            if "incline" not in p: noinc[(p.get("ext:structure"), p.get("ext:incline_unknown"))] += 1
for name, d in (("c", c), ("class_x_osm_highway", cls), ("crossing_markings", mark), ("structure", struct), ("surface", surf), ("foot", foot), ("unknown_by_kind_structure", unk), ("no_incline", noinc)):
    if d: print(name, json.dumps({str(k): v for k, v in d.most_common(45)}, indent=0).replace("\n", " "))
