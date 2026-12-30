"""Streaming counters for OSW GeoJSON files written on a single line.

Reads 8 MB chunks, splits on the feature separator, parses one feature at a
time, keeps only counters. Never holds the file in memory.

usage: stream_count.py <path> [zip-member] [--ramp-ids FILE] [--light]
  path ending .zip needs a member name; path ending .gz is gunzipped.
  --light: no JSON parse, count by geometry type only.
"""
import gzip
import json
import statistics
import sys
import zipfile
from array import array
from collections import Counter

SEP = b'{"type":"Feature",'


def opener(path, member):
    if path.endswith(".zip"):
        return zipfile.ZipFile(path).open(member)
    if path.endswith(".gz"):
        return gzip.open(path, "rb")
    return open(path, "rb")


def features(fh):
    buf = b""
    first = True
    while True:
        chunk = fh.read(8 << 20)
        if not chunk:
            break
        buf += chunk
        parts = buf.split(SEP)
        buf = parts.pop()
        if first and parts:
            yield "head", parts.pop(0)
            first = False
        for p in parts:
            yield "feat", p
        if not first:
            buf = SEP + buf if False else buf  # separator already consumed
    yield "feat", buf  # last feature plus closing brackets


def clean(raw):
    s = raw.rstrip()
    while s and s[-1:] in b",]}\n ":
        # strip trailing comma or the collection's closing "]}"; then restore
        s = s[:-1]
    # raw feature body always ends with "}}" (properties + feature)
    return SEP + s + b"}}"


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    light = "--light" in sys.argv
    ramp_file = None
    if "--ramp-ids" in sys.argv:
        ramp_file = sys.argv[sys.argv.index("--ramp-ids") + 1]
        args.remove(ramp_file)
    path = args[0]
    member = args[1] if len(args) > 1 else None

    c = Counter()
    keys = Counter()
    cls = Counter()
    by = {k: Counter() for k in (
        "geom", "source", "borough", "kerb", "barrier", "tactile", "osm_highway",
        "ext_sidewalk", "elev_source", "osm_kerb", "incline_unknown", "brunnel",
        "node_class", "sidewalk_by_borough", "ramp_borough", "pipeline_version",
        "steep", "kerb_source")}
    widths = array("f")
    ramp_ids = set()
    want_ramps = None
    seen_ramp_endpoint = set()
    if ramp_file and member and "edges" in member:
        want_ramps = set(open(ramp_file).read().split())
    head = b""
    bad = 0

    with opener(path, member) as fh:
        for kind, raw in features(fh):
            if kind == "head":
                head = raw
                continue
            c["features"] += 1
            if light:
                i = raw.find(b'"geometry":{"type":"')
                by["geom"][raw[i + 20: i + 40].split(b'"')[0].decode()] += 1
                continue
            try:
                f = json.loads(clean(raw))
            except Exception:
                bad += 1
                if bad <= 3:
                    sys.stderr.write("BAD %r ... %r\n" % (raw[:120], raw[-120:]))
                continue
            g = f["geometry"]["type"]
            p = f["properties"]
            by["geom"][g] += 1
            for k in p:
                keys[(g, k)] += 1
            by["source"][(g, p.get("ext:source"))] += 1
            by["borough"][(g, p.get("ext:borough"))] += 1
            by["pipeline_version"][p.get("ext:pipeline_version")] += 1
            if g == "Point":
                if "ext:elevation_m" in p:
                    c["node_with_elevation"] += 1
                    if p["ext:elevation_m"] == 0:
                        c["node_elevation_exactly_0"] += 1
                else:
                    c["node_without_elevation"] += 1
                by["elev_source"][p.get("ext:elevation_source")] += 1
                by["barrier"][p.get("barrier")] += 1
                if p.get("barrier") == "kerb" or "kerb" in p:
                    by["kerb"][(p.get("barrier"), p.get("kerb"))] += 1
                    by["kerb_source"][(p.get("ext:source"), p.get("kerb"))] += 1
                by["tactile"][(p.get("ext:source"), p.get("tactile_paving"))] += 1
                by["osm_highway"][p.get("ext:osm_highway")] += 1
                by["osm_kerb"][p.get("ext:osm_kerb")] += 1
                if "ext:ramp_id" in p:
                    c["node_with_ramp_id"] += 1
                    by["ramp_borough"][p.get("ext:borough")] += 1
                    ramp_ids.add(p["_id"])
            elif g == "LineString":
                hw, fw = p.get("highway"), p.get("footway")
                cls[(hw, fw)] += 1
                if "incline" in p:
                    c["edge_with_incline"] += 1
                    if abs(p["incline"]) > 0.0833:
                        c["edge_incline_over_8.33pct"] += 1
                else:
                    c["edge_without_incline"] += 1
                by["incline_unknown"][p.get("ext:incline_unknown")] += 1
                by["ext_sidewalk"][p.get("ext:sidewalk")] += 1
                by["brunnel"][p.get("brunnel")] += 1
                if "width" in p:
                    c["edge_with_width"] += 1
                    if fw == "sidewalk":
                        widths.append(p["width"])
                if fw == "sidewalk":
                    by["sidewalk_by_borough"][p.get("ext:borough")] += 1
                if want_ramps is not None:
                    for e in (p.get("_u_id"), p.get("_v_id")):
                        if e in want_ramps:
                            seen_ramp_endpoint.add(e)
            else:
                if "_w_id" in p:
                    c["zone_with_w_id"] += 1
                c["zone_w_id_refs"] += len(p.get("_w_id") or [])

    out = {
        "path": path, "member": member, "bad_parse": bad,
        "head": head.decode("utf8", "replace")[:1400],
        "counts": dict(c),
        "edge_class_highway_footway": {str(k): v for k, v in cls.most_common()},
        "keys": {str(k): v for k, v in sorted(keys.items(), key=lambda kv: -kv[1])},
    }
    for k, v in by.items():
        if v:
            out[k] = {str(kk): vv for kk, vv in v.most_common(40)}
    if len(widths):
        out["sidewalk_width_edges"] = len(widths)
        out["sidewalk_width_median"] = round(statistics.median(widths), 3)
    if ramp_ids and ramp_file:
        open(ramp_file, "w").write("\n".join(ramp_ids))
        out["ramp_ids_written"] = len(ramp_ids)
    if want_ramps is not None:
        out["ramp_nodes_total"] = len(want_ramps)
        out["ramp_nodes_that_are_edge_endpoint"] = len(seen_ramp_endpoint)
        out["ramp_endpoint_share"] = round(len(seen_ramp_endpoint) / len(want_ramps), 4)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
