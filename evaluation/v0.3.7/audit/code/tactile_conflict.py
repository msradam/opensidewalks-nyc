"""Surveyed ramp nodes that also carry OSM's tactile_paving: the survey's value
against OSM's, and the keys ramp nodes carry. Streaming, read-only.
Usage: python3 -I tactile_conflict.py ZIP OUT_JSON"""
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
pairs, keys, stamps, ramps = Counter(), Counter(), Counter(), 0
for f in feats("nyc.nodes.geojson"):
    p = f["properties"]
    if p.get("ext:source") != "nyc_dot_ramps":
        continue
    ramps += 1
    keys.update(p.keys())
    stamps[p.get("ext:source_timestamp")] += 1
    if "ext:osm_tactile_paving" in p:
        pairs[f"survey {p.get('tactile_paving')} | osm {p['ext:osm_tactile_paving']}"] += 1
json.dump({"surveyed_ramp_nodes": ramps,
           "with_osm_tactile_paving_beside": sum(pairs.values()),
           "survey_value_against_osm_value": dict(pairs.most_common()),
           "keys_on_ramp_nodes": dict(keys.most_common()),
           "ext_source_timestamp_values": dict(stamps)}, open(OUT, "w"), indent=1)
