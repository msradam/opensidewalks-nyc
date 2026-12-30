# Recounts of 2026-12-29 and 2026-12-30

An audit of v0.3.7-nyc.1 recounted the published files and found figures in the documents that did not match them. The scripts and outputs here are what the corrected figures rest on. Each script streams the published `nyc-osw-osw-split.zip` (SHA-256 `984b4cf9...b41cefb`) one feature at a time and changes nothing. Language models wrote and ran them; nothing was checked on the ground.

| File | What it holds | Made by |
|---|---|---|
| `count_nodes.json`, `count_edges.json`, `count_zones.json` | Feature counts by class and by property, from the ZIP's three members | `code/stream_count.py`, `code/extra_pass.py` |
| `components.json` | Pedestrian components by union-find on node ids | `code/components.py` |
| `stream_checks.json`, `stream_checks2.json` | Ramp position, crossing ends by what sits on them, the 5 m rule replicated (401,614 ramped edges; 13,812 edges on 3,435 crossings ramped only through an OSM kerb), street edges the profile walks, places where a footway meets a street node with no crossing edge | `code/stream_checks.py`, `code/stream_checks2.py` |
| `ramp_why.txt` | Why a ramp is on no crossing end or on no edge: distance from the surveyed position to the nearest crossing end and pedestrian vertex | `code/ramp_why.py`, with `data/clean/nyc_dot_ramps.geojson` from a build |
| `rescore_rule.txt` | The 200 crossings rated for v0.3.2, scored again with v0.3.7's nodes: 176 pass the v0.3.7 rule, 166 pass on surveyed ramps alone, 164 were rated ramped | `code/rescore_rule.py` |
| `cycleway_names.json` | Names on the 3,622 cycleway edges kept with no `foot` tag; the 5,658 one-sided street edges, each with the same side on its reverse twin; edges tagged `foot=private` | `code/cycleway_names.py` |
| `pedestrian_multipolygons.json` | The 837 multipolygon relations in the pinned New York State extract tagged `highway=pedestrian`, `footway` or `path`, with their member ways. The pipeline reads ways only, so none is a Pedestrian Zone; Times Square, Herald Square and Foley Square are among them, and no zone in the file carries those names | `code/scan_rel.py` on the pinned extract |
| `../validator_0.6.0.json` | `python-osw-validation` 0.6.0 on the published ZIP | The validator in its own environment |

What the recounts do not show: whether any ramp, kerb or path is as the data says. The 10 crossings that pass only through an OSM kerb in `rescore_rule.txt` were never rated for that, so they are untested, not shown wrong.
