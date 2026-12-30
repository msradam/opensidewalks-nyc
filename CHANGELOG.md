# Changelog

Every published release of the dataset, newest first. Each version has a full note in [`release-notes/`](release-notes/) and its evidence in [`evaluation/`](evaluation/). The version number is this dataset's own; every release uses the OpenSidewalks Schema v0.3. v0.3.2 and v0.3.5 were internal builds and were not released.

## Unreleased

Code changes made after the audit of v0.3.7. They are tested on fixtures (`tests/test_v038.py`) and no city build has been run with them, so no published file has them yet.

- `ext:sidewalk`, `ext:sidewalk_left` and `ext:sidewalk_right` are the sides for the edge's own direction, so the two edges of a street carry opposite values. A street tagged `oneway=-1` still gets them the wrong way round.
- Where a street has per-side sidewalk keys, they win over `sidewalk=*`, which speaks only for a side with no key.
- A way tagged `foot=private` is not in the graph.
- An elevator node carries `ext:osm_wheelchair`, `ext:osm_access` and `ext:osm_indoor`, and the wheelchair profile refuses edges at one tagged `wheelchair=no` or `access=no` or `private`.
- A crossing that ends on an OSM `kerb=raised` node with no surveyed ramp on it is not ramped, in the routing layer and the OSM export. This one applies to the v0.3.7 file too when the layer is built with the current script.
- Each surveyed ramp carries `ext:survey_date`, the day it was captured.
- `kerb=*` without `barrier=kerb` on a `highway=crossing` or `traffic_signals` node is no longer a curb node.
- The topology report counts components after the endpoint merge, so it matches the file.
- The validator ZIP has fixed member dates and is byte-identical for identical inputs.
- `validators/post_build_checks.py` exits 1 when a threshold in `validators/gate.py` fails.
- The comparison audit no longer counts a sidewalk-tagged street as a barrier.
- The schema URL is pinned to tag 0.3, `uv.lock` pins the environment, and a GitHub Actions workflow runs the tests.
- Removed code nothing called: `pipeline/sources/`, `pipeline/utils/export_binary.py` and the address-points source.

## Corrections to the v0.3.7 documents (2026-12-30)

An audit recounted the published v0.3.7 files. No data file changed. The documents did:

- The quality report carried v0.3.6's figures in places and now carries v0.3.7's (933,174 Sidewalk and 437,940 Crossing Edges, surface and marking counts, the landmark route lengths).
- The build was not one run. Stages 1 to 3 ran at `070f35a`, and stages 4 to 6 were rerun three times, the last at `c442658`.
- The routing layer's crossing rule is stated one way everywhere: a lowered or flush kerb node, from the survey or from OpenStreetMap, within 5 m of each end. The imagery check covers the survey-only rule on the v0.3.2 internal build. The layer calls 401,614 Crossing Edges ramped, not 387,802, which is the count on surveyed ramps alone.
- Of the 16,159 attached ramps on no Crossing, 11,082 have a crossing end within 5 m that a nearer ramp took; the documents had said none was in reach.
- Two wheelchair profiles each lost 2 sampled pairs, not one profile.
- `python-osw-validation` 0.6.0 returns no errors on the published ZIP. Schema 0.4 is not yet targeted.
- Limits newly stated: one-sided sidewalks, two-way cycleways with no `foot` tag, `foot=private`, multipolygon plazas, elevators, raised kerbs at crossing ends, survey values over OpenStreetMap's, and the fetch time in `ext:source_timestamp`.
- The city open data law is quoted as amended in 2017.

The recounts are in [`evaluation/v0.3.7/audit/`](evaluation/v0.3.7/audit/).

## v0.3.7-nyc.1 (2026-10-06)

- A street edge carries what OpenStreetMap says about its sidewalks in `ext:sidewalk` (`both`, `left`, `right`, `yes`, `no` or `separate`), folded from `sidewalk=*` or the per-side `sidewalk:left`, `sidewalk:right` and `sidewalk:both` tags, whose raw values are kept beside it. The wheelchair profile walks a street tagged as having a sidewalk. The street stays a street edge, not a sidewalk.
- A surveyed curb ramp snaps to the end of the crossing it serves when one is within 5 m, instead of to the nearest vertex of any kind.
- OpenStreetMap's own kerb nodes are carried: `barrier=kerb` with `kerb=lowered`, `raised`, `flush` or `rolled`, and `tactile_paving`. Where a surveyed ramp sits on one, the node carries the survey's values and OpenStreetMap's stay beside them in `ext:osm_kerb` and `ext:osm_tactile_paving`. Elevator nodes carry `ext:osm_highway=elevator`, and the edges at one have no incline and no mark, so a route can change level there.
- A cycleway or track with no `foot` tag is kept, as OpenStreetMap's access defaults for the United States say, unless it is a one-way cycleway (a bike lane beside the roadway). Up to v0.3.6 such ways were left out, among them several greenways.
- The GraphML root holds the OpenStreetMap extract's details as JSON, and the routing JSON's description names the project.
- CONTRIBUTING, an issue template for data errors and this changelog.

## v0.3.6-nyc.1 (2026-10-05)

- Plazas and other pedestrian areas (2,201) are Pedestrian Zones, Polygons with `_w_id`, instead of Edges along their outlines. The GraphML, the routing JSON and the routing layer expand each zone into its ring and the chords between its entrances.
- The root `dataTimestamp` is the OpenStreetMap extract's data time; the build time is `pipelineVersion.builtAt`.
- A curb ramp on an OpenStreetMap vertex says `ext:source=nyc_dot_ramps`. An OpenStreetMap `path` keeps `ext:osm_highway=path`.
- A terrain pixel that holds no data is no longer read as ground at 0 m, and a node inside a tunnel has no height.
- An edge whose two end heights give a grade at stair pitch or steeper has no `incline` and carries `ext:incline_unknown=yes`; the wheelchair profile refuses it.
- Every GraphML edge carries `length_m`. `evaluation-sheets.zip` is listed in `SHA256SUMS`.
- Carries the changes of the internal v0.3.5 build.

## v0.3.4-nyc.1 (2026-10-04)

- `crossing:markings` from OpenStreetMap's own tag, falling back to `crossing=*` as the schema advises.
- Linear `highway=pedestrian` ways are Pedestrian Road Edges.
- `foot` on any edge where OpenStreetMap's tag has one of the schema's values, and `ext:dws_condition` with DOT's raw warning surface value on every curb ramp.
- Geometry and incline unchanged from v0.3.3.

## v0.3.3-nyc.1 (2026-10-03)

- First public release: sidewalks, crossings, footways, steps and streets from a dated Geofabrik extract of OpenStreetMap, 217,679 curb ramps from the NYC DOT survey, incline from the 2017 LiDAR terrain model with deck heights from the point clouds on bridges, and sidewalk widths from the city's planimetric polygons.
- Passes `python-osw-validation` 0.5.0 with zero errors.
