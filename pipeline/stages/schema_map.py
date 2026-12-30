"""Stage 3: Map cleaned source data to OpenSidewalks v0.3 schema features.

Input:  data/clean/{source_id}.geojson
Output: data/staged/{feature_type}.geojson

Transformations:
  OSM edges → Sidewalk, Crossing, Footway, Steps, Pedestrian Road and Street Edges
  DOT ramps → CurbRamp Point Nodes (barrier=kerb, kerb=lowered)
  Planimetric polygons → gap-fill Sidewalk Edges (centerline derived)
  Borough boundaries → per-feature ext:borough tags + root region MultiPolygon

OSW v0.3 schema reference: https://sidewalks.washington.edu/opensidewalks/0.3/schema.json

Key schema rules implemented here:
  - Crossings exist only on road surfaces (footway=crossing, highway=footway)
  - Sidewalks are first-class edges (highway=footway, footway=sidewalk), not
    attributes of adjacent streets
  - Curb interfaces are Point Nodes (barrier=kerb), never edge attributes
  - Non-canonical fields are prefixed ext:
"""

import hashlib
import json
import re
from pathlib import Path

import click
import geopandas as gpd
import numpy as np
import pandas as pd
import shapely
from shapely.geometry import LineString, MultiLineString, MultiPolygon, Point, mapping
from shapely.ops import unary_union

from pipeline.utils.zones import ring_from_edges, zone_feature
from pipeline.utils.ids import edge_id, feature_id, node_id
from pipeline.utils.provenance import load_manifest, provenance_fields


# ---------------------------------------------------------------------------
# OSW v0.3 canonical surface and crossing:markings enums
# (verified from the OpenSidewalks-Schema v0.3 subschemas)
# ---------------------------------------------------------------------------

SURFACE_ENUM = frozenset([
    "asphalt", "concrete", "dirt", "grass", "grass_paver",
    "gravel", "paved", "paving_stones", "unpaved",
])

_BOROUGH_CODES = {
    "manhattan": "MN",
    "brooklyn": "BK",
    "queens": "QN",
    "bronx": "BX",
    "bronx_county": "BX",
    "the_bronx": "BX",
    "staten_island": "SI",
}



def borough_code(value):
    """MN/BK/QN/BX/SI for any of the ways the sources name a borough."""
    if pd.isna(value):
        return value
    return _BOROUGH_CODES.get(str(value).strip().lower().replace(" ", "_"), value)


# The crossing:markings enum of opensidewalks.schema.json (v0.3), all 19 values.
CROSSING_MARKINGS_ENUM = frozenset([
    "dashes", "dots", "ladder", "ladder:paired", "ladder:skewed",
    "lines", "lines:paired", "lines:rainbow", "no", "pictograms", "rainbow",
    "skewed", "surface", "yes", "zebra", "zebra:bicolour", "zebra:double",
    "zebra:paired", "zebra:rainbow",
])

# The schema's own guidance: crossing:markings may be derived from the
# unambiguous crossing=* values only. traffic_signals, uncontrolled and the
# rest say nothing about paint and give no value.
_CROSSING_TO_MARKINGS = {"marked": "yes", "zebra": "yes", "unmarked": "no"}

# The foot enum the schema allows on every Edge.
FOOT_ENUM = frozenset([
    "designated", "destination", "no", "permissive", "private", "use_sidepath", "yes",
])

# DOT counter slopes are percent. A magnitude over 100 (steeper than 45
# degrees) is not a gutter slope, so it is treated as unmeasured.
_MAX_COUNTER_SLOPE_PCT = 100.0

# NYC DOT ramp survey codes. The slope and dimension fields use these values
# for "no measurement" (999 is mostly cut-through ramps, which have no slope).
_DOT_SENTINELS = frozenset([555.0, 777.0, 888.0, 999.0])

# DWS_CONDITIONS values that mean a detectable warning surface is there.
_DWS_PRESENT = frozenset([
    "good condition", "defective", "off ramp - good", "off ramp-defective",
])

# OSM highway tags that map to OSW footway/sidewalk edges. (highway=elevator
# ways are not read: in New York they are the closed outlines of elevator
# shafts, not paths. Elevators reach the graph as node tags, in Stage 4.)
FOOTWAY_TYPES = frozenset(["footway", "path", "pedestrian", "steps"])

# OSM highway tags shared with other users. OpenStreetMap's access defaults
# for the United States give foot=yes on a cycleway and on a track, so one
# is a footway edge unless its tags say otherwise: foot=no (dropped by the
# Stage 1 filter) or, on a cycleway, oneway=yes with no foot tag. A one-way
# cycleway with no foot tag in New York is a bike lane beside the roadway,
# which runs through intersections with no crossing and has the sidewalk
# beside it; a two-way one is a shared path or a greenway. Up to v0.3.6 a
# cycleway or track was kept only with foot=yes, designated or permissive,
# which left out 627 cycleways and 247 tracks.
SHARED_TYPES = frozenset(["cycleway", "track"])
FOOT_ALLOWED = frozenset(["yes", "designated", "permissive"])

# The values of OSM's sidewalk=* tag on a street, carried as ext:sidewalk.
SIDEWALK_VALUES = frozenset(["both", "left", "right", "no", "separate", "yes"])

# OSM highway tags that map to OSW street edges (not sidewalk-class).
STREET_TYPES = frozenset([
    "residential", "service", "tertiary", "secondary", "primary",
    "living_street", "unclassified",
])


# ---------------------------------------------------------------------------
# Helper: polygon centerline via minimum rotated rectangle
# ---------------------------------------------------------------------------

def _polygon_centerline(polygon) -> LineString | None:
    """Extract an approximate centerline from an elongated polygon.

    Uses the minimum rotated rectangle (MRR) approach: find the bounding
    rectangle with minimum area, then return the line connecting midpoints of
    the two short sides. This is O(1) per polygon and works well for the
    elongated strip geometry typical of sidewalk polygons.

    For irregular polygons where the MRR aspect ratio is near 1 (blob-shaped),
    the MRR centerline is less meaningful but still geometrically valid.

    Handles both Polygon and MultiPolygon geometries.
    """
    import numpy as np

    if polygon is None or polygon.is_empty:
        return None

    # For MultiPolygon, process the largest component.
    if polygon.geom_type == "MultiPolygon":
        parts = sorted(polygon.geoms, key=lambda p: p.area, reverse=True)
        for part in parts:
            result = _polygon_centerline(part)
            if result is not None:
                return result
        return None

    if polygon.geom_type != "Polygon":
        return None

    # Get the minimum rotated rectangle (4 corners in order).
    mrr = polygon.minimum_rotated_rectangle
    if mrr is None or mrr.is_empty:
        return None

    coords = list(mrr.exterior.coords)[:-1]  # drop closing duplicate
    if len(coords) != 4:
        return None

    # Identify the two pairs of opposite sides; pick the pair of SHORT sides.
    # Short sides are perpendicular to the long axis. Their midpoints define
    # the centerline endpoints.
    c = np.array(coords)
    sides = [
        (c[0], c[1]),   # side 0
        (c[1], c[2]),   # side 1
        (c[2], c[3]),   # side 2
        (c[3], c[0]),   # side 3
    ]
    lengths = [np.linalg.norm(b - a) for a, b in sides]

    # The MRR has two pairs of parallel sides: (0,2) and (1,3).
    # The short pair gives the centerline; the long pair is the length axis.
    if lengths[0] + lengths[2] <= lengths[1] + lengths[3]:
        # sides 0 and 2 are the short pair → midpoints define the centerline
        mid0 = ((sides[0][0] + sides[0][1]) / 2)
        mid2 = ((sides[2][0] + sides[2][1]) / 2)
    else:
        # sides 1 and 3 are the short pair
        mid0 = ((sides[1][0] + sides[1][1]) / 2)
        mid2 = ((sides[3][0] + sides[3][1]) / 2)

    centerline = LineString([mid0.tolist(), mid2.tolist()])
    if centerline.length < 0.5:
        return None
    return centerline


# ---------------------------------------------------------------------------
# OSM → OSW edge mapping
# ---------------------------------------------------------------------------

def _osm_surface(osm_surface: str | None) -> str | None:
    """Map an OSM surface tag to the nearest OSW surface enum value."""
    if not osm_surface:
        return None
    s = str(osm_surface).lower().strip().split("|")[0]  # take first if pipe-joined
    if s in SURFACE_ENUM:
        return s
    # Common OSM variants not in enum → nearest canonical.
    mapping_table = {
        "tar": "asphalt", "tarmac": "asphalt", "bituminous": "asphalt",
        "cobblestone": "paving_stones", "sett": "paving_stones",
        "stone": "paving_stones", "brick": "paving_stones",
        "compacted": "unpaved", "fine_gravel": "gravel",
        "sand": "unpaved", "earth": "dirt", "mud": "dirt",
        "wood": "paved", "metal": "paved",
    }
    return mapping_table.get(s, None)


def _tag(value) -> str:
    """An OSM tag value as a lower-case string, '' when absent."""
    v = "" if value is None else str(value).strip().lower()
    return "" if v in ("nan", "none") else v


def _osm_crossing_markings(osm_markings: str | None, osm_crossing: str | None) -> str | None:
    """OSW crossing:markings from OSM's crossing:markings tag, else crossing=*.

    A crossing:markings value in the schema enum is kept. A variant the
    schema does not list ("zebra:skewed", "lines:surface") becomes its base
    type, and a list of marking types ("zebra;lines;pictograms") becomes
    "yes": there are markings, of more than one kind. Anything else falls
    back to crossing=*, read as the schema says (marked and zebra give yes,
    unmarked gives no, other values give nothing).
    """
    m = _tag(osm_markings).split("|")[0]
    if m in CROSSING_MARKINGS_ENUM:
        return m
    if m.split(":")[0] in CROSSING_MARKINGS_ENUM - {"yes", "no"}:
        return m.split(":")[0]
    parts = [x.strip() for x in m.split(";") if x.strip()]
    if len(parts) > 1 and all(x in CROSSING_MARKINGS_ENUM - {"yes", "no"} for x in parts):
        return "yes"
    derived = {_CROSSING_TO_MARKINGS.get(x.strip()) for x in _tag(osm_crossing).split("|")[0].split(";")}
    derived.discard(None)
    return derived.pop() if len(derived) == 1 else None


def _osm_foot(osm_foot: str | None) -> str | None:
    """OSM foot=* when it is one of the schema's values, else None."""
    f = _tag(osm_foot).split("|")[0]
    return f if f in FOOT_ENUM else None


def _shared_path_walkable(row: pd.Series) -> bool:
    """Whether a cycleway or track row is walked: see SHARED_TYPES."""
    foot = _tag(row.get("foot")).split("|")[0]
    if foot:
        return foot in FOOT_ALLOWED
    highway = _tag(row.get("highway")).split("|")[0]
    return not (highway == "cycleway" and _tag(row.get("oneway")).split("|")[0] in ("yes", "true", "1", "-1"))


def _sw(value) -> str:
    """A sidewalk tag value, lower case, '' when absent. Unlike _tag, keeps
    the OSM value "none", which means no sidewalk."""
    v = "" if value is None else str(value).strip().lower().split("|")[0]
    return "" if v == "nan" else v


def _side(value) -> str | None:
    """yes, no or separate for one side's sidewalk:* value, else None."""
    v = _sw(value).split(";")[0]
    if v in ("yes", "left", "right", "both", "lane"):
        return "yes"
    if v in ("no", "none"):
        return "no"
    return v if v == "separate" else None


_OTHER_SIDE = {"left": "right", "right": "left"}
# What sidewalk=* says about each side (left, right), for a side that has no
# key of its own.
_GENERAL_SIDES = {"both": ("yes", "yes"), "left": ("yes", "no"), "right": ("no", "yes"),
                  "no": ("no", "no"), "separate": ("separate", "separate")}


def _against_way(row: pd.Series) -> bool:
    """Whether an OSM edge row runs against the direction its way is drawn in
    (OSMnx writes both directions of a two-way way and marks one reversed)."""
    return str(row.get("reversed")).strip().lower() in ("true", "1")


def _swap_sides(props: dict) -> dict:
    """The sidewalk fields of an edge, for the same edge walked the other way.

    OSM's left and right are taken facing the way's direction, so on the
    edge that runs against it the left side is the right one.
    """
    out = {k: v for k, v in props.items() if k not in ("ext:sidewalk_left", "ext:sidewalk_right")}
    if out.get("ext:sidewalk") in _OTHER_SIDE:
        out["ext:sidewalk"] = _OTHER_SIDE[out["ext:sidewalk"]]
    for side, other in _OTHER_SIDE.items():
        if props.get(f"ext:sidewalk_{other}") is not None:
            out[f"ext:sidewalk_{side}"] = props[f"ext:sidewalk_{other}"]
    return out


def _sidewalk_tags(row: pd.Series) -> dict:
    """What OSM says about a street's sidewalks, as ext: fields.

    sidewalk=* is carried as it is (none is written as no). The per-side
    keys are the more specific ones in OSM, so where a street has them they
    are folded into one value and win over sidewalk=*, which then speaks
    only for a side with no key of its own. The raw side values are kept
    beside the folded one: yes on both sides is both, yes on one side and no
    on the other is left or right, separate on both sides (or on one side
    with no on the other) is separate, and yes beside separate names the
    side that has one on the street. Nothing is written for a street with
    neither form. Left and right are those of the OSM way's direction; the
    caller swaps them on an edge that runs against it (_swap_sides).
    """
    v = _sw(row.get("sidewalk"))
    if v == "none":
        v = "no"
    general = {"ext:sidewalk": v} if v in SIDEWALK_VALUES else {}
    both = _sw(row.get("sidewalk:both"))
    raw = {"left": both or _sw(row.get("sidewalk:left")),
           "right": both or _sw(row.get("sidewalk:right"))}
    if not any(raw.values()):
        return general
    fallback = _GENERAL_SIDES.get(v, (None, None))
    left, right = _side(raw["left"]) or fallback[0], _side(raw["right"]) or fallback[1]
    folded = {("yes", "yes"): "both", ("yes", "no"): "left", ("no", "yes"): "right", ("no", "no"): "no",
              ("separate", "separate"): "separate", ("separate", "no"): "separate", ("no", "separate"): "separate",
              ("yes", "separate"): "left", ("separate", "yes"): "right",
              ("yes", None): "left", (None, "yes"): "right", ("separate", None): "separate", (None, "separate"): "separate"
              }.get((left, right))
    out = {"ext:sidewalk": folded} if folded else dict(general)
    out.update({f"ext:sidewalk_{side}": value for side, value in raw.items() if value})
    return out


def _classify_osm_edge(row: pd.Series) -> str | None:
    """Return the OSW feature type for an OSM edge row, or None to skip.

    Returns one of: 'sidewalk', 'crossing', 'footway', 'street', None.

    Note: OSMnx 2.0 does not include 'footway' or 'crossing' sub-tags in its
    default useful_tags_way; acquire_osm extends useful_tags_way to preserve
    them. When those columns are absent (downloads made without that setting),
    all highway=footway edges fall back to generic 'footway' rather than
    'sidewalk'/'crossing'.
    """
    highway = str(row.get("highway", "")).lower().split("|")[0].strip()

    # footway sub-tag: may be absent in older downloads (see note above).
    footway_raw = row.get("footway")
    footway = "" if footway_raw is None or str(footway_raw) in ("nan", "None", "") else str(footway_raw).lower().strip()

    # crossing tag: alternate indicator that an edge is a road crossing.
    crossing_raw = row.get("crossing")
    has_crossing = crossing_raw is not None and str(crossing_raw) not in ("nan", "None", "no", "")

    if highway in FOOTWAY_TYPES or (highway in SHARED_TYPES and _shared_path_walkable(row)):
        if footway == "crossing" or has_crossing:
            return "crossing"
        elif footway == "sidewalk":
            return "sidewalk"
        elif highway == "steps":
            return "footway"
        else:
            return "footway"
    elif highway in STREET_TYPES:
        return "street"
    return None


def _area_ways(edges_gdf: gpd.GeoDataFrame) -> dict:
    """{osmid: [edge geometries]} for the pedestrian areas among the OSM edges.

    An OSM way tagged area=yes with highway=pedestrian, footway or path is a
    plaza or another surface walked in every direction, and the schema's
    entity for it is the Pedestrian Zone. A pedestrian way tagged as a
    sidewalk or a crossing is not an area. Only ways whose edges join into
    one closed ring are returned; the rest stay Edges.
    """
    if "area" not in edges_gdf.columns:
        return {}
    is_area = edges_gdf["area"].astype(str).str.lower() == "yes"
    hw = edges_gdf["highway"].astype(str).str.split("|").str[0]
    fw = edges_gdf["footway"].astype(str) if "footway" in edges_gdf.columns else pd.Series("", index=edges_gdf.index)
    cand = edges_gdf[is_area & hw.isin(["pedestrian", "footway", "path"]) & ~fw.isin(["sidewalk", "crossing"])]
    rings = {}
    for osmid, group in cand.groupby("osmid"):
        if ring_from_edges([g for g in group.geometry if g is not None and not g.is_empty]) is not None:
            rings[osmid] = list(group.geometry)
    return rings


def _osm_edges_to_osw(edges_gdf: gpd.GeoDataFrame, pipeline_version: str,
                       manifest: dict) -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame,
                                                gpd.GeoDataFrame, gpd.GeoDataFrame,
                                                gpd.GeoDataFrame]:
    """Convert OSM edges GeoDataFrame to four OSW edge GeoDataFrames and the zones.

    Returns (sidewalks, crossings, footways, streets, zones).
    """
    prov = provenance_fields("osm_walk", manifest, pipeline_version)

    sidewalk_rows  = []
    crossing_rows  = []
    footway_rows   = []
    street_rows    = []
    zone_rows      = []
    area_ways      = _area_ways(edges_gdf)
    area_props: dict = {}

    for _, row in edges_gdf.iterrows():
        edge_type = _classify_osm_edge(row)
        if edge_type is None:
            continue

        geom = row.geometry
        if geom is None or geom.is_empty:
            continue

        coords = list(geom.coords)
        u_lon, u_lat = coords[0]
        v_lon, v_lat = coords[-1]

        uid = node_id(u_lon, u_lat)
        vid = node_id(v_lon, v_lat)
        # Build a geometry-stable edge ID. OSMnx MultiDiGraph can produce parallel
        # edges with identical u/v endpoints and key. Include a hash of intermediate
        # coords to guarantee global uniqueness while keeping IDs deterministic.
        osm_key  = str(row.get("key", "0"))
        mid_sig  = hashlib.md5(
            "|".join(f"{c[0]:.6f},{c[1]:.6f}" for c in coords[1:-1]).encode()
        ).hexdigest()[:8]
        eid = edge_id(u_lon, u_lat, v_lon, v_lat, f"{edge_type}_{osm_key}_{mid_sig}", "osm_walk")

        props = {
            "_id":    eid,
            "_u_id":  uid,
            "_v_id":  vid,
            "highway": "footway" if edge_type in ("sidewalk", "crossing", "footway") else row.get("highway", ""),
            **prov,
        }

        # ext:borough from OSMnx merge step.
        if "ext:borough" in row:
            props["ext:borough"] = row["ext:borough"]
        elif "ext_borough" in row:
            props["ext:borough"] = row["ext_borough"]

        surface = _osm_surface(str(row.get("surface", "")))
        if surface:
            props["surface"] = surface

        if "name" in row and row["name"] and str(row["name"]) not in ("nan", "None", ""):
            props["name"] = str(row["name"])

        # Width from OSM (in metres if numeric). Zero or less is not a width.
        width_raw = row.get("width")
        if width_raw and str(width_raw) not in ("nan", "None", ""):
            try:
                width = float(str(width_raw).replace("m", "").strip())
            except ValueError:
                width = None
            if width is not None and width > 0:
                props["width"] = width

        foot = _osm_foot(row.get("foot"))
        if foot:
            props["foot"] = foot

        osmid = row.get("osmid")
        if osmid is not None and str(osmid) not in ("nan", "None", ""):
            props["ext:osm_id"] = str(osmid)

        # The terrain model is bare earth: on a bridge or in a tunnel it gives
        # the ground or water below or above, so Stage 4 leaves incline off
        # these edges. A building passage is at ground level and keeps it.
        bridge = str(row.get("bridge") or "").split("|")[0].lower()
        tunnel = str(row.get("tunnel") or "").split("|")[0].lower()
        if bridge not in ("", "nan", "none", "no"):
            props["ext:structure"] = "bridge"
        elif tunnel not in ("", "nan", "none", "no", "building_passage"):
            props["ext:structure"] = "tunnel"
        else:
            # A way above ground level with no bridge tag: a deck over a
            # building or a rail yard, a ramp on a viaduct.
            try:
                if float(str(row.get("layer")).split("|")[0]) > 0:
                    props["ext:structure"] = "elevated"
            except ValueError:
                pass

        # A shared path or an OSM path is written as highway=footway; keep
        # what OSM called it, so a park trail can be told from a footway.
        highway_osm = str(row.get("highway", "")).split("|")[0]
        if (highway_osm in SHARED_TYPES or highway_osm == "path") and edge_type != "street":
            props["ext:osm_highway"] = highway_osm

        # What OSM says about a street's sidewalks. The street stays a street
        # edge; a router that walks it on the strength of this field walks
        # the centreline of a street that has a sidewalk, not the sidewalk.
        if edge_type == "street":
            sides = _sidewalk_tags(row)
            props.update(_swap_sides(sides) if _against_way(row) else sides)

        # The edges of a pedestrian area become one Pedestrian Zone below,
        # with the tags of the way; the first row of the way supplies them.
        if osmid in area_ways:
            if osmid not in area_props:
                area_props[osmid] = {k: v for k, v in props.items()
                                     if k not in ("_id", "_u_id", "_v_id", "highway", "footway", "width")}
                if highway_osm != "pedestrian":
                    area_props[osmid]["ext:osm_highway"] = highway_osm
            continue

        if edge_type == "sidewalk":
            props["footway"] = "sidewalk"
            sidewalk_rows.append({**props, "geometry": geom})

        elif edge_type == "crossing":
            props["footway"] = "crossing"
            cross_mark = _osm_crossing_markings(row.get("crossing:markings"), row.get("crossing"))
            if cross_mark:
                props["crossing:markings"] = cross_mark
            crossing_rows.append({**props, "geometry": geom})

        elif edge_type == "footway":
            # Steps and Pedestrian Road are their own schema entities and keep
            # their highway value; path and shared paths are plain Footways.
            if highway_osm in ("steps", "pedestrian"):
                props["highway"] = highway_osm
            footway_rows.append({**props, "geometry": geom})

        elif edge_type == "street":
            highway_raw = str(row.get("highway", "")).split("|")[0]
            props["highway"] = highway_raw
            street_rows.append({**props, "geometry": geom})

    # OSM's oneway=yes binds vehicles and bicycles, not people on foot, but
    # the graph builder honours it for every way (Central Park's drives, the
    # reservoir track, one-way bike paths, and every one-way street). This is
    # a pedestrian graph, and a person walks along a one-way street in either
    # direction, so give each edge that came through in one direction its
    # reverse. Counted per kind: streets are most of them.
    walk_rows = {"sidewalk": sidewalk_rows, "crossing": crossing_rows,
                 "footway": footway_rows, "street": street_rows}
    have = {(r["_u_id"], r["_v_id"]) for rows in walk_rows.values() for r in rows}
    for kind, rows in walk_rows.items():
        one_way = [r for r in rows if (r["_v_id"], r["_u_id"]) not in have]
        for r in one_way:
            back = list(r["geometry"].coords)[::-1]
            rows.append(_swap_sides({
                **r,
                "_id": edge_id(*back[0], *back[-1], f"reverse_of_{r['_id']}", "osm_walk"),
                "_u_id": r["_v_id"],
                "_v_id": r["_u_id"],
                "geometry": LineString(back),
            }))
        if one_way:
            click.echo(f"    Added the reverse of {len(one_way)} one-way {kind} edges")

    for osmid, geoms in area_ways.items():
        if osmid in area_props:
            zone_rows.append(zone_feature(ring_from_edges(geoms), area_props[osmid]))
    if zone_rows:
        click.echo(f"    {len(zone_rows)} pedestrian areas (area=yes) written as Pedestrian Zones")

    def _to_gdf(rows, geom_type_label):
        if not rows:
            click.echo(f"    Warning: no {geom_type_label} found")
            return gpd.GeoDataFrame(columns=["_id", "_u_id", "_v_id", "geometry"],
                                    geometry="geometry", crs="EPSG:4326")
        gdf = gpd.GeoDataFrame(rows, geometry="geometry", crs="EPSG:4326")
        click.echo(f"    OSM → {geom_type_label}: {len(gdf)}")
        return gdf

    return (
        _to_gdf(sidewalk_rows, "sidewalks"),
        _to_gdf(crossing_rows, "crossings"),
        _to_gdf(footway_rows, "footways"),
        _to_gdf(street_rows, "streets"),
        _to_gdf(zone_rows, "zones"),
    )


# ---------------------------------------------------------------------------
# DOT ramps → CurbRamp Point Nodes
# ---------------------------------------------------------------------------

def _ramps_to_curb_nodes(ramps_gdf: gpd.GeoDataFrame, pipeline_version: str,
                          manifest: dict) -> gpd.GeoDataFrame:
    """Convert DOT ramp points to OSW CurbRamp Point Nodes.

    Schema: barrier=kerb, kerb=lowered (CurbRamp type in OSW v0.3).
    Each ramp becomes a Point Node at its survey location.
    """
    prov = provenance_fields("nyc_dot_ramps", manifest, pipeline_version)
    rows = []

    for _, ramp in ramps_gdf.iterrows():
        geom = ramp.geometry
        if geom is None or geom.is_empty:
            continue
        lon, lat = geom.x, geom.y
        nid = node_id(lon, lat)

        props = {
            "_id":     nid,
            "barrier": "kerb",
            "kerb":    "lowered",
            **prov,
        }

        if "borough" in ramp:
            props["ext:borough"] = str(ramp["borough"])

        # Tactile paving from the survey's detectable warning surface status.
        # "Missing" is the most common value, so a non-empty field does not
        # mean a surface exists. "Not Applicable" and blanks stay untagged.
        # yes covers a defective or misplaced surface too, so DOT's own value
        # is kept beside it.
        dws_raw = str(ramp.get("dws_conditions") or "").strip()
        if dws_raw and dws_raw.lower() not in ("nan", "none"):
            props["ext:dws_condition"] = dws_raw
        dws = dws_raw.lower()
        if dws in _DWS_PRESENT:
            props["tactile_paving"] = "yes"
        elif dws == "missing":
            props["tactile_paving"] = "no"

        # Preserve key ramp identifiers as ext: fields for auditability.
        for orig_key, ext_key in [("rampid", "ext:ramp_id"),
                                   ("cornerid", "ext:corner_id"),
                                   ("stname1", "ext:street_1"),
                                   ("stname2", "ext:street_2")]:
            val = ramp.get(orig_key)
            if val and str(val) not in ("nan", "None", ""):
                props[ext_key] = str(val)

        # The day the survey vehicle captured this ramp (the survey's
        # GeoCyclora column), so a reader can tell how old its values are.
        captured = str(ramp.get("geocyclora") or "")[:10]
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", captured):
            props["ext:survey_date"] = captured

        # DOT survey slope measurements, in percent, signed by direction. The
        # survey codes "no measurement" as 555, 777, 888 or 999 (see SCHEMA.md);
        # omit those rather than carry them.
        for orig_key, ext_key in [("ramp_running_slope_total", "ext:running_slope_pct"),
                                   ("ramp_cross_slope", "ext:cross_slope_pct"),
                                   ("counter_slope", "ext:counter_slope_pct")]:
            try:
                slope = float(ramp.get(orig_key))
            except (TypeError, ValueError):
                continue
            if slope in _DOT_SENTINELS:
                continue
            if ext_key == "ext:counter_slope_pct" and abs(slope) > _MAX_COUNTER_SLOPE_PCT:
                continue
            props[ext_key] = slope

        rows.append({**props, "geometry": geom})

    gdf = gpd.GeoDataFrame(rows, geometry="geometry", crs="EPSG:4326")
    click.echo(f"    DOT ramps → CurbRamp nodes: {len(gdf)}")
    return gdf


# ---------------------------------------------------------------------------
# Planimetric sidewalk polygons → gap-fill Sidewalk Edges
# ---------------------------------------------------------------------------

def _planimetric_to_sidewalk_edges(
    planimetric_gdf: gpd.GeoDataFrame,
    existing_sidewalks_gdf: gpd.GeoDataFrame,
    build_cfg: dict,
    pipeline_version: str,
    manifest: dict,
    osm_pedestrian_gdf: gpd.GeoDataFrame | None = None,
) -> gpd.GeoDataFrame:
    """Derive sidewalk edges from planimetric polygons where OSM coverage is sparse.

    Coverage check: if a planimetric polygon has an OSM sidewalk edge within
    `planimetric_coverage_threshold_meters`, it's already covered. Skip it.

    For uncovered polygons, extract a centerline via the minimum rotated
    rectangle and emit it as a Sidewalk Edge, unless OSM already has a
    crossing or footway along it (osm_pedestrian_gdf: every OSM pedestrian
    edge, of any kind).
    """
    prov = provenance_fields("nyc_planimetric_sidewalks", manifest, pipeline_version)
    coverage_threshold = build_cfg.get("planimetric_coverage_threshold_meters", 10.0)
    min_area_m2        = build_cfg.get("planimetric_min_area_m2", 20.0)

    # Work in NYC projected CRS (EPSG:32618, UTM Zone 18N) for metric operations.
    plan_proj = planimetric_gdf.to_crs("EPSG:32618")
    sw_proj   = existing_sidewalks_gdf.to_crs("EPSG:32618") if len(existing_sidewalks_gdf) > 0 else None

    # Filter out slivers smaller than min_area_m2.
    area_mask = plan_proj.geometry.area >= min_area_m2
    plan_proj = plan_proj[area_mask].copy()
    click.echo(f"    Planimetric: {len(plan_proj)} polygons above {min_area_m2} m² threshold")

    # Build spatial index over existing OSM sidewalk edges.
    if sw_proj is not None and len(sw_proj) > 0:
        sw_sindex = sw_proj.sindex
        have_existing = True
    else:
        have_existing = False
        click.echo("    No existing OSM sidewalks. Deriving centerlines for all planimetric polygons")

    from tqdm import tqdm

    ped_geoms = (osm_pedestrian_gdf.to_crs("EPSG:32618").geometry.values
                 if osm_pedestrian_gdf is not None and len(osm_pedestrian_gdf) > 0 else None)
    ped_tree = shapely.STRtree(ped_geoms) if ped_geoms is not None else None

    rows = []
    n_skipped_covered = 0
    n_skipped_duplicate = 0
    n_centerline_ok   = 0
    n_centerline_fail = 0

    for _, poly_row in tqdm(plan_proj.iterrows(), total=len(plan_proj),
                            desc="    Centerlines", unit=" poly", leave=False):
        poly = poly_row.geometry
        if poly is None or poly.is_empty:
            continue

        # Coverage check: any OSM sidewalk within threshold of this polygon's boundary?
        if have_existing:
            poly_buffered = poly.buffer(coverage_threshold)
            candidates = list(sw_sindex.intersection(poly_buffered.bounds))
            covered = any(
                sw_proj.iloc[c].geometry.intersects(poly_buffered)
                for c in candidates
            )
            if covered:
                n_skipped_covered += 1
                continue

        # Derive centerline from polygon (in projected coordinates).
        centerline = _polygon_centerline(poly)
        if centerline is None or centerline.is_empty or centerline.length < 2.0:
            n_centerline_fail += 1
            continue

        # The rectangle axis only stands for the sidewalk when the polygon is
        # a strip. For a ring around a block, or any irregular shape, it cuts
        # straight through the block interior, so require the line to stay
        # inside its own polygon.
        if centerline.intersection(poly).length < 0.9 * centerline.length:
            n_centerline_fail += 1
            continue

        # OSM may already have this strip as a crossing or a plain footway: a
        # median refuge inside a crossing, a path mapped without
        # footway=sidewalk. A centerline on top of that is a duplicate (in a
        # Midtown window 39 of 51 gap-fill edges were).
        if ped_tree is not None:
            near = ped_tree.query(centerline, predicate="dwithin", distance=1.5)
            if len(near) and centerline.intersection(shapely.union_all(
                    shapely.buffer(ped_geoms[near], 1.5))).length >= 0.5 * centerline.length:
                n_skipped_duplicate += 1
                continue

        # Reproject centerline back to WGS-84.
        from pyproj import Transformer
        transformer = Transformer.from_crs("EPSG:32618", "EPSG:4326", always_xy=True)
        projected_coords = list(centerline.coords)
        wgs84_coords = [transformer.transform(x, y) for x, y in projected_coords]
        centerline_wgs84 = LineString(wgs84_coords)

        coords = list(centerline_wgs84.coords)
        u_lon, u_lat = coords[0]
        v_lon, v_lat = coords[-1]
        uid = node_id(u_lon, u_lat)
        vid = node_id(v_lon, v_lat)
        # Include polygon centroid in the ID to disambiguate edges whose
        # MRR-derived endpoints happen to be identical across different polygons.
        c = poly.centroid
        eid = edge_id(u_lon, u_lat, v_lon, v_lat,
                      f"sidewalk|{c.x:.6f},{c.y:.6f}", "nyc_planimetric_sidewalks")

        # Sidewalk width from the polygon: 2*area/perimeter (Cauchy mean width).
        # Works well for elongated strips; polygon is in EPSG:32618 (metres).
        # .length counts interior rings too: many planimetric sidewalks are
        # rings around a block, and the outer ring alone doubles the width.
        perimeter = poly.length
        width_m = round(2.0 * poly.area / perimeter, 2) if perimeter > 0 else None

        props = {
            "_id":     eid,
            "_u_id":   uid,
            "_v_id":   vid,
            "highway": "footway",
            "footway": "sidewalk",
            **prov,
        }
        if width_m is not None:
            props["width"] = width_m

        rows.append({**props, "geometry": centerline_wgs84})
        # Edges are directed, one per travel direction (as the OSM edges are),
        # so emit the reverse too or the sidewalk is one-way to a router.
        rows.append({
            **props,
            "_id": edge_id(v_lon, v_lat, u_lon, u_lat,
                           f"sidewalk|{c.x:.6f},{c.y:.6f}", "nyc_planimetric_sidewalks"),
            "_u_id": vid,
            "_v_id": uid,
            "geometry": LineString(coords[::-1]),
        })
        n_centerline_ok += 1

    click.echo(f"    Planimetric gap-fill: {n_centerline_ok} new sidewalk edges "
               f"(skipped {n_skipped_covered} covered, {n_skipped_duplicate} on an OSM "
               f"crossing or footway, {n_centerline_fail} centerline failures)")

    if not rows:
        return gpd.GeoDataFrame(columns=["_id", "_u_id", "_v_id", "geometry"],
                                geometry="geometry", crs="EPSG:4326")

    return gpd.GeoDataFrame(rows, geometry="geometry", crs="EPSG:4326")


# ---------------------------------------------------------------------------
# Sidewalk width from planimetric polygons
# ---------------------------------------------------------------------------

def _join_widths_from_planimetric(sidewalks: gpd.GeoDataFrame,
                                   plan_gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Assign width (metres) to OSM sidewalk edges via planimetric polygon lookup.

    For each sidewalk edge centroid, find the containing planimetric polygon and
    compute its width using the Cauchy mean width formula: 2*area/perimeter.
    Only assigns width when the centroid falls inside a polygon.
    """
    if len(plan_gdf) == 0 or len(sidewalks) == 0:
        return sidewalks

    plan_proj = plan_gdf.to_crs("EPSG:32618").copy()
    def _poly_width(p) -> float | None:
        if p is None or p.is_empty:
            return None
        if p.geom_type not in ("Polygon", "MultiPolygon"):
            return None
        # .length counts interior rings too: many planimetric sidewalks are
        # rings around a block, and the outer ring alone doubles the width.
        perim = p.length
        return round(2.0 * p.area / perim, 2) if perim > 0 else None

    plan_proj["_width_m"] = plan_proj.geometry.apply(_poly_width)

    sw_proj = sidewalks.to_crs("EPSG:32618").copy()
    sw_proj["_orig_index"] = sw_proj.index
    sw_centroids = sw_proj.copy()
    sw_centroids["geometry"] = sw_proj.geometry.centroid

    joined = gpd.sjoin(
        sw_centroids[["_orig_index", "geometry"]],
        plan_proj[["geometry", "_width_m"]],
        how="left",
        predicate="within",
    )
    # Take first planimetric match per edge (edges can span polygon boundaries).
    width_map = joined.groupby("_orig_index")["_width_m"].first()

    sidewalks = sidewalks.copy()
    plan_widths = pd.Series(sidewalks.index.map(width_map), index=sidewalks.index)
    if "width" in sidewalks.columns:
        # OSM-surveyed widths win; planimetric only fills the gaps.
        sidewalks["width"] = sidewalks["width"].fillna(plan_widths)
    else:
        sidewalks["width"] = plan_widths
    n_with_width = sidewalks["width"].notna().sum()
    click.echo(f"    Width assigned to {n_with_width:,}/{len(sidewalks):,} OSM sidewalk edges")
    return sidewalks


# ---------------------------------------------------------------------------
# Borough boundaries → region MultiPolygon + per-feature ext:borough
# ---------------------------------------------------------------------------

def _build_region_polygon(boroughs_gdf: gpd.GeoDataFrame) -> dict:
    """Build the OSW root metadata region as a GeoJSON MultiPolygon."""
    union = unary_union(boroughs_gdf.geometry)
    if union.geom_type == "Polygon":
        union = MultiPolygon([union])
    return mapping(union)


def _tag_borough(gdf: gpd.GeoDataFrame,
                 boroughs_gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Spatial join to add ext:borough to features that lack it."""
    if "ext:borough" in gdf.columns:
        # Already tagged (e.g., from OSMnx per-borough extraction).
        return gdf

    boroughs_proj = boroughs_gdf[["boro_name", "geometry"]].copy()
    boroughs_proj = boroughs_proj.rename(columns={"boro_name": "ext:borough"})

    # Use centroid for join to handle edge cases where geometry spans boroughs.
    # Project to a metric CRS for accurate centroid computation.
    gdf_centroids = gdf.copy()
    gdf_centroids["geometry"] = gdf.to_crs("EPSG:32618").geometry.centroid.to_crs("EPSG:4326")

    joined = gpd.sjoin(
        gdf_centroids[["geometry"]].reset_index(),
        boroughs_proj,
        how="left",
        predicate="within",
    )
    # A centroid inside two overlapping borough polygons matches twice; keep
    # the first so the result lines up with gdf.
    joined = joined[~joined.index.duplicated(keep="first")]
    gdf["ext:borough"] = joined["ext:borough"].values
    return gdf


# ---------------------------------------------------------------------------
# MTA ADA station → ext:ada_accessible annotation
# ---------------------------------------------------------------------------

def _build_ada_index(mta_gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Return the MTA ADA station GDF in WGS-84 for downstream annotation."""
    return mta_gdf[mta_gdf.geometry.notna()].copy()


# ---------------------------------------------------------------------------
# Stage entry point
# ---------------------------------------------------------------------------

def run(sources: dict, build_cfg: dict, repo_root: Path) -> None:
    """Stage 3: map cleaned source data to OSW-conformant features."""
    clean_dir  = repo_root / build_cfg["dirs"]["clean"]
    staged_dir = repo_root / build_cfg["dirs"]["staged"]
    staged_dir.mkdir(parents=True, exist_ok=True)

    raw_dir   = repo_root / build_cfg["dirs"]["raw"]
    manifest  = load_manifest(raw_dir)
    pipeline_version = build_cfg.get("pipeline_version", "unknown")

    # Load cleaned sources.
    click.echo("  Loading cleaned sources...")
    boroughs_gdf = gpd.read_file(clean_dir / "nyc_boroughs.geojson")
    osm_edges    = gpd.read_file(clean_dir / "osm_walk.geojson")
    ramps_gdf    = gpd.read_file(clean_dir / "nyc_dot_ramps.geojson")
    plan_gdf     = gpd.read_file(clean_dir / "nyc_planimetric_sidewalks.geojson")

    mta_file = clean_dir / "mta_ada_stations.geojson"
    mta_gdf  = gpd.read_file(mta_file) if mta_file.exists() else None

    click.echo(f"    OSM edges: {len(osm_edges)}")
    click.echo(f"    DOT ramps: {len(ramps_gdf)}")
    click.echo(f"    Planimetric polygons: {len(plan_gdf)}")
    click.echo(f"    MTA stations: {len(mta_gdf) if mta_gdf is not None else 'N/A'}")

    # --- Transform 1: OSM edges → OSW edge types ---
    click.echo("\n  Mapping OSM edges to OSW schema...")
    sidewalks, crossings, footways, streets, zones = _osm_edges_to_osw(
        osm_edges, pipeline_version, manifest
    )

    # --- Transform 1b: Assign width to OSM sidewalks from planimetric polygons ---
    click.echo("\n  Assigning sidewalk widths from planimetric polygons...")
    sidewalks = _join_widths_from_planimetric(sidewalks, plan_gdf)

    # --- Transform 2: DOT ramps → CurbRamp nodes ---
    click.echo("\n  Mapping DOT ramps to CurbRamp nodes...")
    curb_nodes = _ramps_to_curb_nodes(ramps_gdf, pipeline_version, manifest)

    # --- Transform 3: Planimetric → gap-fill sidewalk edges ---
    click.echo("\n  Deriving gap-fill sidewalk edges from planimetric polygons...")
    plan_sidewalks = _planimetric_to_sidewalk_edges(
        plan_gdf, sidewalks, build_cfg, pipeline_version, manifest,
        osm_pedestrian_gdf=pd.concat(
            [g[["geometry"]] for g in (sidewalks, crossings, footways) if len(g) > 0]),
    )

    # Gap-fill edges have no OSMnx borough tag.
    if len(plan_sidewalks) > 0:
        _tag_borough(plan_sidewalks, boroughs_gdf)

    # The gap-fill centrelines stay out of the graph. In a sample checked over
    # orthoimagery half of them lay on a sidewalk and the rest on driveways,
    # lots and yards, and almost none touches the network. Stage 6 ships them
    # as a sidecar file for whoever wants to check them.
    all_sidewalks = sidewalks
    click.echo(f"\n  Sidewalk edges: {len(sidewalks)} from OSM; "
               f"{len(plan_sidewalks)} planimetric gap-fill edges kept apart")

    # --- Transform 4: Borough tags ---
    click.echo("\n  Tagging features with ext:borough...")
    for gdf in [crossings, footways, streets, curb_nodes]:
        _tag_borough(gdf, boroughs_gdf)

    # --- Save staged feature files ---
    outputs = {
        "sidewalks":   all_sidewalks,
        "crossings":   crossings,
        "footways":    footways,
        "streets":     streets,
        "curb_nodes":  curb_nodes,
        "zones":       zones,
        "gapfill_sidewalks": plan_sidewalks,
    }
    # GeoJSON drivers do not round-trip a list field; Stage 4 parses it back.
    if len(zones) > 0:
        zones["_w_id"] = zones["_w_id"].map(json.dumps)

    # Sources tag boroughs three ways (OSMnx region slugs, DOT display names,
    # boro_name from the boundaries file); normalize all of them to the
    # two-letter codes SCHEMA.md documents.
    for gdf in outputs.values():
        if "ext:borough" in gdf.columns:
            gdf["ext:borough"] = gdf["ext:borough"].map(borough_code)

    click.echo()
    for name, gdf in outputs.items():
        out_path = staged_dir / f"{name}.geojson"
        if len(gdf) == 0 and name in ("gapfill_sidewalks", "zones"):
            out_path.unlink(missing_ok=True)   # or Stage 6 ships a stale one
            continue
        gdf.to_file(out_path, driver="GeoJSON")
        click.echo(f"  Staged {name}: {len(gdf)} features → {out_path.name}")

    # Save the region MultiPolygon for use in assemble + export.
    region = _build_region_polygon(boroughs_gdf)
    region_path = staged_dir / "region.json"
    region_path.write_text(json.dumps(region, indent=2))
    click.echo(f"  Region MultiPolygon → {region_path.name}")

    # Save MTA ADA index if available.
    if mta_gdf is not None:
        ada_index = _build_ada_index(mta_gdf)
        ada_path  = staged_dir / "mta_ada_stations.geojson"
        ada_index.to_file(ada_path, driver="GeoJSON")
        click.echo(f"  MTA ADA index: {len(ada_index)} stations → {ada_path.name}")
