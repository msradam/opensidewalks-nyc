"""Pass or fail for a build, from the JSON validators/post_build_checks.py writes.

The pipeline stages warn and carry on when an input is missing (no terrain
tiles, no LiDAR, a failed download), so a build can finish with a file the
official validator accepts and that is still wrong. These are the checks
that caught such a file, as thresholds. post_build_checks.py calls
failures() on its own results and exits 1 when any fail.

usage: python validators/gate.py CHECKS_JSON
"""
import json
import sys
from pathlib import Path

# Share of nodes at exactly 0.0 m above which the terrain sampling is taken
# to have broken. v0.3.3 has 0.04% city-wide and at most 0.12% in a borough;
# v0.3.1, with the sampling bug, had most of its nodes there.
MAX_ZERO_ELEVATION_SHARE = 0.01
# Staten Island has no walkable link to the rest, so its share is 0.
JOINED_BOROUGHS = ("MN", "BK", "QN", "BX")


def failures(checks: dict) -> list[str]:
    """One line for each check the build fails. An empty list is a pass.

    A block the checks did not write is a failure too: a gate that passes on
    what was never measured is the fault this is here to catch.
    """
    out = []

    def block(name):
        if not isinstance(checks.get(name), dict):
            out.append(f"{name}: not in the checks")
            return {}
        return checks[name]

    for borough, e in block("elevation").items():
        if e.get("share_zero", 0) > MAX_ZERO_ELEVATION_SHARE:
            out.append(f"elevation: {e['share_zero']:.1%} of nodes in {borough} are at exactly 0.0 m "
                       f"(limit {MAX_ZERO_ELEVATION_SHARE:.0%})")
    for borough, c in (block("components").get("by_borough") or {}).items():
        if borough in JOINED_BOROUGHS and not c.get("share_in_citywide_largest"):
            out.append(f"components: no pedestrian node of {borough} is in the largest component")
    form = block("form")
    counts = [("gap_fill", "edges_in_graph", block("gap_fill")),
              ("form", "edge_ends_off_their_node", form),
              ("form", "coordinates_over_7_decimals", form),
              ("curb", "nodes_with_sentinel_slope", block("curb"))]
    for name, key, found in counts:
        if found and found.get(key) is None:
            out.append(f"{name}: {key} not in the checks")
        elif found.get(key):
            out.append(f"{name}: {key} is {found[key]:,}, must be 0")
    if "one_direction_only" not in checks:
        out.append("one_direction_only: not in the checks")
    elif checks["one_direction_only"]:
        out.append(f"one_direction_only: {checks['one_direction_only']}")
    return out


if __name__ == "__main__":
    failed = failures(json.loads(Path(sys.argv[1]).read_text()))
    for line in failed:
        print("FAIL", line)
    print(f"{len(failed)} failed")
    sys.exit(1 if failed else 0)
