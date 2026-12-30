"""Stream relations only from the pinned extract; count multipolygon pedestrian areas and collect their outer way ids."""
import osmium, sys, json
from collections import Counter
c = Counter(); names = Counter(); outers = {}
for o in osmium.FileProcessor(sys.argv[1], osmium.osm.RELATION):
    t = o.tags
    if t.get("type") != "multipolygon":
        continue
    hw = t.get("highway")
    if hw in ("pedestrian", "footway", "path"):
        c[(hw, t.get("area"), t.get("foot"), t.get("access"))] += 1
        outers[o.id] = {"name": t.get("name"), "hw": hw, "ways": [m.ref for m in o.members if m.type == "w"]}
print("state-wide multipolygon relations with highway=pedestrian|footway|path:", sum(c.values()))
for k, v in c.most_common(12): print("  ", v, k)
json.dump(outers, open(sys.argv[2], "w"))
