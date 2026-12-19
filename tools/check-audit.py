import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    card = json.load(source)
# Newer hirsel wraps the card in the v2 command envelope.
card = card.get("result", card)

packages = {package["id"]: package["card"] for package in card["packages"]}
if set(packages) - {"hirsel.ai/parquet@1", "hirsel.ai/bitpack@1"}:
    raise SystemExit(f"unexpected packages: {sorted(packages)}")
if packages.get("hirsel.ai/bitpack@1", {"verdict": "pure"})["verdict"] != "pure":
    raise SystemExit("bitpack reached authority")
package = packages["hirsel.ai/parquet@1"]
# The only authority parquet can exercise is what a caller hands it: the
# byte-range fetch closure and the codec functions of T.
for export, carried in package.get("carried", {}).items():
    if (set(carried["takes"]) | set(carried["returns"])) - {"function"}:
        raise SystemExit(f"{export} carries more than function values: {carried}")
if package["verdict"] not in ("pure", "conditional", []) or package.get("witness"):
    raise SystemExit(f"package reached authority: {package['verdict']} {package.get('witness')}")

for export, reach in package["reached"].items():
    if reach["kinds"]:
        raise SystemExit(f"{export} reached authority: {reach['kinds']}")
    if reach["unresolved"] is not None or reach["contained"] or reach["provided"]:
        raise SystemExit(f"unexpected authority shape in {export}: {reach}")
if not package["reached"]:
    raise SystemExit("the example reached no export")
print(f"{len(package['reached'])} exports reach no authority of their own")
