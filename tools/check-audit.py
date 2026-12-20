import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    card = json.load(source)
# Newer hirsel wraps the card in the v2 command envelope.
card = card.get("result", card)

packages = {package["id"]: package["card"] for package in card["packages"]}
if set(packages) - {"hirsel.ai/parquet@2", "hirsel.ai/bitpack@1"}:
    raise SystemExit(f"unexpected packages: {sorted(packages)}")
if packages.get("hirsel.ai/bitpack@1", {"verdict": "pure"})["verdict"] != "pure":
    raise SystemExit("bitpack reached authority")
package = packages["hirsel.ai/parquet@2"]

# Single-threaded exports hold no authority of their own (only caller-supplied
# function values). Opt-in `*_parallel` exports may carry and reach `Tasks` only.
verdict = package["verdict"]
if verdict not in ("pure", "conditional", [], ["Tasks"]):
    raise SystemExit(f"package reached unexpected authority: {verdict} {package.get('witness')}")
if set(package.get("witness", {})) - {"Tasks"}:
    raise SystemExit(f"package witness includes non-Tasks authority: {package.get('witness')}")

for export, carried in package.get("carried", {}).items():
    allowed = {"function", "Tasks"} if export.endswith("_parallel") else {"function"}
    extra = (set(carried["takes"]) | set(carried["returns"])) - allowed
    if extra:
        raise SystemExit(f"{export} carries unexpected authority {sorted(extra)}: {carried}")

zero_auth = 0
parallel_auth = 0
for export, reach in package["reached"].items():
    if export.endswith("_parallel"):
        if set(reach["kinds"]) - {"Tasks"}:
            raise SystemExit(f"{export} reached non-Tasks authority: {reach['kinds']}")
        if reach["kinds"]:
            parallel_auth += 1
        else:
            zero_auth += 1
    else:
        if reach["kinds"]:
            raise SystemExit(f"single-threaded {export} reached authority: {reach['kinds']}")
        zero_auth += 1
    if reach["unresolved"] is not None or reach["contained"] or reach["provided"]:
        raise SystemExit(f"unexpected authority shape in {export}: {reach}")

if zero_auth == 0:
    raise SystemExit("the example reached no zero-authority export")
print(
    f"{zero_auth} exports reach no authority of their own; "
    f"{parallel_auth} opt-in parallel exports reach Tasks only"
)
