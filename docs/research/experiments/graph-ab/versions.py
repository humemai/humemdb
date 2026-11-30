"""Write results/versions.json: every package of the five arms with its locked checksum.

    uv run --no-project python versions.py RESULTS_DIR
Image digests and the two native files are added by versions.sh.
"""

import json
import sys
import tomllib
from pathlib import Path

here = Path(__file__).resolve().parent
lock = tomllib.loads((here / "docker" / "uv.lock").read_text())
python = {}
for package in lock["package"]:
    if package["name"] == "graph-ab-arms":
        continue
    wheels = package.get("wheels", [])
    linux = [w for w in wheels if "x86_64" in w["url"] and "manylinux" in w["url"] or w["url"].endswith("py3-none-any.whl")]
    python[package["name"]] = {"version": package["version"], "registry": package["source"]["registry"],
                               "wheels_used": [{"file": w["url"].rsplit("/", 1)[1], "hash": w["hash"]} for w in linux
                                               if "cp314" in w["url"] or "abi3" in w["url"] or "py3-none" in w["url"]]}
node = json.loads((here / "docker" / "package-lock.json").read_text())["packages"]
npm = {k.removeprefix("node_modules/"): {"version": v["version"], "integrity": v["integrity"], "resolved": v["resolved"]}
       for k, v in node.items() if k}
Path(sys.argv[1]).mkdir(exist_ok=True)
(Path(sys.argv[1]) / "versions.json").write_text(json.dumps({"python": python, "npm": npm}, indent=1) + "\n")
print(json.dumps({k: v["version"] for k, v in python.items()}), {k: v["version"] for k, v in npm.items()})
