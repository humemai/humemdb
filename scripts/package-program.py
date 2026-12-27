"""The file of the program for GitHub Releases, from the wheel that `maturin build -b bin` made of
crates/humemdb-server: humemdb-<version>-<target>.tar.gz (.zip on Windows) with the program, the licence of
HumemDB, and the licence texts of what is compiled into it.

    python scripts/package-program.py WHEEL TARGET OUT_DIR

The texts are those of the Python wheel, whose crates include the server's.
"""

import io
import sys
import tarfile
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = ROOT / "crates" / "humemdb-python"


def main(wheel: str, target: str, out: str) -> None:
    with zipfile.ZipFile(wheel) as z:
        [program] = [n for n in z.namelist() if ".data/scripts/" in n]
        program_name, program_bytes = program.rsplit("/", 1)[1], z.read(program)
    version = Path(wheel).name.split("-")[1]
    name = f"humemdb-{version}-{target}"

    project = tomllib.loads((PACKAGE / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    files = [(program_name, program_bytes, 0o755)]
    for pattern in project["license-files"]:
        found = sorted(PACKAGE.glob(pattern))
        if not found:
            sys.exit(f"no licence text matches {pattern}")
        files += [(p.relative_to(PACKAGE).as_posix(), p.read_bytes(), 0o644) for p in found]

    Path(out).mkdir(parents=True, exist_ok=True)
    if "windows" in target:
        path = Path(out, name + ".zip")
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
            for member, data, _ in files:
                z.writestr(f"{name}/{member}", data)
    else:
        path = Path(out, name + ".tar.gz")
        with tarfile.open(path, "w:gz") as tar:
            for member, data, mode in files:
                info = tarfile.TarInfo(f"{name}/{member}")
                info.size, info.mode = len(data), mode
                tar.addfile(info, io.BytesIO(data))
    print(f"{path}: {path.stat().st_size} bytes, the program {len(program_bytes)} bytes")


if __name__ == "__main__":
    main(*sys.argv[1:])
