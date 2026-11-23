"""
Convert the `# %%`-delimited notebook sources in notebooks/ into .ipynb files that can be imported
straight into Microsoft Fabric (Data Engineering -> Import notebook).

Conventions in the .py sources
    # %%                      code cell
    # %% [markdown]           markdown cell (each line prefixed with '# ')
    # %% tags=["parameters"]  code cell tagged as the pipeline *parameters* cell
    # MAGIC %run nb_00_config  becomes the line `%run nb_00_config` (notebook magic) in the .ipynb

Usage
    python tools/py_to_ipynb.py            # write notebooks/ipynb/*.ipynb
    python tools/py_to_ipynb.py --check     # exit 1 if the committed .ipynb files are out of date (used in CI)
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "notebooks"
OUT = SRC / "ipynb"
CELL_RE = re.compile(r"^# %%(?P<rest>.*)$")


def _source_lines(lines: list[str]) -> list[str]:
    # ipynb stores each line with its trailing newline except the last one.
    text = "\n".join(lines).strip("\n")
    parts = text.split("\n")
    return [p + "\n" for p in parts[:-1]] + [parts[-1]] if parts and parts != [""] else []


def convert(py_path: Path) -> dict:
    cells: list[dict] = []
    current: list[str] = []
    kind, tags = None, []

    def flush():
        nonlocal current, kind, tags
        if kind is None:
            current = []
            return
        if kind == "markdown":
            body = [re.sub(r"^# ?", "", ln) for ln in current]
            cells.append({"cell_type": "markdown", "metadata": {}, "source": _source_lines(body)})
        else:
            body = [ln[len("# MAGIC "):] if ln.startswith("# MAGIC ") else ln for ln in current]
            meta = {"tags": tags} if tags else {}
            cells.append({
                "cell_type": "code", "execution_count": None, "metadata": meta, "outputs": [],
                "source": _source_lines(body),
            })
        current, kind, tags = [], None, []

    for line in py_path.read_text(encoding="utf-8").splitlines():
        m = CELL_RE.match(line)
        if m:
            flush()
            rest = m.group("rest").strip()
            kind = "markdown" if rest.startswith("[markdown]") else "code"
            tags = []
            tm = re.search(r"tags=(\[.*?\])", rest)
            if tm:
                tags = json.loads(tm.group(1).replace("'", '"'))
        elif kind is not None:
            current.append(line)
    flush()

    return {
        "cells": [c for c in cells if c["source"]],
        "metadata": {
            "language_info": {"name": "python"},
            "kernel_info": {"name": "synapse_pyspark"},
            "microsoft": {"language": "python", "language_group": "synapse_pyspark"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="fail if committed notebooks are stale")
    args = ap.parse_args()

    OUT.mkdir(parents=True, exist_ok=True)
    stale = []
    for py in sorted(SRC.glob("nb_*.py")):
        nb = json.dumps(convert(py), indent=1, ensure_ascii=False) + "\n"
        target = OUT / (py.stem + ".ipynb")
        if args.check:
            if not target.exists() or target.read_text(encoding="utf-8") != nb:
                stale.append(target.name)
        else:
            target.write_text(nb, encoding="utf-8")
            print(f"wrote {target.relative_to(ROOT)}")
    if stale:
        print("Out of date (run `python tools/py_to_ipynb.py`):", ", ".join(stale))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
