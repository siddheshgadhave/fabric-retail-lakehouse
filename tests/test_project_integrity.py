"""Static integrity tests: DQ config is well-formed, notebooks compile and the .ipynb exports are in sync.

These run without Spark/Fabric, so they work in CI on a plain GitHub runner.
"""
import ast
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
import py_to_ipynb  # noqa: E402

CFG = json.loads((ROOT / "config" / "dq_rules.json").read_text())
NOTEBOOKS = sorted((ROOT / "notebooks").glob("nb_*.py"))
VALID_SEVERITY = {"error", "warn"}
VALID_OPERATORS = {"<=", "<", ">=", ">", "=="}
KNOWN_ENTITIES = {"customers", "products", "stores", "orders", "order_items"}


# ---------------------------------------------------------------- DQ config
def test_entities_are_known_and_rules_well_formed():
    assert set(CFG["entities"]) <= KNOWN_ENTITIES
    for entity, rules in CFG["entities"].items():
        names = [r["name"] for r in rules]
        assert len(names) == len(set(names)), f"duplicate rule names in {entity}"
        for r in rules:
            assert r["severity"] in VALID_SEVERITY
            assert r["expr"].strip()
            assert r["expr"].count("(") == r["expr"].count(")"), r["name"]
            assert r["expr"].count("'") % 2 == 0, r["name"]


def test_checks_well_formed_and_unique():
    names = [c["name"] for c in CFG["checks"]]
    assert len(names) == len(set(names))
    for c in CFG["checks"]:
        assert c["severity"] in VALID_SEVERITY
        assert c["operator"] in VALID_OPERATORS
        assert isinstance(c["threshold"], (int, float))
        assert c["sql"].lstrip().upper().startswith("SELECT"), c["name"]
        assert c["sql"].count("(") == c["sql"].count(")"), c["name"]


def test_checks_only_reference_medallion_schemas():
    for c in CFG["checks"]:
        for table in re.findall(r"\b(?:FROM|JOIN)\s+([a-z_]+\.[a-z_0-9]+)", c["sql"], flags=re.I):
            assert table.split(".")[0] in {"bronze", "silver", "gold", "ops"}, (c["name"], table)


def test_every_error_rule_has_a_matching_generator_defect():
    """The sample data must actually exercise the main DQ rules (otherwise the demo shows nothing)."""
    gen = (ROOT / "data_generator" / "generate_data.py").read_text()
    for marker in ["NULL customer ids", "future-dated", "unparseable", "duplicates", "negative qty"]:
        assert marker in gen, marker


# ---------------------------------------------------------------- notebooks
@pytest.mark.parametrize("path", NOTEBOOKS, ids=lambda p: p.name)
def test_notebook_source_is_valid_python(path):
    ast.parse(path.read_text(), filename=str(path))


@pytest.mark.parametrize("path", NOTEBOOKS, ids=lambda p: p.name)
def test_notebook_converts_to_valid_ipynb(path):
    nb = py_to_ipynb.convert(path)
    assert nb["nbformat"] == 4 and nb["cells"]
    for cell in nb["cells"]:
        assert cell["cell_type"] in {"code", "markdown"}
        if cell["cell_type"] == "code":
            ast.parse("".join(l for l in cell["source"] if not l.startswith("%")))


@pytest.mark.parametrize("path", [p for p in NOTEBOOKS if p.name != "nb_00_config.py"], ids=lambda p: p.name)
def test_notebooks_import_shared_config_and_declare_parameters(path):
    nb = py_to_ipynb.convert(path)
    code = [c for c in nb["cells"] if c["cell_type"] == "code"]
    assert any("".join(c["source"]).startswith("%run nb_00_config") for c in code), "missing %run nb_00_config"
    assert any("parameters" in c["metadata"].get("tags", []) for c in code), "missing parameters cell"


def test_committed_ipynb_files_are_up_to_date():
    assert py_to_ipynb.main.__name__  # import sanity
    for py in NOTEBOOKS:
        expected = json.dumps(py_to_ipynb.convert(py), indent=1, ensure_ascii=False) + "\n"
        target = ROOT / "notebooks" / "ipynb" / f"{py.stem}.ipynb"
        assert target.exists(), f"{target.name} missing — run python tools/py_to_ipynb.py"
        assert target.read_text(encoding="utf-8") == expected, f"{target.name} is stale — run python tools/py_to_ipynb.py"
