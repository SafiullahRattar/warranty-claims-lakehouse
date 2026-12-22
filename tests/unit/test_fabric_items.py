"""The Fabric items are source files in Fabric's Git format: check they stay well formed."""

import ast
import json
from pathlib import Path

import pytest

FABRIC = Path(__file__).parents[2] / "fabric"
NOTEBOOKS = sorted((FABRIC / "notebooks").glob("*.Notebook"))
CELL_MARKERS = ("# CELL ********************", "# PARAMETERS CELL ********************")
THIS_WORKSPACE = "00000000-0000-0000-0000-000000000000"

notebooks = pytest.mark.parametrize("folder", NOTEBOOKS, ids=lambda folder: folder.name)


def _platform(folder: Path) -> dict:
    return json.loads((folder / ".platform").read_text(encoding="utf-8"))


def _logical_id(item: str) -> str:
    return _platform(FABRIC / item)["config"]["logicalId"]


def _metadata(folder: Path) -> dict:
    """The notebook level metadata: the first `# META` block of the source."""
    source = (folder / "notebook-content.py").read_text(encoding="utf-8")
    block = source.split("# METADATA ********************")[1].split("# MARKDOWN")[0]
    return json.loads("".join(line.removeprefix("# META") for line in block.splitlines()))


def test_there_is_a_notebook_for_each_layer_and_the_gate():
    assert [folder.name for folder in NOTEBOOKS] == [
        "01_bronze.Notebook",
        "02_silver.Notebook",
        "03_gold.Notebook",
        "04_quality.Notebook",
    ]


@notebooks
def test_notebook_source_is_in_fabric_git_format(folder):
    source = (folder / "notebook-content.py").read_text(encoding="utf-8")
    assert source.startswith("# Fabric notebook source\n\n# METADATA ********************\n")
    assert _metadata(folder)["kernel_info"] == {"name": "synapse_pyspark"}
    assert source.count("# PARAMETERS CELL ********************") == 1
    cells = sum(source.count(marker) for marker in CELL_MARKERS)
    # Notebook metadata once, then one metadata block per code cell.
    assert source.count("# METADATA ********************") == cells + 1
    ast.parse(source)


@notebooks
def test_notebook_names_its_lakehouse_and_environment_by_logical_id(folder):
    """So the same source binds to the Lakehouse and Environment of whichever workspace it is in."""
    dependencies = _metadata(folder)["dependencies"]
    lakehouse = _logical_id("warranty_claims.Lakehouse")
    assert dependencies["lakehouse"] == {
        "default_lakehouse": lakehouse,
        "default_lakehouse_name": "warranty_claims",
        "default_lakehouse_workspace_id": THIS_WORKSPACE,
        "known_lakehouses": [{"id": lakehouse}],
    }
    assert dependencies["environment"] == {
        "environmentId": _logical_id("warranty_lakehouse.Environment"),
        "workspaceId": THIS_WORKSPACE,
    }


@pytest.mark.parametrize(
    "folder",
    [*NOTEBOOKS, FABRIC / "warranty_claims.Lakehouse", FABRIC / "warranty_lakehouse.Environment"],
    ids=lambda folder: folder.name,
)
def test_platform_file_names_the_item(folder):
    metadata = _platform(folder)["metadata"]
    assert f"{metadata['displayName']}.{metadata['type']}" == folder.name


def test_logical_ids_are_unique():
    folders = [*NOTEBOOKS, *FABRIC.glob("*.Lakehouse"), *FABRIC.glob("*.Environment")]
    ids = {_platform(folder)["config"]["logicalId"] for folder in folders}
    assert len(ids) == len(folders) == 6


def test_lakehouse_has_schemas_enabled():
    metadata = FABRIC / "warranty_claims.Lakehouse" / "lakehouse.metadata.json"
    assert json.loads(metadata.read_text(encoding="utf-8")) == {"defaultSchema": "dbo"}
