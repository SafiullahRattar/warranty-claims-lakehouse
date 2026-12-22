import ast
import importlib
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

NOTEBOOKS = sorted((Path(__file__).parents[2] / "fabric" / "notebooks").glob("*.Notebook"))


@pytest.mark.parametrize("folder", NOTEBOOKS, ids=lambda folder: folder.name)
def test_notebook_only_calls_names_the_package_provides(folder):
    tree = ast.parse((folder / "notebook-content.py").read_text(encoding="utf-8"))
    imports = [node for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)]
    package_imports = [node for node in imports if node.module.startswith("warranty_lakehouse")]
    assert package_imports
    for node in package_imports:
        module = importlib.import_module(node.module)
        for alias in node.names:
            assert hasattr(module, alias.name), f"{node.module} has no {alias.name}"
