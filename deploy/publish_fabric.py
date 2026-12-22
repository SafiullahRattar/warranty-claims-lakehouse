"""Publish the Fabric items under fabric/ to one workspace with fabric-cicd.

Run by the deployment stages of azure-pipelines.yml inside an AzureCLI task, so the service
connection of the stage is the identity that publishes:

    python deploy/publish_fabric.py --workspace-id <guid> --wheel dist/<name>.whl

The wheel is copied into the Environment item first, so fabric-cicd uploads it as a custom
library and publishes the Environment before the notebooks that use it.

Nothing in the items is specific to one workspace. The notebooks name their Lakehouse and
Environment by logical id and the workspace by the all-zero id, and fabric-cicd swaps in the
ids of the target workspace as it publishes.
"""

import argparse
import shutil
from pathlib import Path

from azure.identity import AzureCliCredential
from fabric_cicd import FabricWorkspace, publish_all_items

ITEMS = Path(__file__).resolve().parents[1] / "fabric"
ITEM_TYPES = ["Lakehouse", "Environment", "Notebook"]
CUSTOM_LIBRARIES = ITEMS / "warranty_lakehouse.Environment" / "Libraries" / "CustomLibraries"


def stage_wheel(wheel: Path) -> Path:
    """Make `wheel` the only custom library of the Environment item."""
    shutil.rmtree(CUSTOM_LIBRARIES, ignore_errors=True)
    CUSTOM_LIBRARIES.mkdir(parents=True)
    return Path(shutil.copy2(wheel, CUSTOM_LIBRARIES))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--workspace-id", required=True, help="Target Fabric workspace")
    parser.add_argument("--wheel", required=True, type=Path, help="Built warranty_lakehouse wheel")
    args = parser.parse_args()

    print(f"Staged {stage_wheel(args.wheel).name} in the Environment item")
    workspace = FabricWorkspace(
        workspace_id=args.workspace_id,
        repository_directory=str(ITEMS),
        item_type_in_scope=ITEM_TYPES,
        token_credential=AzureCliCredential(),
    )
    publish_all_items(workspace)


if __name__ == "__main__":
    main()
