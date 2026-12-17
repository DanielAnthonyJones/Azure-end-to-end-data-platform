from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

REQUIRED_FOLDERS = [
    "phase1_lakehouse",
    "phase2_streaming",
    "phase3_serving",
    "phase4_mlops",
    ".github/workflows",
]


@pytest.mark.parametrize("folder", REQUIRED_FOLDERS)
def test_required_folder_exists(folder):
    assert (ROOT / folder).is_dir(), f"Missing required folder: {folder}"


def test_evaluate_workflow_exists():
    assert (ROOT / ".github/workflows/evaluate.yml").is_file()
