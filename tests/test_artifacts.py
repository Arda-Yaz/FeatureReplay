import json
from pathlib import Path

import pytest

from feature_replay import artifacts
from feature_replay.verification import export_predictions


def test_saved_artifacts_detect_corruption(tmp_path: Path) -> None:
    for name in artifacts.ARTIFACT_FILES:
        (tmp_path / name).write_text("{}", encoding="utf-8")
    path = tmp_path / "predictions.csv.gz"
    export_predictions(path, [], dataset_version="fixture", contract_version="1")
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps({"artifacts": artifacts.inventory(tmp_path, 0)}), encoding="utf-8"
    )
    artifacts.verify(tmp_path)

    manifest.write_text(
        json.dumps({"artifacts": artifacts.inventory(tmp_path, 1)}), encoding="utf-8"
    )
    with pytest.raises(ValueError, match=r"predictions.csv.gz: prediction row count"):
        artifacts.verify(tmp_path)

    path.write_bytes(path.read_bytes()[:10])
    with pytest.raises(ValueError, match=r"predictions.csv.gz: checksum mismatch"):
        artifacts.verify(tmp_path)
