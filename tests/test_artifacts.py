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


def test_compare_runs_marks_incompatible_benchmarks(tmp_path: Path) -> None:
    before, after = tmp_path / "before", tmp_path / "after"
    for run, concurrency, latency in ((before, 5, 10), (after, 10, 12)):
        run.mkdir()
        documents = {
            "manifest": {"feature_contract_version": "1"},
            "report": {"leakage": {"prediction_rows": 30, "affected_rows": 3, "leakage_rate": 0.1}},
            "benchmark": {
                "connection_mode": "shared-pool",
                "concurrency": concurrency,
                "requests": 100,
                "warmup_requests": 10,
                "customer_sample_size": 5,
                "p95_ms": latency,
                "errors": 0,
            },
        }
        for name, contents in documents.items():
            (run / f"{name}.json").write_text(json.dumps(contents), encoding="utf-8")
    same = artifacts.compare(before, before)
    assert same["warnings"] == []
    assert same["leakage_rate_percentage_points"]["delta"] == 0
    assert same["benchmark"]["p95_ms"]["delta"] == 0
    result = artifacts.compare(before, after)
    assert "Benchmark workloads differ" in result["warnings"][0]
    assert result["benchmark"]["p95_ms"] == {"before": 10, "after": 12, "delta": None}
