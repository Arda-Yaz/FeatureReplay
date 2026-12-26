import argparse
import json
from pathlib import Path

import pytest

from feature_replay import demo


def test_build_fingerprints_track_source_and_lockfile(tmp_path: Path) -> None:
    package = tmp_path / "package"
    package.mkdir()
    source = package / "main.py"
    lock = tmp_path / "uv.lock"
    source.write_text("old", encoding="utf-8")
    assert demo.build_fingerprints(package, lock)["lockfile_sha256"] is None
    lock.write_text("locked", encoding="utf-8")
    before = demo.build_fingerprints(package, lock)
    source.write_text("new", encoding="utf-8")
    after = demo.build_fingerprints(package, lock)
    assert before["source_sha256"] != after["source_sha256"]
    assert before["lockfile_sha256"] == after["lockfile_sha256"]


def test_demo_retains_successful_and_failed_attempts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    args = argparse.Namespace(artifacts=tmp_path)
    attempts: list[Path] = []

    def experiment(args: argparse.Namespace, output: Path) -> int:
        attempts.append(output)
        for name in demo.ARTIFACT_FILES:
            (output / name).write_bytes(f"{len(attempts)}-{name}".encode())
        return int(len(attempts) == 2)

    monkeypatch.setattr(demo, "_run_experiment", experiment)
    marker = tmp_path / "latest-success.txt"
    assert demo.run(args) == 0
    assert demo.run(args) == 1
    assert (tmp_path / marker.read_text().strip()) == attempts[0]
    for name in demo.ARTIFACT_FILES:
        assert (tmp_path / name).read_bytes() == (attempts[0] / name).read_bytes()
        assert (attempts[1] / name).read_bytes() == f"2-{name}".encode()

    assert demo.run(args) == 0
    assert (tmp_path / marker.read_text().strip()) == attempts[2]
    for name in demo.ARTIFACT_FILES:
        assert (tmp_path / name).read_bytes() == f"3-{name}".encode()
        assert (attempts[0] / name).read_bytes() == f"1-{name}".encode()


def test_preparation_error_preserves_legacy_results(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_prepare(*args: object) -> None:
        raise ValueError("invalid history")

    monkeypatch.setattr(demo, "prepare", fail_prepare)
    report = tmp_path / "report.json"
    report.write_bytes(b"prior report")
    args = argparse.Namespace(artifacts=tmp_path, data=tmp_path, profile="default", seed=42)
    with pytest.raises(ValueError, match="invalid history"):
        demo.run(args)
    assert report.read_bytes() == b"prior report"
    (attempt,) = (tmp_path / "runs").iterdir()
    assert json.loads((attempt / "error.json").read_text()) == {
        "type": "ValueError",
        "message": "invalid history",
    }
    assert not (tmp_path / "latest-success.txt").exists()


def test_publication_failure_restores_previous_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / "runs" / "candidate"
    output.mkdir(parents=True)
    for name in demo.ARTIFACT_FILES:
        (output / name).write_bytes(b"candidate")
    (tmp_path / "report.json").write_bytes(b"original")
    marker = tmp_path / "latest-success.txt"
    marker.write_text("runs/original\n")
    replace = Path.replace

    def fail_marker(self: Path, target: Path) -> Path:
        if target == marker:
            raise PermissionError("locked marker")
        return replace(self, target)

    monkeypatch.setattr(Path, "replace", fail_marker)
    with pytest.raises(PermissionError, match="locked marker"):
        demo._publish_artifacts(tmp_path, output)
    assert marker.read_text() == "runs/original\n"
    assert (tmp_path / "report.json").read_bytes() == b"original"
    assert all(not (tmp_path / name).exists() for name in demo.ARTIFACT_FILES[1:])
    assert (output / "report.json").read_bytes() == b"candidate"
