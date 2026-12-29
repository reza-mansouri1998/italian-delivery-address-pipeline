"""Verify logging and task failure reporting without starting Spark."""

import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"


def test_logging_configuration_is_idempotent():
    code = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "from delivery_pipeline.utils.logger import configure_logging; "
        "logger = configure_logging(); configure_logging(); "
        "assert len(logger.handlers) == 1; "
        "logger.info('logging smoke test')"
    )
    result = subprocess.run(
        [sys.executable, "-X", "utf8", "-c", code, str(SRC)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=60,
        check=True,
    )

    assert result.stdout.count("logging smoke test") == 1
    assert "| INFO | delivery_pipeline |" in result.stdout


@pytest.mark.parametrize(
    ("stage", "error_type"),
    [
        ("bronze", "DataIngestionError"),
        ("silver", "DataQualityError"),
        ("gold", "DataQualityError"),
    ],
)
def test_unknown_snapshot_logged_and_refused(tmp_path, stage, error_type):
    # Invalid configuration fails before SparkSession creation or table writes.
    result = subprocess.run(
        [
            sys.executable,
            "-X",
            "utf8",
            str(SRC / "delivery_pipeline" / f"{stage}.py"),
            "--project-root",
            str(ROOT),
            "--mode",
            "sample",
            "--snapshot-cutoff",
            "1900-01-01",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=60,
        check=False,
    )

    message = "No trusted input manifest for snapshot 1900-01-01"
    assert result.returncode == 1
    assert f"| ERROR | delivery_pipeline.{stage} |" in result.stdout
    assert message in result.stdout
    assert f"ValueError: {message}" in result.stderr
    assert f"{error_type}: {message}" in result.stderr
