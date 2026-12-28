"""Bronze ingestion layer."""

import argparse
import hashlib
import json
from pathlib import Path


def validate_file(path: Path, metadata: dict) -> None:
    """Validate the existence, size and integrity of a source file."""

    if not path.is_file():
        raise FileNotFoundError(f"Missing source file: {path}")

    actual_size = path.stat().st_size

    if actual_size != metadata["size_bytes"]:
        raise ValueError(f"File size mismatch: {path.name}")

    with path.open("rb") as file:
        actual_hash = hashlib.file_digest(file, "sha256").hexdigest()

    if actual_hash != metadata["sha256"]:
        raise ValueError(f"SHA-256 mismatch: {path.name}")

    print(f"PASS: {path.name}")
    print(f"Size: {actual_size:,} bytes")
    print(f"SHA-256: {actual_hash}")


def main() -> None:
    parser = argparse.ArgumentParser()

    parser.add_argument("--project-root", required=True)

    args = parser.parse_args()
    project_root = Path(args.project_root)

    manifest_path = (
        project_root / "resources" / "raw-input-manifest.json"
    )

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    landing_path = Path(manifest["landing_path"])

    for filename, metadata in manifest["files"].items():
        validate_file(landing_path / filename, metadata)

    print("All raw source files passed validation.")


if __name__ == "__main__":
    main()