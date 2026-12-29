"""Shared configuration for verified snapshot processing."""

import json
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

CATALOG = "italian_delivery"
DEFAULT_CUTOFF = "2026-12-24"


@dataclass(frozen=True)
class Source:
    """Trusted identity and completeness expectations for a source file."""

    kind: str
    filename: str
    source_date: date
    size_bytes: int
    sha256: str
    expected_rows: int
    expected_prepared_rows: int
    expected_selected_rows: int | None = None
    archive_member: str | None = None
    uncompressed_bytes: int | None = None

    @property
    def batch_id(self) -> str:
        """Identify a logical batch deterministically across retries."""
        return f"{self.kind}:{self.source_date.isoformat()}:{self.sha256}"


@dataclass(frozen=True)
class PipelineConfig:
    """Resolve one independent pharmacy snapshot and its reference."""

    mode: str
    reference: Source
    pharmacies: Source

    def __post_init__(self) -> None:
        if self.mode not in {"full", "sample"}:
            raise ValueError(f"Unsupported execution mode: {self.mode}")

    def schema(self, layer: str) -> str:
        suffix = "" if self.mode == "full" else "_sample"
        return f"{CATALOG}.{layer}{suffix}"

    @property
    def landing_path(self) -> Path:
        return Path(f"/Volumes/{self.schema('bronze').replace('.', '/')}/landing/raw/{self.mode}")

    @property
    def staging_path(self) -> Path:
        return Path(f"/Volumes/{self.schema('bronze').replace('.', '/')}/staging/{self.mode}")

    @property
    def bronze_addresses(self) -> str:
        return f"{self.schema('bronze')}.addresses_raw"

    @property
    def bronze_pharmacies(self) -> str:
        return f"{self.schema('bronze')}.pharmacies_raw"

    @property
    def silver_addresses(self) -> str:
        return f"{self.schema('silver')}.addresses"

    @property
    def silver_pharmacies(self) -> str:
        return f"{self.schema('silver')}.pharmacies"

    @property
    def gold_delivery_sites(self) -> str:
        return f"{self.schema('gold')}.delivery_sites"


def positive_int(value: object, label: str) -> int:
    if type(value) is not int or value <= 0:
        raise ValueError(f"Expected a positive integer for {label}")
    return value


def plain_filename(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", value):
        raise ValueError(f"Invalid source filename: {value!r}")
    if value in {".", ".."}:
        raise ValueError(f"Invalid source filename: {value!r}")
    return value


def read_source(kind: str, source_date: date, item: dict) -> Source:
    sha = item["sha256"]
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha):
        raise ValueError(f"Invalid SHA-256 for {kind}")
    rows = positive_int(item["expected_rows"], "expected_rows")
    prepared = positive_int(item["expected_prepared_rows"], "expected_prepared_rows")
    if prepared > rows:
        raise ValueError(f"Prepared rows exceed raw rows for {kind}")
    filename = plain_filename(item["filename"])
    selected = None
    member = None
    uncompressed = None
    if kind == "pharmacies":
        selected = positive_int(item["expected_selected_rows"], "expected_selected_rows")
        if not prepared <= selected <= rows or not filename.endswith(".csv"):
            raise ValueError("Invalid pharmacy completeness contract")
    elif kind == "addresses":
        member = plain_filename(item["archive_member"])
        uncompressed = positive_int(item["uncompressed_bytes"], "uncompressed_bytes")
        if not filename.endswith(".zip") or not member.endswith(".csv"):
            raise ValueError("Expected a ZIP containing one reference CSV")
    else:
        raise ValueError(f"Unknown source kind: {kind}")
    return Source(
        kind=kind,
        filename=filename,
        source_date=source_date,
        size_bytes=positive_int(item["size_bytes"], "size_bytes"),
        sha256=sha,
        expected_rows=rows,
        expected_prepared_rows=prepared,
        expected_selected_rows=selected,
        archive_member=member,
        uncompressed_bytes=uncompressed,
    )


def load_config(
    project_root: Path, cutoff: str = DEFAULT_CUTOFF, mode: str = "full"
) -> PipelineConfig:
    """Load a trusted manifest; never infer a cutoff from a download filename."""
    if mode not in {"full", "sample"}:
        raise ValueError(f"Unsupported execution mode: {mode}")
    cutoff_date = date.fromisoformat(cutoff)
    if cutoff_date.isoformat() != cutoff:
        raise ValueError("Snapshot cutoff must use YYYY-MM-DD")
    manifest_name = "raw-input-manifest.json" if mode == "full" else "sample-input-manifest.json"
    manifest_path = project_root / "resources" / manifest_name
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest["mode"] != mode:
        raise ValueError("Manifest mode does not match the requested mode")
    if cutoff not in manifest["snapshots"]:
        raise ValueError(f"No trusted input manifest for snapshot {cutoff}")
    ref = manifest["reference"]
    return PipelineConfig(
        mode=mode,
        reference=read_source("addresses", date.fromisoformat(ref["source_date"]), ref),
        pharmacies=read_source("pharmacies", cutoff_date, manifest["snapshots"][cutoff]),
    )
