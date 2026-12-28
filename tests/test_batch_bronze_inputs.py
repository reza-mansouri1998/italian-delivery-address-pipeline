"""Local tests of the raw ingestion safety checks (PySpark import required)."""

import gzip
import hashlib
import tempfile
import unittest
import zipfile
from datetime import date
from pathlib import Path

from delivery_pipeline.bronze import prepare_archive, validate_file, validate_header
from delivery_pipeline.config import Source


class BronzeInputTests(unittest.TestCase):
    def test_hash_and_size(self):
        data = b"id;address\n1;Via Roma, 13\n"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "input.csv"
            source = Source(
                "pharmacies",
                path.name,
                date(2026, 12, 24),
                len(data),
                hashlib.sha256(data).hexdigest(),
                1,
                1,
                1,
            )
            path.write_bytes(data)
            validate_file(path, source)
            path.write_bytes(b"X" + data[1:])
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                validate_file(path, source)
            path.write_bytes(data[:-1])
            with self.assertRaisesRegex(ValueError, "size mismatch"):
                validate_file(path, source)
            path.unlink()
            with self.assertRaises(FileNotFoundError):
                validate_file(path, source)

    def test_reordered_header_and_schema_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "input.csv"
            path.write_text("address;id\nVia Roma, 13;1\n", encoding="utf-8")
            self.assertEqual(validate_header(path, ["id", "address"]), ["address", "id"])
            for header in ("id\n", "id;id\n", "id;address;unknown\n"):
                path.write_text(header, encoding="utf-8")
                with self.assertRaises(ValueError):
                    validate_header(path, ["id", "address"])

    def test_archive_roundtrip(self):
        data = b"id;address\n1;Via Roma, 13\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive = root / "input.zip"
            with zipfile.ZipFile(archive, "w") as zf:
                zf.writestr("input.csv", data)
            target = root / "input.csv.gz"
            prepare_archive(archive, target, "input.csv", len(data))
            self.assertEqual(gzip.decompress(target.read_bytes()), data)
            with self.assertRaises(ValueError):
                prepare_archive(archive, target, "wrong.csv", len(data))
            with self.assertRaises(ValueError):
                prepare_archive(archive, target, "input.csv", len(data) + 1)


if __name__ == "__main__":
    unittest.main()
