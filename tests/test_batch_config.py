"""Local tests of the trusted manifest and snapshot identities."""

import json
import tempfile
import unittest
from pathlib import Path

from delivery_pipeline.config import load_config

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class ConfigTests(unittest.TestCase):
    def test_current_snapshot(self):
        config = load_config(PROJECT_ROOT, "2026-12-24")
        self.assertEqual(config.pharmacies.source_date.isoformat(), "2026-12-24")
        self.assertEqual(config.pharmacies.expected_rows, 59_472)
        self.assertEqual(config.pharmacies.expected_prepared_rows, 20_783)
        self.assertEqual(config.reference.expected_rows, 27_427_853)
        self.assertEqual(config.reference.expected_prepared_rows, 26_449_399)
        self.assertEqual(config.gold_delivery_sites, "italian_delivery.gold.delivery_sites")
        self.assertEqual(
            config.landing_path.as_posix(), "/Volumes/italian_delivery/bronze/landing/raw/full"
        )

    def test_historical_snapshot(self):
        config = load_config(PROJECT_ROOT, "2026-12-01")
        self.assertEqual(config.pharmacies.source_date.isoformat(), "2026-12-01")
        self.assertEqual(config.pharmacies.filename, "FRM_FARMA_5_20261202.csv")
        self.assertEqual(config.pharmacies.size_bytes, 11_093_304)
        self.assertEqual(
            config.pharmacies.sha256,
            "97408983598d1b9a3a538ac6caa982b49d52241aa4ee9be278a1390f7ac02951",
        )
        self.assertEqual(config.pharmacies.expected_rows, 59_330)
        self.assertEqual(config.pharmacies.expected_selected_rows, 20_781)
        self.assertEqual(config.pharmacies.expected_prepared_rows, 20_781)

    def test_independent_snapshots_share_reference(self):
        first = load_config(PROJECT_ROOT, "2026-12-01")
        second = load_config(PROJECT_ROOT, "2026-12-24")
        self.assertEqual(first.reference, second.reference)
        self.assertNotEqual(first.pharmacies.sha256, second.pharmacies.sha256)
        self.assertNotEqual(first.pharmacies.batch_id, second.pharmacies.batch_id)
        self.assertLess(first.pharmacies.source_date, second.pharmacies.source_date)
        self.assertEqual(first.gold_delivery_sites, second.gold_delivery_sites)

    def test_repeat_identity(self):
        first = load_config(PROJECT_ROOT, "2026-12-24")
        second = load_config(PROJECT_ROOT, "2026-12-24")
        self.assertEqual(first.reference.batch_id, second.reference.batch_id)
        self.assertEqual(first.pharmacies.batch_id, second.pharmacies.batch_id)
        self.assertNotEqual(first.reference.batch_id, first.pharmacies.batch_id)

    def test_unknown_snapshot_rejected(self):
        with self.assertRaises(ValueError):
            load_config(PROJECT_ROOT, "1900-01-01")

    def test_sample_cannot_write_full(self):
        root = Path(__file__).resolve().parents[1]

        full = load_config(root, "2026-12-24", "full")
        sample = load_config(root, "2026-12-24", "sample")

        self.assertNotEqual(
            full.bronze_addresses,
            sample.bronze_addresses,
        )
        self.assertNotEqual(
            full.bronze_pharmacies,
            sample.bronze_pharmacies,
        )
        self.assertNotEqual(
            full.silver_addresses,
            sample.silver_addresses,
        )
        self.assertNotEqual(
            full.silver_pharmacies,
            sample.silver_pharmacies,
        )
        self.assertEqual(
            sample.gold_delivery_sites,
            "italian_delivery.gold_sample.delivery_sites",
        )

    def test_invalid_manifest_rejected(self):
        manifest = json.loads((PROJECT_ROOT / "resources/raw-input-manifest.json").read_text())
        manifest["snapshots"]["2026-12-24"]["expected_rows"] = 1
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "resources").mkdir()
            (root / "resources/raw-input-manifest.json").write_text(json.dumps(manifest))
            with self.assertRaises(ValueError):
                load_config(root)


if __name__ == "__main__":
    unittest.main()
