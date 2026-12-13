from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from archive_scout import build_info
from archive_scout.constants import VERSION


class BuildProvenanceTests(unittest.TestCase):
    def setUp(self):
        # Earlier diagnostic tests legitimately populate the process cache.
        # Each simulated source/frozen environment needs its own first read.
        build_info.build_provenance.cache_clear()

    def tearDown(self):
        build_info.build_provenance.cache_clear()

    def test_source_changes_have_different_content_identity_without_a_commit(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            module = root / "archive_scout" / "example.py"
            module.parent.mkdir()
            module.write_text("answer = 1\n", encoding="utf-8")
            with patch.object(build_info, "_git", return_value=None):
                before = build_info.source_provenance(root)
                module.write_text("answer = 2\n", encoding="utf-8")
                after = build_info.source_provenance(root)
            self.assertIsNone(after["source_commit"])
            self.assertIsNone(after["source_dirty"])
            self.assertNotEqual(before["source_tree_sha256"], after["source_tree_sha256"])
            self.assertEqual(after["source_file_count"], 1)

    def test_frozen_build_uses_embedded_provenance_not_runtime_code_object_hashes(self):
        with tempfile.TemporaryDirectory() as folder:
            module = Path(folder) / "build_info.py"
            manifest = {
                "format": 1, "version": VERSION, "source_commit": "a" * 40,
                "source_tree_sha256": "b" * 64, "source_dirty": True,
                "source_files_sha256": {"archive_scout/example.py": "c" * 64},
            }
            module.with_name("build_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            with patch.object(build_info, "__file__", str(module)), patch.object(build_info.sys, "frozen", True, create=True):
                result = build_info.build_provenance()
            self.assertEqual(result["source_commit"], "a" * 40)
            self.assertTrue(result["source_dirty"])
            self.assertEqual(result["provenance_source"], "embedded_build_manifest")
            self.assertNotIn("source_files_sha256", result)

    def test_missing_or_wrong_version_manifest_cannot_claim_a_frozen_commit(self):
        with tempfile.TemporaryDirectory() as folder:
            module = Path(folder) / "build_info.py"
            with patch.object(build_info, "__file__", str(module)), patch.object(build_info.sys, "frozen", True, create=True):
                self.assertIsNone(build_info.build_provenance()["source_commit"])
                module.with_name("build_manifest.json").write_text(json.dumps({
                    "format": 1, "version": "old", "source_tree_sha256": "b" * 64,
                    "source_commit": "a" * 40,
                }), encoding="utf-8")
                build_info.build_provenance.cache_clear()
                self.assertEqual(build_info.build_provenance()["provenance_source"], "unavailable")

    def test_source_run_ignores_an_old_embedded_manifest(self):
        with patch.object(build_info.sys, "frozen", False, create=True), patch.object(
            build_info, "source_provenance", return_value={"source_commit": "live", "source_files_sha256": {}}
        ):
            result = build_info.build_provenance()
        self.assertEqual(result["source_commit"], "live")
        self.assertEqual(result["provenance_source"], "runtime_source_tree")


if __name__ == "__main__":
    unittest.main()
