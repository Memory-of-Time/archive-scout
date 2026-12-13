from __future__ import annotations

import unittest
from pathlib import Path

from archive_scout.config import project_config_from_payload


class ProjectTransportCompatibilityTests(unittest.TestCase):
    def test_recent_projects_retain_deliberate_transport_profiles(self):
        for version in ("1.2.6", "1.2.9", "1.3.0", "1.3.1", "1.3.2", "1.3.3", "1.3.4"):
            for page_size, blocks in ((5000, 1), (25000, 6), (50000, 0), (50000, 9), (100000, 0)):
                with self.subTest(version=version, page_size=page_size, blocks=blocks):
                    payload = {
                        "version": version, "page_size": page_size,
                        "cdx_delay": .75, "download_delay": .5, "workers": 4,
                        "network": {"page_blocks": blocks, "cdx_workers": 10,
                                    "index_strategy": "auto"},
                    }
                    config = project_config_from_payload(payload, Path("project.json"))
                    expected = (page_size, blocks, 10, .75, 4, .5)
                    self.assertEqual((config.page_size, config.network.page_blocks,
                                      config.network.cdx_workers, config.cdx_delay,
                                      config.workers, config.download_delay), expected)
                    reopened = project_config_from_payload(config.to_payload(), Path("project.json"))
                    self.assertEqual((reopened.page_size, reopened.network.page_blocks,
                                      reopened.network.cdx_workers, reopened.cdx_delay,
                                      reopened.workers, reopened.download_delay), expected)

    def test_old_untouched_profiles_still_receive_the_existing_migration(self):
        for version in (None, "prerelease", "1.0.2"):
            payload = {"page_size": 5000, "cdx_delay": 1.0,
                       "workers": 4, "download_delay": .5,
                       "network": {"page_blocks": 1}}
            if version is not None:
                payload["version"] = version
            config = project_config_from_payload(payload, Path("project.json"))
            self.assertEqual((config.page_size, config.network.page_blocks,
                              config.network.cdx_workers, config.cdx_delay,
                              config.workers, config.download_delay),
                             (100000, 9, 10, 1.5, 10, .125))


if __name__ == "__main__":
    unittest.main()
