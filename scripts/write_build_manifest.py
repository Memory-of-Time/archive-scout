"""Record the exact source tree before freezing Archive Scout (no network)."""
from __future__ import annotations

import datetime
import json
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from archive_scout.build_info import source_provenance


def main() -> int:
    manifest = source_provenance(ROOT)
    manifest["built_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    destination = ROOT / "archive_scout" / "build_manifest.json"
    handle, name = tempfile.mkstemp(prefix=".build-manifest-", dir=destination.parent)
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(manifest, stream, indent=2, sort_keys=True)
            stream.write("\n")
        os.replace(name, destination)
    finally:
        if os.path.exists(name):
            os.unlink(name)
    print(f"Build provenance: {manifest['source_commit'] or 'no Git commit'}, "
          f"dirty={manifest['source_dirty']}, source SHA-256={manifest['source_tree_sha256']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
