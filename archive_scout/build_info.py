"""Source provenance that survives freezing without relying on marshal hashes.

The legacy build fingerprint remains a useful diagnostic label. This separate
manifest identifies the source tree actually packaged, including dirty builds.
It is provenance, not a signature or a claim that an executable is trusted.
"""
from __future__ import annotations

import hashlib
import importlib.metadata
import json
import platform
import re
import subprocess
import sys
from functools import lru_cache
from pathlib import Path

from .constants import VERSION


_RUNTIME_DISTRIBUTIONS = (
    "httpx", "httpcore", "urllib3", "truststore", "python-dotenv",
    "ahocorasick-rs", "selectolax", "idna", "Brotli", "chardet",
    "anyio", "h11", "certifi", "typing_extensions", "socksio", "PyInstaller",
)


def dependency_versions() -> dict[str, str | None]:
    result = {}
    for name in _RUNTIME_DISTRIBUTIONS:
        try:
            result[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            result[name] = None
    return result


def _git(root: Path, *arguments: str) -> str | None:
    try:
        result = subprocess.run(
            ["git", "-C", str(root), *arguments], capture_output=True,
            text=True, timeout=3, check=False,
        )
        return result.stdout.strip() if result.returncode == 0 else None
    except (OSError, subprocess.SubprocessError):
        return None


def source_provenance(root: Path) -> dict:
    """Hash runtime Python source plus distribution metadata, never project data."""
    root = root.resolve()
    paths = sorted((root / "archive_scout").rglob("*.py"))
    if (root / "pyproject.toml").is_file():
        paths.append(root / "pyproject.toml")
    entries: dict[str, str] = {}
    digest = hashlib.sha256()
    for path in sorted(paths):
        name = path.relative_to(root).as_posix()
        value = hashlib.sha256(path.read_bytes()).hexdigest()
        entries[name] = value
        digest.update(name.encode("utf-8") + b"\0" + value.encode("ascii") + b"\n")
    top = _git(root, "rev-parse", "--show-toplevel")
    is_checkout = top is not None and Path(top).resolve() == root
    commit = _git(root, "rev-parse", "HEAD") if is_checkout else None
    status = _git(root, "status", "--porcelain", "--untracked-files=all", "--",
                  "archive_scout", "pyproject.toml") if is_checkout else None
    return {
        "format": 1,
        "version": VERSION,
        "source_commit": commit if commit and re.fullmatch(r"[0-9a-f]{40,64}", commit) else None,
        "source_dirty": bool(status) if status is not None else None,
        "source_tree_sha256": digest.hexdigest(),
        "source_file_count": len(entries),
        "source_files_sha256": entries,
        "build_python": platform.python_version(),
        "build_platform": platform.platform(),
        "dependency_versions": dependency_versions(),
    }


@lru_cache(maxsize=1)
def build_provenance() -> dict:
    """Return compact run metadata; never silently use a stale source manifest."""
    if getattr(sys, "frozen", False):
        path = Path(__file__).resolve().with_name("build_manifest.json")
        try:
            result = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(result, dict) or result.get("format") != 1:
                raise ValueError("unsupported manifest")
            if result.get("version") != VERSION or not re.fullmatch(
                r"[0-9a-f]{64}", str(result.get("source_tree_sha256", ""))
            ):
                raise ValueError("manifest version or digest mismatch")
            result = {key: value for key, value in result.items() if key != "source_files_sha256"}
            result["provenance_source"] = "embedded_build_manifest"
            return result
        except (OSError, ValueError, TypeError):
            return {"version": VERSION, "provenance_source": "unavailable",
                    "source_commit": None, "source_tree_sha256": None}
    try:
        result = source_provenance(Path(__file__).resolve().parents[1])
        result.pop("source_files_sha256", None)
        result["provenance_source"] = "runtime_source_tree"
        return result
    except OSError:
        return {"version": VERSION, "provenance_source": "unavailable",
                "source_commit": None, "source_tree_sha256": None}
