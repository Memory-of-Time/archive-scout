"""Bounded opt-in CDX alignment probe. No replays or project writes."""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from archive_scout.cdx.client import HttpClient
from archive_scout.cdx.media_pages import request, check_width, require
from archive_scout.cdx.media_formats import matches_media
from archive_scout.events import Stopped
from archive_scout.constants import VERSION
from archive_scout.domains import canonical_host
from archive_scout.downloads.rate_limit import SharedFixedRateLimiter, shared_host_gate
from archive_scout.utils import normalize_cdx_date


def compare(numbered, cursor, left_end, right_end):
    require(left_end == right_end and left_end is not None, "Different coverage boundaries")
    a = Counter(map(tuple, numbered))
    b = Counter(map(tuple, cursor))
    def candidates(rows, kind):
        return {url for _, _, url, mime, status in rows
                if (status in ("", "-") or status.startswith("2")) and matches_media(url, mime, kind)}
    differences = {}
    for kind in ("images", "videos"):
        left, right = candidates(numbered, kind), candidates(cursor, kind)
        differences[kind] = {"numbered_only": len(left-right), "cursor_only": len(right-left)}
    return {"candidate_differences": differences,
            "ordered_equal": numbered == cursor,
            "numbered_only": (a-b).total(), "cursor_only": (b-a).total(),
            "equal_nonempty": bool(a) and a == b,
            "cause": "unknown; discrepancies alone cannot establish a recent delta"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("domain")
    parser.add_argument("start")
    parser.add_argument("end")
    parser.add_argument("--width", type=int, choices=(1, 2, 4, 9), default=2)
    args = parser.parse_args()
    domain = canonical_host(args.domain)
    start = normalize_cdx_date(args.start, end=False)
    end = normalize_cdx_date(args.end, end=True)
    require(domain and start <= end, "Invalid scope")
    gate = shared_host_gate()
    stop = threading.Event()
    timer = threading.Timer(300, stop.set)
    timer.daemon = True
    client = HttpClient(SharedFixedRateLimiter(2.5), 1, 30,
                        f"ArchiveScout/{VERSION} public web archive research client",
                        stop, host_gate=gate, rate_limit_attempts=1, pool_size=1,
                        rate_limit_max_wait=1, network_backend="httpx")
    samples = []
    numbered = []
    boundaries = {}
    budget = 64
    width = args.width
    decoded_total = 0

    def bounded(**params):
        nonlocal decoded_total
        require(not stop.is_set() and len(samples) < budget
                and client.transport.snapshot()["physical_request_calls"] < budget
                and gate.remaining() <= 0 and gate.dispatch_slots(1) == 1,
                "Budget exhausted or host paused")
        before = time.monotonic()
        sample = dict(width=params.get("width"), page=params.get("page"))
        samples.append(sample)  # Count unsuccessful attempts too.
        stats = {}
        try:
            result = request(client, domain, start, end, stats=stats, allow_redirects=False, **params)
            decoded_total += stats["decoded_bytes"]
            require(decoded_total <= 64 * 1024 * 1024, "Aggregate decoded bytes exhausted")
            return result
        finally:
            sample["seconds"] = round(time.monotonic()-before, 3)
            sample["physical_calls_total"] = client.transport.snapshot()["physical_request_calls"]

    def fetch(w, page):
        result = bounded(width=w, page=page)
        if page is None:
            if w == 1:
                require(result <= 48, "Use a smaller scope with at most 48 blocks")
                boundaries["blocks"] = result
        else:
            if w == width:
                numbered.extend(result[0])
                require(len(numbered) <= 50000, "Probe row budget exhausted")
            if w == 1 and page in (0, boundaries["blocks"] - 1):
                boundaries[page] = result
        return result

    timer.start()
    try:
        if width == 1:
            blocks = fetch(1, None)
            require(blocks > 1, "Need a stable multi-block scope")
            for page in range(blocks):
                fetch(1, page)
            alignment = {"width": 1, "blocks": blocks, "pages": blocks}
        else:
            alignment = check_width(fetch, width)
        cursor = ""
        native = []
        visited = set()
        while True:
            rows, cursor = bounded(cursor=cursor)
            if native and rows:
                require(native[-1][:2] <= rows[0][:2], "Native cursor order changed")
            native.extend(rows)
            require(len(native) <= 50000, "Probe row budget exhausted")
            if not cursor:
                break
            require(cursor not in visited, "Cursor cycle")
            visited.add(cursor)
        # Re-sample narrow boundaries and count after both traversals.
        require(bounded(width=1) == boundaries["blocks"], "Block count drift")
        for page in (0, boundaries["blocks"] - 1):
            require(bounded(width=1, page=page) == boundaries[page], "Boundary drift")
        diff = compare(numbered, native, (domain,start,end), (domain,start,end))
        print(json.dumps({"alignment": alignment, "coverage": diff,
                          "boundary_recheck": "equal", "production_certified": False}))
        return 0 if diff["equal_nonempty"] and diff["ordered_equal"] else 2
    except (RuntimeError, Stopped) as exc:
        # Never emit a partial comparison as a successful negative result.
        print(json.dumps({"status": "inconclusive", "reason_type": type(exc).__name__}))
        return 2
    finally:
        timer.cancel()
        client.close()
        print(json.dumps({"logical_request_observations": samples,
                          "decoded_bytes": decoded_total}), file=sys.stderr)


if __name__ == "__main__":
    raise SystemExit(main())
