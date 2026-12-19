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
from archive_scout.constants import VERSION
from archive_scout.domains import canonical_host
from archive_scout.downloads.rate_limit import SharedFixedRateLimiter, shared_host_gate
from archive_scout.utils import normalize_cdx_date


def compare(numbered, cursor, left_end, right_end):
    require(left_end == right_end and left_end is not None, "Different coverage boundaries")
    a = Counter(map(tuple, numbered))
    b = Counter(map(tuple, cursor))
    return {"numbered_only": (a-b).total(), "cursor_only": (b-a).total(),
            "equal_nonempty": bool(a) and a == b,
            "cause": "unknown; discrepancies alone cannot establish a recent delta"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("domain")
    parser.add_argument("start")
    parser.add_argument("end")
    parser.add_argument("--width", type=int, choices=(10, 25), default=25)
    args = parser.parse_args()
    domain = canonical_host(args.domain)
    start = normalize_cdx_date(args.start, end=False)
    end = normalize_cdx_date(args.end, end=True)
    require(domain and start <= end, "Invalid scope")
    gate = shared_host_gate()
    client = HttpClient(SharedFixedRateLimiter(1.), 1, 45,
                        f"ArchiveScout/{VERSION} public web archive research client",
                        threading.Event(), host_gate=gate, rate_limit_attempts=1, pool_size=1)
    samples = []
    numbered = []
    budget = 64
    width = args.width

    def fetch(w, page):
        require(len(samples) < budget and gate.remaining() <= 0, "Budget exhausted or host paused")
        before = time.monotonic()
        result = request(client, domain, start, end, width=w, page=page)
        samples.append(dict(width=w, page=page, seconds=round(time.monotonic()-before, 3)))
        if page is None:
            if w == 1:
                require(result <= 48, "Use a smaller scope with at most 48 blocks")
        elif w == width:
            numbered.extend(result[0])
            require(len(numbered) <= 50000, "Probe row budget exhausted")
        return result

    try:
        alignment = check_width(fetch, width)
        cursor = ""
        native = []
        visited = set()
        while True:
            require(len(samples) < budget and gate.remaining() <= 0, "Incomplete cursor comparison")
            before = time.monotonic()
            rows, cursor = request(client, domain, start, end, cursor=cursor)
            samples.append(dict(width=None, seconds=round(time.monotonic()-before, 3)))
            native.extend(rows)
            require(len(native) <= 50000, "Probe row budget exhausted")
            if not cursor:
                break
            require(cursor not in visited, "Cursor cycle")
            visited.add(cursor)
        diff = compare(numbered, native, (domain,start,end), (domain,start,end))
        print(json.dumps({"alignment": alignment, "coverage": diff}))
        return 0 if diff["equal_nonempty"] and alignment["ties"] else 2
    finally:
        client.close()
        print(json.dumps({"logical_request_observations": samples}), file=sys.stderr)


if __name__ == "__main__":
    raise SystemExit(main())
