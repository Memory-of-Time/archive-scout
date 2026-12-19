"""Strict full-range CDX framing. Width certification is an offline release gate."""
from __future__ import annotations

from datetime import datetime
from functools import lru_cache
import hashlib
import json
import re
from urllib.parse import urlencode, urlsplit

from ..constants import CDX_URL
from ..domains import canonical_host
from .client import MalformedCDXResponse, decode_cdx_encoded_body
from .media_formats import matches_media

FIELDS = ["urlkey", "timestamp", "original", "mimetype", "statuscode"]
PAGE_BYTES = 8 * 1024 * 1024
LIMIT = 5000
CARRY_BYTES = 32768
# No width has been validated against the live provider. Production uses
# the established continuation contract, never a guessed numbered width.
VERIFIED_WIDTH = None
CONTROL = re.compile(r"[\x00-\x1f\x7f]")


def require(ok, message):
    if not ok:
        raise MalformedCDXResponse(message)


@lru_cache(maxsize=512)
def _host(name):
    return canonical_host(name) if len(name) <= 253 else ""


def request(client, domain, start, end, *, width=None, page=None, cursor="", limit=LIMIT):
    params = dict(url=domain, matchType="domain", output="json", fl=",".join(FIELDS),
                  to=end, **{"from": start})
    if width is None:
        params.update(limit=limit, showResumeKey="true")
        if cursor:
            params["resumeKey"] = cursor
    else:
        require(width > 0 and not cursor, "Invalid numbered request")
        params["pageSize"] = width
        if page is None:
            params["showNumPages"] = "true"
        else:
            params["page"] = page
    reply = client.get(CDX_URL + "?" + urlencode(params), PAGE_BYTES, "application/json")
    require(reply["status"] == 200, "CDX did not return HTTP 200")
    body = decode_cdx_encoded_body(reply["data"], PAGE_BYTES)
    require(0 < len(body) <= PAGE_BYTES, "CDX response empty or over budget")
    if width and page is None:
        raw = bytes(body).strip()
        require(re.fullmatch(rb"(?:0|[1-9][0-9]{0,11})", raw), "Invalid page count")
        return int(raw)
    try:
        rows = json.loads(body.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        raise MalformedCDXResponse("Invalid CDX JSON") from exc
    require(isinstance(rows, list), "Expected native CDX row array")
    if rows:
        require(rows[0] == FIELDS, "Unexpected CDX header")
        del rows[0]
    token = ""
    if len(rows) >= 2 and rows[-2] == []:
        require(not width and isinstance(rows[-1], list) and len(rows[-1]) == 1,
                "Unexpected continuation")
        token = rows[-1][0]
        require(isinstance(token, str) and token.strip() and len(token) <= 8192
                and not CONTROL.search(token) and token != cursor, "Invalid or repeated cursor")
        try:
            token.encode("utf-8")
        except UnicodeError as exc:
            raise MalformedCDXResponse("Invalid cursor text") from exc
        del rows[-2:]
        require(rows, "Empty page with continuation")
    if not width:
        require(len(rows) <= limit and (token or len(rows) < limit), "Unproven terminal page")
    previous = None
    for row in rows:
        require(isinstance(row, list) and len(row) == 5 and all(isinstance(x, str) for x in row),
                "Malformed CDX row or continuation")
        key, ts, url, mime, status = row
        require(key and len(key) <= 16384 and not CONTROL.search(key)
                and re.fullmatch(r"[0-9]{14}", ts) and start <= ts <= end, "Invalid key or timestamp")
        try:
            datetime(int(ts[:4]), int(ts[4:6]), int(ts[6:8]), int(ts[8:10]), int(ts[10:12]), int(ts[12:]))
            require(url and not CONTROL.search(url) and url.strip() == url, "Unwritable URL")
            url.encode("utf-8")
            key.encode("utf-8")
            mime.encode("utf-8")
            host = _host(urlsplit(url).hostname or "")
        except (ValueError, UnicodeError) as exc:
            raise MalformedCDXResponse("Invalid original or timestamp") from exc
        require(host == domain or host.endswith("." + domain), "Out-of-scope original")
        require(previous is None or (key, ts) >= previous, "Unordered CDX rows")
        require(status in ("", "-") or re.fullmatch(r"[0-9]{3}", status), "Invalid status")
        previous = key, ts
    return rows, token


def check_width(fetch, width):
    """Compare a dense, stable, bounded scope at actual P and at P=1."""
    blocks = fetch(1, None)
    require(1 < width < blocks and blocks % width, "Need nonzero page and remainder")
    pages = (blocks + width - 1) // width
    require(fetch(width, None) == pages, "Server did not honor requested page size")
    previous = None
    ties = 0
    for index in range(pages):
        wide, token = fetch(width, index)
        require(wide and not token, "Empty or incomplete comparison is inconclusive")
        offset = 0
        for block in range(index * width, min(blocks, (index + 1) * width)):
            narrow, token = fetch(1, block)
            require(not token and wide[offset:offset + len(narrow)] == narrow,
                    "Numbered page boundary mismatch")
            offset += len(narrow)
        require(offset == len(wide), "Numbered page length mismatch")
        for row in wide:
            pair = row[:2]
            require(previous is None or pair >= previous, "Order changed across pages")
            ties += pair == previous
            previous = pair
    return {"width": width, "blocks": blocks, "pages": pages, "ties": ties}


def collect(client, job, start, end, kind, width):
    domain = job["domain"]
    if width and job["blocks"] is None:
        blocks = request(client, domain, start, end, width=1)
        if not blocks:
            check, token = request(client, domain, start, end)
            require(not check and not token, "Zero blocks disagree with cursor query")
        if blocks > 1 and width > 1:
            # Isolated experimental path. Without a deployment-level proof,
            # mismatched counts must fail even if all returned pages look valid.
            count = request(client, domain, start, end, width=width)
            require(count == (blocks + width - 1) // width, "Numbered width/count mismatch")
        return {"blocks": blocks, "state": "pending" if blocks else "done"}, b""
    if width:
        require(job["pos"] % width == 0 and job["pos"] < job["blocks"], "Obsolete page width")
    rows, token = request(client, domain, start, end, width=width,
                          page=job["pos"] // width if width else None, cursor=job["cursor"], limit=job["page_limit"])
    if width and not rows:
        require(job["blocks"] <= width and not job["pos"], "Unconfirmed empty numbered span")
        # Nonzero shard counts can include records outside the date interval.
        check, continuation = request(client, domain, start, end)
        require(not check and not continuation, "Empty numbered page disagrees with native query")
    fingerprint = hashlib.sha256()
    previous = (job["last_key"], job["last_ts"])
    seen = set(json.loads(job["carry"]))
    size = sum(len(x.encode()) for x in seen)
    data = bytearray()
    lines = overflow = 0
    for key, ts, url, mime, status in rows:
        require((key, ts) >= previous, "Backwards page boundary")
        if key != previous[0]:
            seen.clear()
            size = 0
        previous = key, ts
        fingerprint.update((key + "\0" + ts + "\0" + url + "\0" + mime + "\0" + status + "\n").encode())
        if status not in ("", "-") and not status.startswith("2"):
            continue
        if url in seen or not matches_media(url, mime, kind):
            continue
        raw = url.encode()
        require(len(data) + len(raw) + 1 <= PAGE_BYTES, "Candidate buffer exceeded budget")
        data.extend(raw)
        data.append(10)
        lines += 1
        if size + len(raw) <= CARRY_BYTES and len(seen) < 256:
            seen.add(url)
            size += len(raw)
        else:
            overflow += 1
    digest = fingerprint.hexdigest() if rows else job["digest"]
    require(not rows or digest != job["digest"], "Repeated CDX page")
    pos = min(job["blocks"], job["pos"] + width) if width else job["pos"] + 1
    done = pos == job["blocks"] if width else not token
    # Brent's constant-space cycle check also catches multi-token loops
    # inside a tied (urlkey, timestamp) run. No history table is needed.
    anchor, stride, travelled = job["anchor"], job["stride"], job["travelled"]
    if token:
        require(token != anchor, "Repeated CDX cursor cycle")
        travelled += 1
        if travelled == stride:
            anchor, stride, travelled = token, 2 * stride, 0
    if done:
        anchor = ""
        seen.clear()
        previous = ("", "")
    return dict(pos=pos, cursor=token, last_key=previous[0], last_ts=previous[1],
                anchor=anchor, stride=stride, travelled=travelled,
                carry=json.dumps(sorted(seen)), digest=digest, lines=job["lines"] + lines,
                records=job["records"] + len(rows), overflow=job["overflow"] + overflow,
                state="done" if done else "pending"), bytes(data)
