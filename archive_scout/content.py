from __future__ import annotations

import html
import codecs
import re
import urllib.parse
from html.parser import HTMLParser
from pathlib import Path

try:
    from selectolax.lexbor import LexborHTMLParser
except Exception:  # pragma: no cover - fallback retained for source-only environments
    LexborHTMLParser = None

from .constants import BINARY_EXTENSIONS, TEXT_EXTENSIONS
from .utils import clean_space

URL_PATTERN = re.compile(r'''(?ix)\b(?:https?://|ftp://|www\.)[^\s<>"'()\[\]{}]+''')
TITLE_PATTERN = re.compile(r"(?is)<title[^>]*>(.*?)</title>")
TAG_PATTERN = re.compile(r"(?is)<[^>]+>")
CHARSET_PATTERN = re.compile(r"charset\s*=\s*['\"]?([A-Za-z0-9._-]+)", re.IGNORECASE)
XML_ENCODING_PATTERN = re.compile(r"<\?xml[^>]*\bencoding\s*=\s*['\"]([^'\"]+)['\"]", re.IGNORECASE)
REPLAY_ERROR_MARKERS = (
    ("this url has been excluded from the wayback machine", "wayback_excluded"),
    ("blocked site error", "wayback_excluded"),
    ("page cannot be displayed due to robots.txt", "robots_blocked"),
    ("not saved because of robots.txt", "robots_blocked"),
    ("wayback machine doesn't have that page archived", "missing_capture"),
    ("wayback machine has not archived that url", "missing_capture"),
    ("not in archive", "missing_capture"),
    ("the machine that serves this file is down", "origin_unavailable"),
)


class PageParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.links: list[str] = []
        self.text: list[str] = []
        self.ignore_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lowered = tag.lower()
        if lowered in {"script", "style", "noscript", "svg"}:
            self.ignore_depth += 1
        for key, value in attrs:
            if value and key.lower() in {"href", "src", "data", "poster", "action", "movie"}:
                self.links.append(value.strip())

    def handle_endtag(self, tag: str) -> None:
        lowered = tag.lower()
        if lowered in {"script", "style", "noscript", "svg"} and self.ignore_depth:
            self.ignore_depth -= 1

    def handle_data(self, data: str) -> None:
        if not self.ignore_depth and data:
            self.text.append(data)


def safe_urlsplit(url: str):
    try:
        return urllib.parse.urlsplit(url)
    except (TypeError, ValueError, UnicodeError):
        return None


def normalize_link(raw: str, base: str) -> str:
    raw = html.unescape(raw or "").strip().strip("'\"").rstrip(".,;:!?)]]}")
    if not raw:
        return ""
    if raw.lower().startswith("www."):
        raw = "http://" + raw
    try:
        return urllib.parse.urljoin(base, raw)
    except ValueError:
        return raw


def title_from_html(raw: str) -> str:
    match = TITLE_PATTERN.search(raw)
    if not match:
        return ""
    return clean_space(html.unescape(TAG_PATTERN.sub(" ", match.group(1))))[:500]


class TextDecodingError(UnicodeError):
    """Declared text is too damaged for trustworthy keyword evaluation."""


def _text_codec(value: str) -> str | None:
    try:
        codec = codecs.lookup(value).name
        # Historic GB2312/GBK declarations commonly serve GB18030 supersets.
        return "gb18030" if codec in {"gb2312", "gbk"} else codec
    except LookupError:
        return None


def _recover_text(data: bytes, encoding: str, *, preview: bool = False) -> str:
    text = data.decode(encoding, errors="replace")
    # Preserve isolated corruption as a separator rather than dropping it.
    # A badly damaged declared multibyte body is not a successful scan.
    replacements = text.count("\ufffd")
    if not preview and replacements > 2:
        # ASCII boilerplate must not conceal a badly damaged non-ASCII body.
        high = sum(m.end()-m.start() for m in re.finditer(r"[^\x00-\x7f]+", text))
        if replacements > max(2, len(text)//20) or replacements > max(2, (high-replacements)//4):
            raise TextDecodingError(f"excessive replacement characters decoding {encoding}")
    return text


def decode_bytes(data: bytes, content_type: str = "", *, detect_missing_charset: bool = True, observation: dict | None = None) -> str:
    """Choose one interpretation; preserve valid runs around isolated bad bytes.

    BOMs are authoritative. Strict valid UTF-8 is strong byte evidence; a
    damaged UTF-8 document is retained as UTF-8 when most non-ASCII bytes form
    valid sequences. Explicit legacy encodings precede statistical guesses.
    Never concatenate competing interpretations into searchable text.
    """
    def chosen(value, codec, recovered=False):
        if observation is not None:
            observation.update(encoding=codec, recovered=recovered)
        return value
    for bom, encoding in (
        (b"\xef\xbb\xbf", "utf-8-sig"),
        (b"\xff\xfe\x00\x00", "utf-32"),
        (b"\x00\x00\xfe\xff", "utf-32"),
        (b"\xff\xfe", "utf-16"),
        (b"\xfe\xff", "utf-16"),
    ):
        if data.startswith(bom):
            try:
                return chosen(data.decode(encoding), encoding)
            except UnicodeError:
                return chosen(_recover_text(data, encoding, preview=not detect_missing_charset), encoding, True)

    declarations = []
    head = data[:4096].decode("ascii", "ignore")
    for match in (CHARSET_PATTERN.search(content_type),
                  CHARSET_PATTERN.search(head), XML_ENCODING_PATTERN.search(head)):
        if match:
            codec = _text_codec(match.group(1))
            if codec and codec not in declarations:
                declarations.append(codec)
    html_content = ("html" in content_type.casefold() or b"<html" in data[:1024].lower()
                    or b"<!doctype html" in data[:1024].lower())
    if html_content:
        declarations = ["cp1252" if codec == "iso8859-1" else codec for codec in declarations]

    # Wide encodings can contain ASCII-looking NUL sequences, so honor an
    # explicit wide declaration before checking UTF-8.
    for codec in declarations:
        if codec.startswith(("utf-16", "utf-32")):
            try:
                return chosen(data.decode(codec), codec)
            except UnicodeError:
                return chosen(_recover_text(data, codec, preview=not detect_missing_charset), codec, True)
    for codec in declarations:
        if codec.startswith("iso2022") or codec in {"hz", "utf-7"}:
            try:
                return chosen(data.decode(codec), codec)
            except UnicodeError:
                return chosen(_recover_text(data, codec, preview=not detect_missing_charset), codec, True)
    try:
        utf8 = data.decode("utf-8")
        return chosen(utf8, "utf-8")
    except UnicodeDecodeError as exc:
        # A long ASCII header can precede the first legacy-encoded characters.
        sample_start = max(0, exc.start - 1024)

    # surrogateescape is only a diagnostic intermediate; never pass surrogates
    # to the parser/SQLite. Count valid high-byte characters and invalid bytes.
    probe = data.decode("utf-8", errors="surrogateescape")
    invalid = sum(m.end()-m.start() for m in re.finditer(r"[\udc80-\udcff]+", probe))
    valid_high = sum(m.end()-m.start() for m in re.finditer(r"[^\x00-\x7f]+", probe)) - invalid
    del probe
    utf8_like = valid_high >= max(1, 2 * invalid) or (valid_high >= 1 and invalid == 1)
    legacy = {"gb18030", "big5", "big5hkscs", "shift_jis", "euc_jp", "euc_kr"}
    if "utf-8" not in declarations:
        for codec in declarations:
            if codec in legacy:
                try:
                    return chosen(data.decode(codec), codec)
                except UnicodeError:
                    pass
    if utf8_like:
        return chosen(_recover_text(data, "utf-8", preview=not detect_missing_charset), "utf-8", True)

    # A valid conflicting legacy declaration beats a UTF-8 label that is
    # contradicted by the body. Otherwise preserve the declared UTF-8 runs.
    for codec in declarations:
        if codec == "utf-8":
            continue
        try:
            return chosen(data.decode(codec), codec)
        except (UnicodeError, LookupError):
            pass
    if "utf-8" in declarations:
        # Strong detector evidence can recover a genuinely mislabelled legacy page.
        # With no useful detection, isolated damage is repaired or reported.
        preferred = "utf-8"
    else:
        preferred = next((x for x in declarations if x in {"gb18030", "big5", "big5hkscs", "shift_jis", "euc_jp", "euc_kr"}), None)

    if detect_missing_charset:
        from chardet import detect
        guess = detect(data[sample_start:sample_start + 16384])
        codec = _text_codec(guess.get("encoding") or "")
        if codec and guess.get("confidence", 0) >= 0.85:
            # A single-byte statistical guess is not evidence against an
            # explicit multibyte label, especially on mostly ASCII HTML.
            if not preferred or codec in {"gb18030", "big5", "big5hkscs", "utf-8", "shift_jis", "euc_jp", "euc_kr"}:
                try:
                    return chosen(data.decode(codec), codec)
                except (UnicodeError, LookupError):
                    if codec in legacy and not preferred:
                        return chosen(_recover_text(data, codec), codec, True)
    if preferred:
        return chosen(_recover_text(data, preferred, preview=not detect_missing_charset), preferred, True)
    if detect_missing_charset and not declarations:
        # Short undeclared GB/Big5 pages may be byte-valid in several encodings.
        # With weak detection, silently choosing Latin-1 would create false
        # zero-hit coverage. Check only a bounded sample for ambiguity, never
        # search competing decoded texts or guess from the user's keywords.
        sample = data[sample_start:sample_start + 16384]
        for codec in ("gb18030", "big5"):
            try:
                alternative = codecs.getincrementaldecoder(codec)(errors="strict").decode(sample, final=False)
            except UnicodeError:
                continue
            if sum(m.end()-m.start() for m in re.finditer(r"[\u3400-\u9fff]+", alternative)) >= 2:
                raise TextDecodingError("undeclared ambiguous legacy Chinese encoding; charset evidence required")
    try:
        return chosen(data.decode("windows-1252"), "windows-1252")
    except UnicodeDecodeError:
        return chosen(data.decode("latin-1"), "latin-1")


def _binary_signature(data: bytes) -> bool:
    """Detect unambiguous binary structures; avoid two-byte BM/ID3 false positives."""
    if data.startswith((b"\x89PNG\r\n\x1a\n", b"\xff\xd8\xff", b"GIF87a", b"GIF89a", b"%PDF-", b"PK\x03\x04", b"\x1f\x8b\x08")):
        return True
    if len(data) >= 12 and data.startswith(b"RIFF") and data[8:12] in {b"WEBP", b"WAVE", b"AVI "}:
        return True
    if len(data) >= 26 and data.startswith(b"BM"):
        file_size = int.from_bytes(data[2:6], "little")
        pixel_offset = int.from_bytes(data[10:14], "little")
        dib_header = int.from_bytes(data[14:18], "little")
        if dib_header in {12, 40, 52, 56, 64, 108, 124} and 14 + dib_header <= pixel_offset <= file_size:
            return True
    if len(data) >= 12 and data[4:8] == b"ftyp":
        return True
    if len(data) >= 10 and data.startswith(b"ID3") and data[3] <= 4 and all(b < 128 for b in data[6:10]):
        return True
    if data.startswith((b"OggS\x00", b"fLaC", b"\x1a\x45\xdf\xa3", b"\x7fELF", b"MZ\x90\x00")):
        return True
    return False


def looks_textual_bytes(data: bytes, content_type: str = "") -> bool:
    """Require plausible decoded text even for a misleading text/* declaration."""
    if not data:
        return True
    sample = data[:8192]
    if _binary_signature(sample):
        return False
    mime = (content_type or "").split(";", 1)[0].strip().casefold()
    if mime.startswith(("image/", "audio/", "video/", "font/")):
        return False
    if sample.startswith((b"\xef\xbb\xbf", b"\xff\xfe", b"\xfe\xff", b"\x00\x00\xfe\xff")):
        try:
            # The classification buffer is only a prefix: unfinished codepoints
            # at the boundary must not turn an otherwise valid body into media.
            if sample.startswith((b"\xff\xfe\x00\x00", b"\x00\x00\xfe\xff")):
                codec = "utf-32"
            elif sample.startswith((b"\xff\xfe", b"\xfe\xff")):
                codec = "utf-16"
            else:
                codec = "utf-8-sig"
            decoder = codecs.getincrementaldecoder(codec)(errors="replace")
            decoded = decoder.decode(data[:min(len(data), 16384)], final=False)
            prefix = decoded[:4096]
            return (sum(ord(ch) < 9 or 13 < ord(ch) < 32 for ch in prefix) / max(1, len(prefix)) < 0.04
                    and prefix.count("\ufffd") <= max(2, len(prefix)//25))
        except (LookupError, UnicodeError):
            return False
    # UTF-16/32 without BOM is accepted only with an explicit supported charset.
    declared = CHARSET_PATTERN.search(content_type)
    if declared and declared.group(1).casefold().replace("_", "-").startswith(("utf-16", "utf-32")):
        try:
            decoder = codecs.getincrementaldecoder(declared.group(1))(errors="strict")
            decoded = decoder.decode(sample, final=False)
            return "\ufffd" not in decoded and sum(ord(ch) < 9 or 13 < ord(ch) < 32 for ch in decoded) / max(1, len(decoded)) < .04
        except (LookupError, UnicodeError):
            return False
    if b"\x00" in sample:
        return False
    control = sum(byte < 9 or 13 < byte < 32 for byte in sample)
    return control / len(sample) < 0.04


def is_text_candidate(url: str, mimetype: str = "") -> bool:
    parsed = safe_urlsplit(url)
    filename = parsed.path.rsplit("/", 1)[-1] if parsed else ""
    filename = urllib.parse.unquote(filename)
    extension = filename[filename.rfind("."):].casefold() if "." in filename else ""
    mime = (mimetype or "").split(";", 1)[0].strip().casefold()
    # Strong MIME evidence can override a misleading file extension.
    if mime.startswith("text/") or mime in {"application/json", "application/javascript", "application/xml", "application/xhtml+xml", "application/ld+json", "image/svg+xml"}:
        return True
    if mime.startswith(("image/", "audio/", "video/", "font/")):
        return False
    if extension in TEXT_EXTENSIONS:
        return True
    if extension in BINARY_EXTENSIONS:
        return False
    if mime in {"application/pdf", "application/zip", "application/octet-stream"}:
        return False
    return True

def parse_page(raw: str, original: str) -> tuple[str, str, list[str]]:
    links: set[str] = set()
    title = ""
    visible = ""
    if LexborHTMLParser is not None:
        try:
            tree = LexborHTMLParser(raw)
            title_node = tree.css_first("title")
            if title_node is not None:
                title = clean_space(title_node.text(deep=True, separator=" ", strip=True))[:500]
            root = tree.root
            if root is not None:
                for node in root.traverse():
                    attrs = node.attributes
                    for key in ("href", "src", "data", "poster", "action", "movie"):
                        value = attrs.get(key)
                        if value:
                            normalized = normalize_link(value, original)
                            if normalized:
                                links.add(normalized)
                for tag in ("script", "style", "noscript", "svg"):
                    for node in tree.css(tag):
                        node.decompose()
                text_root = tree.body or tree.root
                if text_root is not None:
                    visible = clean_space(text_root.text(deep=True, separator=" ", strip=True))
        except Exception:
            title = ""
            visible = ""
            links.clear()
    if not visible and not links:
        parser = PageParser()
        try:
            parser.feed(raw)
        except Exception:
            pass
        visible = clean_space(" ".join(parser.text))
        for value in parser.links:
            normalized = normalize_link(value, original)
            if normalized:
                links.add(normalized)
    if not title:
        title = title_from_html(raw)
    for value in URL_PATTERN.findall(raw):
        normalized = normalize_link(value, original)
        if normalized:
            links.add(normalized)
    return title, visible, sorted(links)


# A shared interpretation rule, used by acquisition, rescan, local import,
# Hitlist and derived FTS body. A stray <token> in a .txt file is not HTML.
MARKUP_PATH_SUFFIXES = frozenset({
    ".html", ".htm", ".shtml", ".shtm", ".dhtml", ".dhtm", ".xhtml", ".xhtm",
    ".phtml", ".phtm", ".php", ".php3", ".php4", ".php5", ".cgi",
    ".asp", ".aspx", ".jsp", ".cfm",
})


def is_markup_representation(raw: str, original: str, content_type: str = "") -> bool:
    mime = (content_type or "").split(";", 1)[0].strip().casefold()
    if "html" in mime or mime == "application/xhtml+xml":
        return True
    parsed = safe_urlsplit(original)
    path = urllib.parse.unquote(parsed.path if parsed else original).casefold()
    if path.endswith(tuple(MARKUP_PATH_SUFFIXES)):
        return True
    # Historic captures frequently declare text/plain for HTML. Require
    # unmistakable document structure rather than arbitrary angle brackets.
    prefix = raw[:8192].lstrip().casefold()
    if prefix.startswith(("<!doctype html", "<html", "<head", "<body")):
        return True
    return bool(re.search(r"<(?:(?:html|head|body)\b[^>]*>|title\b[^>]*>).*?</(?:html|head|body|title)\s*>",
                          prefix, flags=re.S))


def parse_text_representation(raw: str, original: str, content_type: str = "") -> tuple[str, str, list[str]]:
    """Preserve actual plain text as FTS body; render only confirmed markup."""
    if is_markup_representation(raw, original, content_type):
        return parse_page(raw, original)
    links = {normalize_link(value, original) for value in URL_PATTERN.findall(raw)}
    return "", raw, sorted(link for link in links if link)

def classify_replay_content(raw: str, final_url: str) -> str | None:
    """Return a specific Wayback replay problem when an error shell was saved as HTTP 200.

    Wayback sometimes serves explanatory HTML instead of the requested capture. Keeping
    these reasons separate makes the UI useful: an exclusion or robots policy should not
    look like a transient network failure, while an unavailable origin can be retried later.
    """
    beginning = raw[:20000]
    # A quoted phrase in an ordinary historical article is not a Wayback
    # error response. Restrict shell detection to a service title/heading or
    # a short plain-text error response whose first line is the marker.
    headings = re.findall(r"(?is)<(?:title|h[1-3])\b[^>]*>(.*?)</(?:title|h[1-3])\s*>", beginning)
    heading_text = [clean_space(html.unescape(TAG_PATTERN.sub(" ", value))).casefold() for value in headings]
    stripped = beginning.lstrip()
    plain_error = not stripped.startswith("<") and len(stripped) < 4096
    first_line = stripped.splitlines()[0].strip().casefold() if plain_error and stripped else ""
    service_title = any(value.strip() in {"wayback machine", "internet archive wayback machine",
                                            "internet archive"} for value in heading_text[:1])
    for marker, category in REPLAY_ERROR_MARKERS:
        if (any(marker in value for value in heading_text)
            or (plain_error and first_line.startswith(marker))
            or (service_title and marker in beginning[:2500].casefold())):
            return category
    if "/web/" not in final_url and "web.archive.org" in final_url:
        return "invalid_wayback_replay"
    return None
