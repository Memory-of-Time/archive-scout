"""Media candidate types for the metadata-only domain-list operation."""

from urllib.parse import unquote, urlsplit

from ..classification import MEDIA_DESCRIPTOR_EXTENSIONS, MEDIA_DESCRIPTOR_MIMES, normalized_mime
from ..constants import IMAGE_EXTENSIONS, VIDEO_EXTENSIONS
from ..media.extensions import MEDIA_SUFFIX_PATTERN

# Web, legacy, raster/vector exchange, and camera formats. These are filename
# hints, not codec or replay validation. References are listed in the README.
IMAGE_SUFFIXES = IMAGE_EXTENSIONS | frozenset("""
    .ai .apng .arw .avci .avcs .avif .bay .bpg .cap .cin .cpt .cr2 .cr3 .crw .cur .dcr
    .dds .dib .djv .djvu .dng .dpx .emf .emz .eps .epsf .erf .exr .fff .fits
    .flif .fpx .g3 .g4 .hdr .heic .heics .heif .heifs .hif .ico .iiq .j2c
    .j2k .jif .jfi .jng .jls .jp2 .jpc .jpf .jph .jpm .jpx .jxl .jxr .k25 .kdc
    .kra .mac .mef .miff .mng .mos .mpo .mrw .nef .nrw .ora .orf .pam .pbm
    .pcd .pct .pcx .pef .pfm .pgm .pic .pict .pnm .ppm .psb .psd .ptx .pxn
    .qoi .raf .ras .rgb .rgba .rle .rw2 .rwl .sgi .sid .sr2 .srf .srw .svgz .targa
    .tga .thm .vda .vst .wbmp .wdp .wmf .wmz .xbm .xcf .xpm .x3f
""".split())
VIDEO_SUFFIXES = (VIDEO_EXTENSIONS - {".swf"}) | frozenset("""
    .264 .265 .3g2 .3gp2 .3gpp .3gpp2 .4xm .amv .avchd .avs2 .avs3 .bik
    .bik2 .bk2 .braw .cine .dav .divx .drc .dv .dvr-ms .gxf .h261 .h263 .h264
    .h265 .h266 .hevc .ivf .k3g .m1v .m2p .m2t .m2v .m4p .mjpg .mjpeg .mk3d
    .mod .mp2v .mp4v .mpg2 .mpv .mxf .nsv .nuv .ogx .pva .r3d .rec .rmhd
    .roq .rv .sfd .smk .str .svi .thp .tod .trp .vc1 .vdr .viv .vivo .wm .xvid
    .y4m .yuv
""".split())
DESCRIPTOR_MIMES = MEDIA_DESCRIPTOR_MIMES | {
    "video/vnd.mpegurl", "video/x-ms-asx", "video/x-ms-wvx", "video/x-ms-wmx",
}
LEGACY_IMAGE_MIMES = {
    "application/x-photoshop", "application/vnd.adobe.photoshop", "application/x-xcf",
}
LEGACY_VIDEO_MIMES = {
    "application/vnd.rn-realmedia", "application/vnd.rn-realmedia-vbr",
    "application/x-mplayer2", "application/mxf", "application/x-matroska",
}
MEDIA_KINDS = ("images", "videos")


# Decode for inspection only. Split query pairs before decoding so an
# escaped '&' inside a search term cannot introduce a fake file parameter.
FILE_KEYS = frozenset("file filename name path url src source video image img media download movie clip stream".split())
SUFFIXES = IMAGE_SUFFIXES | VIDEO_SUFFIXES | MEDIA_DESCRIPTOR_EXTENSIONS
BINARY = {"", "-", "application/octet-stream", "binary/octet-stream", "warc/revisit"}


def _suffix(path):
    match = MEDIA_SUFFIX_PATTERN.search(path.rsplit("/", 1)[-1])
    return match[1].casefold() if match else ""


def matches_media(url: str, mimetype: str, kind: str) -> bool:
    mime = normalized_mime(mimetype)
    try:
        parts = urlsplit(url)
        if parts.scheme.casefold() not in {"http", "https", "ftp"} or not parts.hostname:
            return False
        suffix = _suffix(unquote(parts.path))
        if suffix not in SUFFIXES:
            for pair in parts.query.split("&"):
                key, eq, value = pair.partition("=")
                if eq and unquote(key).casefold() in FILE_KEYS:
                    candidate = _suffix(urlsplit(unquote(value)).path)
                    if candidate in SUFFIXES:
                        suffix = candidate
                        break
    except ValueError:
        return False
    if suffix in MEDIA_DESCRIPTOR_EXTENSIONS or mime in DESCRIPTOR_MIMES:
        return False
    image = mime.startswith("image/") or mime in LEGACY_IMAGE_MIMES
    video = mime.startswith("video/") or mime in LEGACY_VIDEO_MIMES
    if kind == "images":
        return image or suffix in IMAGE_SUFFIXES
    if kind != "videos":
        return False
    # ASF is a container. Explicit audio is negative evidence for ambiguous
    # ASF, not for unambiguous filenames such as WMV mislabeled as audio.
    if suffix in {".asf", ".rm", ".wm", ".ogx"} and mime.startswith("audio/"):
        return False
    if suffix == ".ts" and not video:
        return mime in BINARY or mime in {"application/mp2t", "application/mpeg"}
    return video or suffix in VIDEO_SUFFIXES
