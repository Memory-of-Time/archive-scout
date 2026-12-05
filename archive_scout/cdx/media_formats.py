"""Media candidate types for the metadata-only domain-list operation."""

from urllib.parse import unquote

from ..classification import MEDIA_DESCRIPTOR_EXTENSIONS, MEDIA_DESCRIPTOR_MIMES, normalized_mime
from ..constants import IMAGE_EXTENSIONS, VIDEO_EXTENSIONS
from ..media.extensions import MEDIA_SUFFIX_PATTERN, extension_from_url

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


def matches_media(url: str, mimetype: str, kind: str) -> bool:
    mime = normalized_mime(mimetype)
    suffix = extension_from_url(url)
    if suffix in MEDIA_DESCRIPTOR_EXTENSIONS or mime in DESCRIPTOR_MIMES:
        return False
    if mime.startswith("image/") or mime in LEGACY_IMAGE_MIMES:
        return kind == "images"
    if mime.startswith("video/") or mime in LEGACY_VIDEO_MIMES:
        return kind == "videos"
    if mime.startswith("audio/"):
        return False
    # Legacy download endpoints sometimes put the filename in a query value.
    # Preserve the original URL in the TXT, including its exact escaping.
    if suffix not in IMAGE_SUFFIXES and suffix not in VIDEO_SUFFIXES and "?" in url:
        query = unquote(url.partition("?")[2].partition("#")[0])
        suffix = next((match[1].lower() for match in MEDIA_SUFFIX_PATTERN.finditer(query)), suffix)
    if kind == "images":
        return suffix in IMAGE_SUFFIXES
    # Transport stream and TypeScript share .ts. Accept ambiguous streams
    # with binary/unspecified metadata or the explicit video MIME above.
    if suffix == ".ts" and mime not in {"", "-", "application/octet-stream", "binary/octet-stream",
                                        "application/mp2t", "application/mpeg", "warc/revisit"}:
        return False
    return suffix in VIDEO_SUFFIXES
