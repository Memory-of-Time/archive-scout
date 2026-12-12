"""Capture-bound proof for a decoded text derivative of an archived HTTP entity.

Only the verified streaming text path activates this observer. A CDX SHA-1
match at a complete content-decoding boundary is not a match for the saved
bytes themselves; retain the transfer-decoded wire entity and the transformation
manifest before publishing the derivative. No HTTP header can supply the proof.
"""
from __future__ import annotations

import base64
from contextlib import contextmanager
from contextvars import ContextVar
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import threading


active_layer_proof = ContextVar('archive_scout_layer_proof', default=None)
_CODINGS = frozenset({'', 'identity', 'gzip', 'x-gzip', 'deflate', 'br'})
_COMPRESSED = _CODINGS - {'', 'identity'}
_HEX = re.compile(r'[0-9a-f]{64}')
_MAX_MANIFEST = 65536
_BLOCK = 64 * 1024


def _json(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':')).encode('utf-8')


def _digest(value):
    return hashlib.sha256(_json(value)).hexdigest()


def _identity(row):
    return {'capture_id': int(row['id']), 'timestamp': str(row['timestamp']),
            'original_url': str(row['original_url'])}


def _directory(path):
    path = Path(path)
    captures = path.parent.parent.parent
    return (captures if captures.name == 'captures' else path.parent) / '.replay-proof'


class _Layers:
    def __init__(self, count, limit, raw=None):
        self.sha1 = [hashlib.sha1() for _ in range(count)]
        self.sha256 = [hashlib.sha256() for _ in range(count)]
        self.sizes = [0] * count
        self.limit = limit
        self.raw = raw

    def track(self, chunks, index):
        for chunk in chunks:
            self.sizes[index] += len(chunk)
            if self.sizes[index] > self.limit:
                raise RuntimeError(f'response exceeds {self.limit:,} bytes at decoding layer {index}')
            self.sha1[index].update(chunk)
            self.sha256[index].update(chunk)
            if index == 0 and self.raw is not None:
                self.raw.write(chunk)
            yield chunk

    def values(self):
        return [{'bytes': size, 'sha1': base64.b32encode(one.digest()).decode('ascii'),
                 'sha256': two.hexdigest()}
                for size, one, two in zip(self.sizes, self.sha1, self.sha256)]


class LayerProof:
    """One transfer at a time; spill to a delete-on-close file, never to RAM.

    Each content boundary has its own byte ceiling, including intermediate
    expansion. A failed or directly verified transfer retains no extra file.
    """
    def __init__(self, path, row, max_bytes):
        from ..network.transports import _valid_cdx_digest
        self.path = Path(path)
        self.identity = _identity(row)
        self.expected = _valid_cdx_digest(dict(row).get('digest'))
        self.limit = int(max_bytes)
        self.raw = None
        self.layers = None
        self.codings = []
        self.result = None
        self.observed = None
        self.proof_id = ''

    @contextmanager
    def activate(self):
        token = active_layer_proof.set(self)
        try:
            yield
        finally:
            active_layer_proof.reset(token)

    def reset(self):
        if self.raw is not None:
            self.raw.close()
        self.raw = self.layers = self.result = None
        self.codings = []
        self.observed = None
        self.proof_id = ''

    close = reset

    def start(self, codings, expected):
        self.reset()
        if (not self.expected or expected != self.expected or not 1 <= len(codings) <= 4
                or any(coding not in _CODINGS for coding in codings)
                or not any(coding in _COMPRESSED for coding in codings)):
            return False
        self.codings = list(codings)
        self.raw = tempfile.TemporaryFile(mode='w+b', dir=self.path.parent)
        self.layers = _Layers(len(codings) + 1, self.limit, self.raw)
        return True

    def track(self, chunks, index):
        return self.layers.track(chunks, index)

    def complete(self):
        values = self.layers.values()
        observed = {'decoding_chain': list(self.codings), 'decoding_layers': values}
        # The ordinary saved-body proof is preferable and needs no sidecar.
        if values[-1]['sha1'] == self.expected:
            self.reset()
            self.observed = observed
            return
        matching = [i for i, value in enumerate(values[:-1]) if value['sha1'] == self.expected]
        if not matching:
            self.reset()
            self.observed = observed
            return
        self.observed = observed
        self.result = {'version': 1, **self.identity, 'expected_cdx_digest': self.expected,
                       'codings': self.codings, 'layers': values, 'matching_layer': matching[-1],
                       'max_bytes': self.limit}

    def matches(self, response, request_url):
        if self.result is None:
            return False
        final = self.result['layers'][-1]
        return (response.get('status') == 200 and response.get('final_url') == request_url
                and not any(str(key).lower() == 'content-range' for key in response.get('headers', {}))
                and final['bytes'] > 0 and response.get('bytes') == final['bytes']
                and response.get('content_hash') == final['sha256']
                and response.get('candidate_digest') == final['sha1'])

    def publish(self, response, request_url):
        if not self.matches(response, request_url):
            return ''
        from .checkpoint import sync_directory
        from ..utils import atomic_write_bytes
        manifest = {**self.result, 'final_url': request_url, 'http_status': 200}
        encoded = _json(manifest)
        if len(encoded) > _MAX_MANIFEST:
            raise RuntimeError('representation proof manifest exceeds metadata limit')
        proof_id = _digest(manifest)
        folder = _directory(self.path)
        folder.mkdir(parents=True, exist_ok=True)
        sync_directory(folder.parent)
        wire = folder / (proof_id + '.wire')
        partial = folder / (proof_id + '.wire.partial')
        # A content-addressed name never overwrites another observation. A
        # crash before the receipt can leave an orphan, but not a false proof.
        try:
            self.raw.seek(0)
            with partial.open('wb') as handle:
                for chunk in iter(lambda: self.raw.read(_BLOCK), b''):
                    handle.write(chunk)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(partial, wire)
            sync_directory(folder)
            atomic_write_bytes(folder / (proof_id + '.json'), encoded)
            sync_directory(folder)
        finally:
            failed = sys.exc_info()[0] is not None
            try:
                partial.unlink(missing_ok=True)
            except OSError:
                if not failed:
                    raise
        self.proof_id = proof_id
        return proof_id


def verify_retained_proof(path, row, receipt, actual_sha256, actual_bytes):
    """Reproduce all decoding boundaries from retained wire on crash recovery.

    The receipt must already match the derivative, identity and replay time.
    A missing/corrupt proof is unresolved. No trust in a digest string alone.
    """
    from ..network.transports import _decode_single_verified_chunks, _valid_cdx_digest
    proof_id = receipt.get('representation_proof', '')
    if not isinstance(proof_id, str) or not _HEX.fullmatch(proof_id):
        return False
    folder = _directory(path)
    try:
        with (folder / (proof_id + '.json')).open('rb') as handle:
            raw = handle.read(_MAX_MANIFEST + 1)
        if len(raw) > _MAX_MANIFEST:
            return False
        value = json.loads(raw)
        if not isinstance(value, dict) or _digest(value) != proof_id or value.get('version') != 1:
            return False
        if any(value.get(key) != expected for key, expected in _identity(row).items()):
            return False
        expected = _valid_cdx_digest(dict(row).get('digest'))
        if (not expected or value.get('expected_cdx_digest') != expected
                or value.get('final_url') != receipt.get('final_url')
                or value.get('http_status') != 200 or receipt.get('http_status') != 200):
            return False
        codings, layers = value['codings'], value['layers']
        limit, matching = value['max_bytes'], value['matching_layer']
        if (not isinstance(codings, list) or not 1 <= len(codings) <= 4
                or any(coding not in _CODINGS for coding in codings)
                or not any(coding in _COMPRESSED for coding in codings)
                or not isinstance(layers, list) or len(layers) != len(codings) + 1
                or type(limit) is not int or limit <= 0
                or type(matching) is not int or not 0 <= matching < len(codings)):
            return False
        if any(not isinstance(layer, dict) or type(layer.get('bytes')) is not int
               or not 0 < layer['bytes'] <= limit for layer in layers):
            return False
        if (layers[matching]['sha1'] != expected or layers[-1]['sha256'] != actual_sha256
                or layers[-1]['bytes'] != actual_bytes):
            return False
        wire = folder / (proof_id + '.wire')
        if wire.stat().st_size != layers[0]['bytes']:
            return False
        # Bound expansion by the original configured limit, and additionally
        # reject every changed boundary against its recorded exact size/hash.
        measured = _Layers(len(layers), limit)
        stop = threading.Event()
        with wire.open('rb') as stream:
            decoded = measured.track(iter(lambda: stream.read(_BLOCK), b''), 0)
            for index, coding in enumerate(reversed(codings), 1):
                decoded = _decode_single_verified_chunks(decoded, {'content-encoding': coding}, stop)
                decoded = measured.track(decoded, index)
            for _ in decoded:
                pass
        return measured.values() == layers
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, OverflowError):
        return False
