"""Bounded process-local staging of transport-independent Profile uploads.

The MCP server serializes calls to this store with its import lock. Temporary
files are anonymous, contain no caller paths, and are never served via HTTP.
"""
from __future__ import annotations

import base64
import binascii
import hashlib
import re
import secrets
import tempfile
import time
from dataclasses import dataclass
from typing import Any, BinaryIO

from flarith.cache import ProfileCache, ResourceLimitError
from flarith.download import Downloaded

MAX_UPLOAD_CHUNK_BYTES = 1024 * 1024
MAX_UPLOAD_CHUNK_BASE64 = 4 * ((MAX_UPLOAD_CHUNK_BYTES + 2) // 3)
MAX_UPLOADS = 4
UPLOAD_TTL_SECONDS = 300
SHA256 = re.compile(r"[a-f0-9]{64}\Z")
UPLOAD_ID = re.compile(r"[a-f0-9]{64}\Z")


class UploadError(ValueError):
    def __init__(self, code: str, next_offset: int | None = None) -> None:
        self.code = code
        self.next_offset = next_offset
        super().__init__(code)


@dataclass(slots=True)
class _Upload:
    output: BinaryIO
    total_bytes: int
    expected_sha256: str
    digest: Any
    started: float
    touched: float
    offset: int = 0


class UploadStore:
    def __init__(self) -> None:
        self._entries: dict[str, _Upload] = {}

    def _discard(self, upload_id: str) -> None:
        self._entries.pop(upload_id).output.close()

    def expire(self) -> None:
        now = time.monotonic()
        for upload_id, entry in tuple(self._entries.items()):
            if now - entry.touched >= UPLOAD_TTL_SECONDS:
                self._discard(upload_id)

    def abort(self, upload_id: str) -> None:
        self.expire()
        if not UPLOAD_ID.fullmatch(upload_id) or upload_id not in self._entries:
            raise UploadError("UPLOAD_NOT_FOUND")
        self._discard(upload_id)

    def append(
        self, cache: ProfileCache, *, data_base64: str, total_bytes: int,
        expected_sha256: str, offset: int = 0, upload_id: str | None = None,
    ) -> dict | Downloaded:
        self.expire()
        limit = cache.limits.max_input_mib * 1024 * 1024
        if not 0 < total_bytes <= limit:
            raise ResourceLimitError("input size exceeds configured limit")
        if not SHA256.fullmatch(expected_sha256) or offset < 0:
            raise UploadError("INVALID_QUERY")
        if len(data_base64) > MAX_UPLOAD_CHUNK_BASE64:
            raise ResourceLimitError("upload chunk exceeds encoded limit")
        try:
            part = base64.b64decode(data_base64, validate=True)
        except (ValueError, binascii.Error) as exc:
            raise UploadError("INVALID_QUERY") from exc
        if len(part) > MAX_UPLOAD_CHUNK_BYTES:
            raise ResourceLimitError("upload chunk exceeds decoded limit")
        if not part:
            raise UploadError("INVALID_QUERY")

        now = time.monotonic()
        if upload_id is None:
            if offset != 0 or len(part) > total_bytes:
                raise UploadError("INVALID_QUERY")
            # Bound total reserved on-disk bytes, not just completed chunks.
            if (len(self._entries) >= MAX_UPLOADS
                    or sum(e.total_bytes for e in self._entries.values()) + total_bytes > limit):
                raise ResourceLimitError("upload staging limit exceeded")
            upload_id = secrets.token_hex(32)
            self._entries[upload_id] = _Upload(
                tempfile.TemporaryFile(), total_bytes, expected_sha256,
                hashlib.sha256(), now, now,
            )
        else:
            if not UPLOAD_ID.fullmatch(upload_id) or upload_id not in self._entries:
                raise UploadError("UPLOAD_NOT_FOUND")
        entry = self._entries[upload_id]
        if total_bytes != entry.total_bytes or expected_sha256 != entry.expected_sha256:
            raise UploadError("INVALID_QUERY")
        if offset != entry.offset:
            raise UploadError("OFFSET_MISMATCH", next_offset=entry.offset)
        if offset + len(part) > entry.total_bytes:
            raise UploadError("INVALID_QUERY")

        try:
            if entry.output.write(part) != len(part):
                raise OSError("incomplete staging write")
            entry.digest.update(part)
            entry.offset += len(part)
            entry.touched = now
            if entry.offset < entry.total_bytes:
                return {
                    "ok": True, "complete": False, "upload_id": upload_id,
                    "next_offset": entry.offset, "total_bytes": entry.total_bytes,
                    "max_chunk_bytes": MAX_UPLOAD_CHUNK_BYTES,
                }
            transport_sha256 = entry.digest.hexdigest()
            if transport_sha256 != entry.expected_sha256:
                raise UploadError("CONTENT_MISMATCH")
            cache.reserve_input(entry.total_bytes)
            entry.output.seek(0)
            payload = entry.output.read(entry.total_bytes)
            if len(payload) != entry.total_bytes:
                raise OSError("incomplete staging read")
            self._discard(upload_id)
            return Downloaded(payload, transport_sha256, (now - entry.started) * 1000)
        except Exception:
            if upload_id in self._entries:
                self._discard(upload_id)
            raise
