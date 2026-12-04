"""Monotonic-deadline AF_UNIX HTTP/1.1 + HMAC transport for hermes-desk confirm IPC."""

from __future__ import annotations

import hashlib
import hmac
import http.client
import json
import os
import socket
import stat
import time
from pathlib import Path
from typing import Any, Optional


class DeskIpcConfigError(Exception):
    """Local IPC socket or HMAC key configuration error."""


class _DeadlineUnixSocket(socket.socket):
    """AF_UNIX stream socket enforcing one shared monotonic deadline across connect/send/recv."""

    def __init__(self, deadline: float) -> None:
        super().__init__(socket.AF_UNIX, socket.SOCK_STREAM)
        self._deadline = deadline

    def _arm_timeout(self) -> None:
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("desk confirm IPC deadline exceeded")
        self.settimeout(remaining)

    def connect(self, address: Any) -> None:
        self._arm_timeout()
        super().connect(address)

    def sendall(self, data: Any, flags: int = 0) -> None:
        view, sent = memoryview(data).cast("B"), 0
        while sent < len(view):
            self._arm_timeout()
            if (n := self.send(view[sent:], flags)) <= 0:
                raise ConnectionResetError("socket closed during send")
            sent += n

    def recv(self, bufsize: int, flags: int = 0) -> bytes:
        self._arm_timeout()
        return super().recv(bufsize, flags)

    def recv_into(self, buffer: Any, nbytes: int = 0, flags: int = 0) -> int:
        self._arm_timeout()
        return super().recv_into(buffer, nbytes, flags)


class _UnixHTTPConnection(http.client.HTTPConnection):
    """HTTP/1.1 connection over AF_UNIX bound to a single monotonic deadline (no proxy env)."""

    def __init__(self, sock_path: Path, deadline: float) -> None:
        super().__init__("hermes-desk.local", timeout=max(0.001, deadline - time.monotonic()))
        self._unix_path = str(sock_path)
        self._deadline = deadline

    def connect(self) -> None:
        sock = _DeadlineUnixSocket(self._deadline)
        try:
            sock.connect(self._unix_path)
        except BaseException:
            sock.close()
            raise
        self.sock = sock


def load_desk_hmac_secret(key_path: Path) -> bytes:
    """Read and validate the local HMAC key file without following symlinks or world-readable modes."""
    resolved = key_path.expanduser()
    try:
        st = os.lstat(resolved)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            raise DeskIpcConfigError("key_not_regular_file")
        if (stat.S_IMODE(st.st_mode) & 0o007) != 0:
            raise DeskIpcConfigError("key_world_accessible")
        raw = resolved.read_bytes().strip()
    except OSError as exc:
        raise DeskIpcConfigError(f"key_io_failed:{type(exc).__name__}") from None
    if len(raw) < 16:
        raise DeskIpcConfigError("key_too_short")
    return raw


def compute_desk_ipc_signature(
    secret: bytes, *, method: str, path: str, timestamp: str, raw_body: bytes,
) -> str:
    canonical = f"{method.upper()}\n{path}\n{timestamp}\n{hashlib.sha256(raw_body).hexdigest()}".encode()
    return hmac.new(secret, canonical, hashlib.sha256).hexdigest()


def _parse_expected_content_length(resp: http.client.HTTPResponse, max_bytes: int) -> Optional[int]:
    te = resp.headers.get_all("Transfer-Encoding") or []
    if te and (len(te) != 1 or te[0].strip().lower() != "chunked"):
        raise http.client.HTTPException("unsupported Transfer-Encoding")
    cl = resp.headers.get_all("Content-Length") or []
    if not cl:
        return None
    if resp.chunked:
        raise http.client.HTTPException("conflicting Transfer-Encoding and Content-Length")
    texts = [str(v).strip() for v in cl]
    if not all(t and t.isascii() and t.isdigit() for t in texts) or len({int(t) for t in texts}) != 1:
        raise http.client.HTTPException("malformed or conflicting Content-Length")
    expected = int(texts[0])
    if expected > max_bytes:
        raise http.client.HTTPException("response Content-Length exceeds limit")
    return expected


def read_bounded_http_body(resp: http.client.HTTPResponse, max_bytes: int) -> bytes:
    """Read an HTTP response body strictly; raise on premature EOF, incomplete chunked, or overflow."""
    expected_len = _parse_expected_content_length(resp, max_bytes)
    if resp.chunked:
        raw = resp.read(max_bytes + 1)
        if len(raw) > max_bytes:
            raise http.client.HTTPException("chunked response exceeds limit")
        if not resp.isclosed():
            raise http.client.IncompleteRead(raw)
        return raw
    limit = expected_len if expected_len is not None else max_bytes + 1
    chunks: list[bytes] = []
    total = 0
    while total < limit:
        chunk = resp.read(limit - total)
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
    raw = b"".join(chunks)
    if expected_len is not None and len(raw) < expected_len:
        raise http.client.IncompleteRead(raw, expected_len - len(raw))
    if len(raw) > max_bytes:
        raise http.client.HTTPException("response exceeds limit")
    return raw


def post_desk_confirm_uds(
    *,
    sock_path: Path,
    path: str,
    payload: dict[str, Any],
    secret: bytes,
    deadline: float,
    max_response_bytes: int,
) -> tuple[int, Optional[dict[str, Any]]]:
    """POST a signed JSON payload over AF_UNIX under one monotonic deadline."""
    if deadline <= time.monotonic():
        raise TimeoutError("desk confirm IPC deadline exceeded")
    try:
        st = os.lstat(sock_path)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISSOCK(st.st_mode):
            raise DeskIpcConfigError("socket_not_unix_socket")
    except FileNotFoundError:
        pass  # Let AF_UNIX connect surface OSError as retryable transient failure.
    raw_body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
    ts = f"{time.time():.3f}"
    sig = compute_desk_ipc_signature(secret, method="POST", path=path, timestamp=ts, raw_body=raw_body)
    headers = {
        "Content-Type": "application/json",
        "Connection": "close",
        "X-Desk-Confirm-Timestamp": ts,
        "X-Desk-Confirm-Signature": sig,
    }
    conn = _UnixHTTPConnection(sock_path, deadline)
    try:
        conn.request("POST", path, body=raw_body, headers=headers)
        resp = conn.getresponse()
        raw_resp = read_bounded_http_body(resp, max_response_bytes)
        status_code = resp.status
    finally:
        conn.close()
    try:
        parsed = json.loads(raw_resp.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        parsed = None
    return status_code, (parsed if isinstance(parsed, dict) else None)
