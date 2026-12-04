"""Unit and real-UDS integration tests for Feishu hermes-desk confirmation card callbacks."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import http.server
import importlib.util
import json
import logging
import os
import socket
import socketserver
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

if importlib.util.find_spec("lark_oapi") is None and "lark_oapi" not in sys.modules:
    _mod = MagicMock()
    for _name in ("lark_oapi", "lark_oapi.api.im.v1", "lark_oapi.event", "lark_oapi.event.callback_type"):
        sys.modules.setdefault(_name, _mod)

from gateway.config import PlatformConfig
import plugins.platforms.feishu.adapter as feishu_module
from plugins.platforms.feishu.adapter import FeishuAdapter
from plugins.platforms.feishu.adapter_desk_confirm import (
    MAX_INFLIGHT_DESK_TOKENS,
    _DESK_CONFIRM_TIMEOUT_SECONDS,
    _DESK_INFLIGHT_TOAST,
    _DESK_SETTLED_TOKENS_MAX,
    _DESK_TIMEOUT_NEUTRAL_TOAST,
    _DESK_UNAUTHORIZED_TOAST,
)

CHAT_ID = "oc_desk_chat_1"
OWNER_OPEN_ID = "ou_owner_ok"
MSG_ID = "om_card_msg_1"
TEST_SECRET = b"desk-ipc-test-secret-key-0123456789abcdef"


class _FakeCard:
    def __init__(self) -> None:
        self.type = None
        self.data = None


class _FakeToast:
    def __init__(self) -> None:
        self.type = None
        self.content = None


class _FakeP2Response:
    def __init__(self) -> None:
        self.card = None
        self.toast = None


class _ThreadedUnixHTTPServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True


class _MockDeskUdsServer:
    """Real AF_UNIX HTTP server verifying hermes-desk's exact HMAC & payload protocol."""

    def __init__(self, sock_path: Path, secret: bytes) -> None:
        self.sock_path = sock_path
        self.secret = secret
        self.requests: list[dict] = []
        self._lock = threading.Lock()
        self.handler_fn = self._default_handler
        self._server = self._build_server()
        self._thread = threading.Thread(
            target=self._server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True,
        )
        self._thread.start()

    @staticmethod
    def _default_handler(path: str, payload: dict, headers: dict[str, str]) -> tuple[int, dict]:
        return 202, {
            "ok": True,
            "code": "CLAIMED_EXECUTING",
            "confirm_id": path.split("/")[3],
            "status": "CLAIMED",
            "card": {"header": {"title": {"tag": "plain_text", "content": "执行中"}}, "elements": []},
        }

    def _build_server(self) -> _ThreadedUnixHTTPServer:
        outer = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                raw_body = self.rfile.read(length)
                hdrs = {k.lower(): v for k, v in self.headers.items()}
                ts = hdrs.get("x-desk-confirm-timestamp", "")
                sig = hdrs.get("x-desk-confirm-signature", "")
                body_sha = hashlib.sha256(raw_body).hexdigest()
                canonical = f"POST\n{self.path}\n{ts}\n{body_sha}".encode()
                expected_sig = hmac.new(outer.secret, canonical, hashlib.sha256).hexdigest()
                sig_valid = bool(ts and sig and hmac.compare_digest(expected_sig, sig.lower()))
                ts_fresh = False
                try:
                    ts_fresh = abs(time.time() - float(ts)) <= 30.0
                except ValueError:
                    ts_fresh = False
                parsed = json.loads(raw_body.decode())
                with outer._lock:
                    outer.requests.append({
                        "method": "POST",
                        "path": self.path,
                        "raw_body": raw_body,
                        "payload": parsed,
                        "headers": hdrs,
                        "sig_valid": sig_valid,
                        "ts_fresh": ts_fresh,
                    })
                status, resp_body = outer.handler_fn(self.path, parsed, hdrs)
                encoded = json.dumps(resp_body, ensure_ascii=False).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(encoded)))
                    self.end_headers()
                    self.wfile.write(encoded)
                except BrokenPipeError:
                    return

        return _ThreadedUnixHTTPServer(str(self.sock_path), _Handler)

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)


@pytest.fixture
def desk_ipc():
    """Create a short temp dir (safe for macOS 104-byte AF_UNIX path limit) with key + live UDS server."""
    with tempfile.TemporaryDirectory(prefix="dk_") as raw_dir:
        base = Path(raw_dir)
        key_file = base / "confirm_ipc.key"
        key_file.write_bytes(TEST_SECRET + b"\n")
        os.chmod(key_file, 0o600)
        sock_path = base / "confirm.sock"
        server = _MockDeskUdsServer(sock_path, TEST_SECRET)
        try:
            yield SimpleNamespace(dir=base, sock=sock_path, key=key_file, server=server)
        finally:
            server.close()


def _make_adapter(monkeypatch, *, extra: dict | None = None, loop_ready: bool = True) -> FeishuAdapter:
    monkeypatch.setattr(feishu_module, "P2CardActionTriggerResponse", _FakeP2Response)
    monkeypatch.setattr(feishu_module, "CallBackCard", _FakeCard)
    monkeypatch.setattr(feishu_module, "CallBackToast", _FakeToast)
    adapter = FeishuAdapter(PlatformConfig(enabled=True, extra=extra or {}))
    adapter._client = MagicMock()
    adapter._allowed_group_users = {OWNER_OPEN_ID}
    if loop_ready:
        adapter._loop = MagicMock()
        adapter._loop.is_closed = MagicMock(return_value=False)
    else:
        adapter._loop = None
    return adapter


def _make_click(
    action_value: dict,
    *,
    open_id: str = OWNER_OPEN_ID,
    chat_id: str = CHAT_ID,
    message_id: str = MSG_ID,
    token: str = "tok_1",
) -> SimpleNamespace:
    return SimpleNamespace(
        event=SimpleNamespace(
            token=token,
            context=SimpleNamespace(open_chat_id=chat_id, open_message_id=message_id),
            operator=SimpleNamespace(open_id=open_id, user_id="", union_id=""),
            action=SimpleNamespace(tag="button", value=action_value),
        )
    )


def _valid_value(confirm_id: str = "cfm_abc_123", action: str = "approve", plan_version: int = 2) -> dict:
    return {
        "desk_confirm": "v1",
        "confirm_id": confirm_id,
        "action": action,
        "plan_version": plan_version,
    }


def test_real_uds_roundtrip_202_hmac_and_zero_llm_leakage(monkeypatch, desk_ipc, caplog):
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    adapter._handle_card_action_event = AsyncMock()
    adapter._handle_message_with_guards = AsyncMock()
    # Simulate owl-trader currently busy on this chat.
    adapter._active_sessions[f"feishu:{CHAT_ID}"] = True

    with caplog.at_level(logging.DEBUG), patch("asyncio.run_coroutine_threadsafe") as mock_submit:
        resp = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_202"))

    assert isinstance(resp, _FakeP2Response)
    assert resp.card is not None and resp.card.type == "raw"
    assert resp.card.data["header"]["title"]["content"] == "执行中"
    assert resp.toast is None
    mock_submit.assert_not_called()
    adapter._handle_card_action_event.assert_not_called()
    adapter._handle_message_with_guards.assert_not_called()

    assert len(desk_ipc.server.requests) == 1
    req = desk_ipc.server.requests[0]
    assert req["path"] == "/internal/confirm/cfm_abc_123/feishu-callback"
    assert req["sig_valid"] is True and req["ts_fresh"] is True
    assert req["payload"] == {
        "action": "approve",
        "plan_version": 2,
        "operator_open_id": OWNER_OPEN_ID,
        "chat_id": CHAT_ID,
        "feishu_message_id": MSG_ID,
    }
    # Secret and signature must never appear in logs.
    log_blob = "\n".join(caplog.messages)
    assert TEST_SECRET.decode() not in log_blob
    assert req["headers"]["x-desk-confirm-signature"] not in log_blob


def test_200_with_card_and_optional_toast_and_env_resolution(monkeypatch, desk_ipc):
    monkeypatch.setenv("HERMES_DESK_MANUAL_CONFIRM_IPC_DIR", str(desk_ipc.dir))
    monkeypatch.setenv("HERMES_DESK_MANUAL_CONFIRM_IPC_KEY_FILE", str(desk_ipc.key))
    desk_ipc.server.handler_fn = lambda path, payload, hdrs: (
        200,
        {
            "ok": True,
            "code": "REJECTED",
            "card": {"header": {"title": {"tag": "plain_text", "content": "已放弃"}}, "elements": []},
            "toast": {"type": "success", "content": "已放弃本次开仓"},
        },
    )
    adapter = _make_adapter(monkeypatch)
    resp = adapter._on_card_action_trigger(_make_click(_valid_value(action="reject"), token="tok_200"))
    assert resp.card is not None and resp.card.type == "raw"
    assert resp.card.data["header"]["title"]["content"] == "已放弃"
    assert resp.toast is not None and resp.toast.type == "success" and resp.toast.content == "已放弃本次开仓"
    assert "tok_200" in adapter._settled_desk_tokens


@pytest.mark.parametrize(
    ("status", "body", "expect_card", "expect_substr"),
    [
        (403, {"ok": False, "error": "OWNER_OPEN_ID_MISMATCH"}, False, "无权限"),
        (403, {"ok": False, "error": "ENTRY_MODE_WITHDRAWN"}, False, "关闭手动确认"),
        (404, {"ok": False, "error": "CONFIRMATION_NOT_FOUND"}, False, "未找到"),
        (409, {"ok": False, "error": "PLAN_VERSION_MISMATCH"}, False, "版本已过期"),
        (409, {"ok": False, "error": "CONFIRMATION_NOT_PENDING:CLAIMED"}, False, "已处理"),
        (
            410,
            {
                "ok": False,
                "code": "CONFIRMATION_EXPIRED",
                "card": {"header": {"title": {"tag": "plain_text", "content": "EXPIRED"}}, "elements": []},
            },
            True,
            "已过期",
        ),
    ],
)
def test_4xx_deterministic_errors_settle_token_and_render_card_or_toast(
    monkeypatch, desk_ipc, status, body, expect_card, expect_substr,
):
    desk_ipc.server.handler_fn = lambda path, payload, hdrs: (status, body)
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    tok = f"tok_{status}_{expect_card}"
    resp = adapter._on_card_action_trigger(_make_click(_valid_value(), token=tok))
    assert isinstance(resp, _FakeP2Response)
    assert (resp.card is not None) is expect_card
    assert resp.toast is not None and expect_substr in resp.toast.content
    assert tok in adapter._settled_desk_tokens

    # Replay with same token returns cached response without hitting UDS again.
    replay = adapter._on_card_action_trigger(_make_click(_valid_value(), token=tok))
    assert replay is resp
    assert len(desk_ipc.server.requests) == 1


def test_timeout_returns_neutral_toast_and_remains_retryable(monkeypatch, desk_ipc):
    assert _DESK_CONFIRM_TIMEOUT_SECONDS == 1.5
    release = threading.Event()
    calls = 0

    def _slow_once(path, payload, hdrs):
        nonlocal calls
        calls += 1
        if calls == 1:
            release.wait(timeout=5.0)
        return 200, {
            "ok": True,
            "code": "ALREADY_SETTLED",
            "card": {"header": {"title": {"tag": "plain_text", "content": "已处理"}}, "elements": []},
        }

    desk_ipc.server.handler_fn = _slow_once
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    adapter._desk_confirm_timeout = 0.25

    try:
        t0 = time.monotonic()
        resp1 = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_timeout"))
        elapsed = time.monotonic() - t0
    finally:
        release.set()

    assert elapsed < 1.5
    assert resp1.card is None
    assert resp1.toast is not None
    assert resp1.toast.content == _DESK_TIMEOUT_NEUTRAL_TOAST
    assert "本次点击未生效" not in resp1.toast.content
    assert "tok_timeout" not in adapter._inflight_desk_tokens
    assert "tok_timeout" not in adapter._settled_desk_tokens

    # Same token retries cleanly once server is responsive.
    resp2 = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_timeout"))
    assert resp2.card is not None and resp2.card.data["header"]["title"]["content"] == "已处理"
    assert "tok_timeout" in adapter._settled_desk_tokens


def test_5xx_and_uds_connect_error_do_not_settle_token(monkeypatch, desk_ipc):
    # 503 retryable
    desk_ipc.server.handler_fn = lambda path, payload, hdrs: (503, {"ok": False, "error": "SQLITE_BUSY_RETRYABLE"})
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    resp_503 = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_503"))
    assert resp_503.toast.content == _DESK_TIMEOUT_NEUTRAL_TOAST
    assert "tok_503" not in adapter._settled_desk_tokens
    assert "tok_503" not in adapter._inflight_desk_tokens

    # Missing UDS socket -> ConnectError -> retryable neutral toast
    missing_sock = desk_ipc.dir / "not_started.sock"
    adapter_missing = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(missing_sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    resp_conn = adapter_missing._on_card_action_trigger(_make_click(_valid_value(), token="tok_conn"))
    assert resp_conn.toast.content == _DESK_TIMEOUT_NEUTRAL_TOAST
    assert "tok_conn" not in adapter_missing._settled_desk_tokens
    assert "tok_conn" not in adapter_missing._inflight_desk_tokens


def test_concurrent_duplicate_token_inflight_guard_and_bounded_cache(monkeypatch, desk_ipc):
    entered = threading.Event()
    release = threading.Event()

    def _gated(path, payload, hdrs):
        entered.set()
        release.wait(timeout=5.0)
        return 202, {"ok": True, "code": "CLAIMED_EXECUTING", "card": {"elements": [{"tag": "div"}]}}

    desk_ipc.server.handler_fn = _gated
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    result_box: list = []

    def _worker():
        result_box.append(adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_race")))

    t1 = threading.Thread(target=_worker)
    t1.start()
    try:
        assert entered.wait(timeout=3.0)
        # Second click with the SAME token while first is in-flight must NOT fire IPC.
        resp_inflight = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_race"))
        assert resp_inflight.card is None
        assert resp_inflight.toast is not None and resp_inflight.toast.content == _DESK_INFLIGHT_TOAST
    finally:
        release.set()
    t1.join(timeout=3.0)

    assert len(result_box) == 1 and result_box[0].card is not None
    assert len(desk_ipc.server.requests) == 1

    # Third click after settlement hits bounded cache.
    resp_cached = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_race"))
    assert resp_cached is result_box[0]
    assert len(desk_ipc.server.requests) == 1

    # Verify bounded LRU eviction at _DESK_SETTLED_TOKENS_MAX (512).
    for i in range(_DESK_SETTLED_TOKENS_MAX + 20):
        adapter._release_desk_token(f"tok_evict_{i}", settled_response=_FakeP2Response())
    assert len(adapter._settled_desk_tokens) == _DESK_SETTLED_TOKENS_MAX
    assert "tok_race" not in adapter._settled_desk_tokens


@pytest.mark.parametrize(
    "bad_value",
    [
        {"desk_confirm": "v2", "confirm_id": "cfm_1", "action": "approve", "plan_version": 1},
        {"desk_confirm": "", "confirm_id": "cfm_1", "action": "approve", "plan_version": 1},
        {"desk_confirm": None, "confirm_id": "cfm_1", "action": "approve", "plan_version": 1},
        {"desk_confirm": False},
        {"desk_confirm": "v1"},
        {"desk_confirm": "v1", "confirm_id": "../etc/passwd", "action": "approve", "plan_version": 1},
        {"desk_confirm": "v1", "confirm_id": "cfm_1/../evil", "action": "approve", "plan_version": 1},
        {"desk_confirm": "v1", "confirm_id": "cfm/1", "action": "approve", "plan_version": 1},
        {"desk_confirm": "v1", "confirm_id": "cfm_1?x=1", "action": "approve", "plan_version": 1},
        {"desk_confirm": "v1", "confirm_id": "cfm_1\n", "action": "approve", "plan_version": 1},
        {"desk_confirm": "v1", "confirm_id": "a" * 129, "action": "approve", "plan_version": 1},
        {"desk_confirm": "v1", "confirm_id": "cfm_1", "action": "force_buy", "plan_version": 1},
        {"desk_confirm": "v1", "confirm_id": "cfm_1", "action": "approve", "plan_version": 0},
        {"desk_confirm": "v1", "confirm_id": "cfm_1", "action": "approve", "plan_version": True},
        {"desk_confirm": "v1", "confirm_id": "cfm_1", "action": "approve", "plan_version": "abc"},
    ],
)
def test_key_presence_terminal_consumption_rejects_malformed_and_path_traversal(monkeypatch, desk_ipc, bad_value):
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    adapter._handle_card_action_event = AsyncMock()
    with patch("asyncio.run_coroutine_threadsafe") as mock_submit:
        resp = adapter._on_card_action_trigger(_make_click(bad_value, token="tok_bad"))

    assert isinstance(resp, _FakeP2Response)
    assert resp.card is None
    assert resp.toast is not None and resp.toast.content
    assert len(desk_ipc.server.requests) == 0
    mock_submit.assert_not_called()
    adapter._handle_card_action_event.assert_not_called()


def test_unauthorized_clicker_rejected_before_ipc_and_without_llm_leakage(monkeypatch, desk_ipc):
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    adapter._handle_card_action_event = AsyncMock()
    with patch("asyncio.run_coroutine_threadsafe") as mock_submit:
        resp = adapter._on_card_action_trigger(_make_click(_valid_value(), open_id="ou_stranger", token="tok_unauth"))

    assert isinstance(resp, _FakeP2Response)
    assert resp.card is None
    assert resp.toast is not None and resp.toast.content == _DESK_UNAUTHORIZED_TOAST
    assert len(desk_ipc.server.requests) == 0
    assert "tok_unauth" not in adapter._settled_desk_tokens
    mock_submit.assert_not_called()
    adapter._handle_card_action_event.assert_not_called()


def test_unconfigured_or_unsafe_key_or_unexpected_exception_fails_closed(monkeypatch, desk_ipc):
    # Unconfigured IPC
    for env_key in (
        "HERMES_DESK_CONFIRM_IPC_SOCK",
        "HERMES_DESK_MANUAL_CONFIRM_IPC_DIR",
        "HERMES_DESK_IPC_DIR",
        "HERMES_DESK_MANUAL_CONFIRM_IPC_KEY_FILE",
        "HERMES_DESK_CONFIRM_IPC_KEY_FILE",
    ):
        monkeypatch.delenv(env_key, raising=False)
    adapter = _make_adapter(monkeypatch)
    adapter._handle_card_action_event = AsyncMock()
    resp = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_uncfg"))
    assert isinstance(resp, _FakeP2Response) and resp.card is None and resp.toast is not None
    assert "tok_uncfg" not in adapter._settled_desk_tokens
    adapter._handle_card_action_event.assert_not_called()

    # World-readable key file rejected fail-closed
    bad_key = desk_ipc.dir / "world.key"
    bad_key.write_bytes(TEST_SECRET)
    os.chmod(bad_key, 0o644)
    adapter_bad_key = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(bad_key)},
    )
    resp_key = adapter_bad_key._on_card_action_trigger(_make_click(_valid_value(), token="tok_badkey"))
    assert resp_key.toast is not None and len(desk_ipc.server.requests) == 0

    # Unexpected runtime exception inside handler still returns toast, never None / never falls through
    monkeypatch.setattr(adapter_bad_key, "_handle_desk_confirm_card_action_inner", MagicMock(side_effect=RuntimeError("boom")))
    resp_boom = adapter_bad_key._on_card_action_trigger(_make_click(_valid_value(), token="tok_boom"))
    assert isinstance(resp_boom, _FakeP2Response)
    assert resp_boom.toast is not None and resp_boom.toast.content == _DESK_TIMEOUT_NEUTRAL_TOAST


def test_unexpected_exception_logs_only_class_name_without_message_or_traceback(monkeypatch, desk_ipc, caplog):
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    secret_sentinel = "SENSITIVE_INTERNAL_DETAIL_998877"
    monkeypatch.setattr(
        adapter,
        "_handle_desk_confirm_card_action_inner",
        MagicMock(side_effect=RuntimeError(secret_sentinel)),
    )
    with caplog.at_level(logging.DEBUG):
        resp = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_exc_log"))

    assert isinstance(resp, _FakeP2Response)
    assert resp.toast is not None and resp.toast.content == _DESK_TIMEOUT_NEUTRAL_TOAST
    matching = [rec for rec in caplog.records if "Unexpected desk confirm callback error" in rec.getMessage()]
    assert len(matching) == 1
    assert "RuntimeError" in matching[0].getMessage()
    assert secret_sentinel not in matching[0].getMessage()
    assert matching[0].exc_info is None


def _drain_http_request(conn: socket.socket) -> None:
    """Read complete HTTP headers and Content-Length body before responding/closing."""
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = conn.recv(4096)
        if not chunk:
            return
        buf += chunk
    head, rest = buf.split(b"\r\n\r\n", 1)
    content_length = 0
    for line in head.split(b"\r\n")[1:]:
        if line.lower().startswith(b"content-length:"):
            content_length = int(line.split(b":", 1)[1].strip())
            break
    while len(rest) < content_length:
        chunk = conn.recv(4096)
        if not chunk:
            return
        rest += chunk


def test_single_total_deadline_aborts_split_headers_and_body_delay(monkeypatch):
    """Headers after 60% of budget + body after another 60% (>100% total) must abort cleanly."""
    with tempfile.TemporaryDirectory(prefix="dk_dl_") as raw_dir:
        base = Path(raw_dir)
        key_file = base / "confirm_ipc.key"
        key_file.write_bytes(TEST_SECRET + b"\n")
        os.chmod(key_file, 0o600)
        sock_path = base / "confirm.sock"
        stop_event = threading.Event()
        slow_first = {"remaining": 1}

        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(str(sock_path))
        srv.listen(4)
        srv.settimeout(0.1)

        def _serve() -> None:
            while not stop_event.is_set():
                try:
                    conn, _ = srv.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                with conn:
                    conn.settimeout(1.0)
                    try:
                        _drain_http_request(conn)
                    except OSError:
                        continue
                    body = json.dumps({
                        "ok": True,
                        "code": "ALREADY_SETTLED",
                        "card": {"header": {"title": {"tag": "plain_text", "content": "已处理"}}, "elements": []},
                    }, ensure_ascii=False).encode()
                    header = (
                        "HTTP/1.1 200 OK\r\n"
                        "Content-Type: application/json\r\n"
                        f"Content-Length: {len(body)}\r\n"
                        "Connection: close\r\n\r\n"
                    ).encode()
                    if slow_first["remaining"] > 0:
                        slow_first["remaining"] -= 1
                        stop_event.wait(timeout=0.18)  # 60% of 0.30s budget before headers
                        try:
                            conn.sendall(header)
                        except OSError:
                            continue
                        stop_event.wait(timeout=0.18)  # another 60% before body (total 120%)
                        try:
                            conn.sendall(body)
                        except OSError:
                            continue
                    else:
                        try:
                            conn.sendall(header + body)
                        except OSError:
                            continue

        thread = threading.Thread(target=_serve, daemon=True)
        thread.start()
        try:
            adapter = _make_adapter(
                monkeypatch,
                extra={"desk_confirm_ipc_sock": str(sock_path), "desk_confirm_ipc_key_file": str(key_file)},
            )
            adapter._desk_confirm_timeout = 0.30

            t0 = time.monotonic()
            resp1 = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_split_dl"))
            elapsed = time.monotonic() - t0

            assert elapsed < 0.45
            assert resp1.card is None
            assert resp1.toast is not None and resp1.toast.content == _DESK_TIMEOUT_NEUTRAL_TOAST
            assert "tok_split_dl" not in adapter._inflight_desk_tokens
            assert "tok_split_dl" not in adapter._settled_desk_tokens

            # Same token retries cleanly once server responds promptly.
            resp2 = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_split_dl"))
            assert resp2.card is not None and resp2.card.data["header"]["title"]["content"] == "已处理"
            assert "tok_split_dl" in adapter._settled_desk_tokens
        finally:
            stop_event.set()
            srv.close()
            thread.join(timeout=2.0)


@pytest.mark.parametrize(
    "transient_code",
    [
        "IPC_TIMESTAMP_OUT_OF_WINDOW",
        "INVALID_IPC_SIGNATURE",
        "MISSING_IPC_SIGNATURE_HEADERS",
        "INVALID_IPC_TIMESTAMP",
        "IPC_SIGNATURE_INVALID",
        "IPC_AUTH_MISSING",
        "ACCOUNT_UID_NOT_CONFIGURED",
        "UNKNOWN_403_REASON",
    ],
)
def test_transient_pre_mutation_403_is_not_cached_and_redelivery_succeeds(monkeypatch, desk_ipc, transient_code):
    calls = 0

    def _fail_then_succeed(path, payload, hdrs):
        nonlocal calls
        calls += 1
        if calls == 1:
            return 403, {"ok": False, "error": transient_code}
        return 200, {
            "ok": True,
            "code": "REJECTED",
            "card": {"header": {"title": {"tag": "plain_text", "content": "已放弃"}}, "elements": []},
        }

    desk_ipc.server.handler_fn = _fail_then_succeed
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    tok = f"tok_transient_{transient_code}"

    resp1 = adapter._on_card_action_trigger(_make_click(_valid_value(action="reject"), token=tok))
    assert resp1.card is None and resp1.toast is not None
    assert tok not in adapter._settled_desk_tokens
    assert tok not in adapter._inflight_desk_tokens

    resp2 = adapter._on_card_action_trigger(_make_click(_valid_value(action="reject"), token=tok))
    assert resp2.card is not None and resp2.card.data["header"]["title"]["content"] == "已放弃"
    assert len(desk_ipc.server.requests) == 2
    assert desk_ipc.server.requests[1]["sig_valid"] is True
    assert tok in adapter._settled_desk_tokens


def test_inflight_token_cap_rejects_overflow_without_evicting_active(monkeypatch, desk_ipc):
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    active_tokens = {f"tok_active_{i}" for i in range(MAX_INFLIGHT_DESK_TOKENS)}
    adapter._inflight_desk_tokens.update(active_tokens)

    resp_full = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_overflow"))
    assert resp_full.card is None
    assert resp_full.toast is not None and resp_full.toast.content == _DESK_TIMEOUT_NEUTRAL_TOAST
    assert len(desk_ipc.server.requests) == 0
    assert adapter._inflight_desk_tokens == active_tokens
    assert "tok_overflow" not in adapter._settled_desk_tokens

    # Once a slot frees up, the rejected token succeeds cleanly on retry.
    adapter._inflight_desk_tokens.remove("tok_active_0")
    resp_ok = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_overflow"))
    assert resp_ok.card is not None and len(desk_ipc.server.requests) == 1
    assert "tok_overflow" in adapter._settled_desk_tokens


class _WebhookBody:
    def __init__(self, raw: bytes) -> None:
        self._raw = raw

    async def readexactly(self, size: int) -> bytes:
        if len(self._raw) < size:
            raise asyncio.IncompleteReadError(self._raw, size)
        return self._raw[:size]


@pytest.mark.asyncio
async def test_webhook_desk_confirm_offloaded_off_event_loop_and_preserves_profile_context(monkeypatch, desk_ipc):
    from agent.secret_scope import reset_secret_scope, set_secret_scope

    for env_key in (
        "HERMES_DESK_CONFIRM_IPC_SOCK",
        "HERMES_DESK_MANUAL_CONFIRM_IPC_DIR",
        "HERMES_DESK_IPC_DIR",
        "HERMES_DESK_MANUAL_CONFIRM_IPC_KEY_FILE",
        "HERMES_DESK_CONFIRM_IPC_KEY_FILE",
    ):
        monkeypatch.delenv(env_key, raising=False)

    entered = threading.Event()
    release = threading.Event()

    def _gated(path, payload, hdrs):
        entered.set()
        release.wait(timeout=5.0)
        return 202, {
            "ok": True,
            "code": "CLAIMED_EXECUTING",
            "card": {"header": {"title": {"tag": "plain_text", "content": "执行中"}}, "elements": []},
        }

    desk_ipc.server.handler_fn = _gated
    adapter = _make_adapter(monkeypatch)
    adapter._loop = asyncio.get_running_loop()
    adapter._handle_card_action_event = AsyncMock()

    raw_body = json.dumps({
        "schema": "2.0",
        "header": {"event_type": "card.action.trigger"},
        "event": {
            "token": "tok_webhook_offload",
            "operator": {"open_id": OWNER_OPEN_ID},
            "context": {"open_chat_id": CHAT_ID, "open_message_id": MSG_ID},
            "action": {"tag": "button", "value": _valid_value()},
        },
    }).encode()
    request = SimpleNamespace(remote="127.0.0.1", content_length=None, headers={}, content=_WebhookBody(raw_body))

    # Bind profile secrets ONLY in ContextVar scope (not os.environ / config.extra)
    # to prove copy_context().run propagates profile scope across the worker hop.
    scope_token = set_secret_scope({
        "HERMES_DESK_CONFIRM_IPC_SOCK": str(desk_ipc.sock),
        "HERMES_DESK_CONFIRM_IPC_KEY_FILE": str(desk_ipc.key),
    })
    try:
        webhook_task = asyncio.create_task(adapter._handle_webhook_request(request))
        loop = asyncio.get_running_loop()
        deadline = time.monotonic() + 3.0
        while not entered.is_set() and time.monotonic() < deadline:
            await asyncio.sleep(0)
        assert entered.is_set(), "UDS handler did not start on worker thread"
        assert not webhook_task.done()

        # Prove another coroutine on the SAME webhook event loop makes real progress
        # while the synchronous Desk UDS call is actively blocked in flight.
        progress_done = asyncio.Event()
        progress_steps: list[int] = []

        async def _peer_coroutine() -> None:
            for step in range(5):
                progress_steps.append(step)
                await asyncio.sleep(0)
            progress_done.set()

        peer_task = loop.create_task(_peer_coroutine())
        await asyncio.wait_for(progress_done.wait(), timeout=2.0)
        await peer_task
        assert progress_steps == [0, 1, 2, 3, 4]
        assert not webhook_task.done()

        release.set()
        web_resp = await asyncio.wait_for(webhook_task, timeout=3.0)

        assert web_resp.status == 200
        body = json.loads(web_resp.body)
        assert body["card"]["type"] == "raw"
        assert body["card"]["data"]["header"]["title"]["content"] == "执行中"
        assert len(desk_ipc.server.requests) == 1
        adapter._handle_card_action_event.assert_not_called()
    finally:
        release.set()
        reset_secret_scope(scope_token)
        adapter._shutdown_desk_confirm_executor()


@pytest.mark.asyncio
async def test_webhook_executor_bounds_admission_5_concurrent_1s_requests(monkeypatch, desk_ipc):
    """5 concurrent 1s webhook requests: 4 run in parallel within 1.5s; 5th fails fast with retryable toast."""
    cancel_wait = threading.Event()

    def _slow_handler(path, payload, hdrs):
        cancel_wait.wait(timeout=1.0)
        return 202, {
            "ok": True,
            "code": "CLAIMED_EXECUTING",
            "card": {"header": {"title": {"tag": "plain_text", "content": "执行中"}}, "elements": []},
        }

    desk_ipc.server.handler_fn = _slow_handler
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    adapter._loop = asyncio.get_running_loop()
    adapter._handle_card_action_event = AsyncMock()

    def _make_req(tok: str) -> SimpleNamespace:
        raw = json.dumps({
            "schema": "2.0",
            "header": {"event_type": "card.action.trigger"},
            "event": {
                "token": tok,
                "operator": {"open_id": OWNER_OPEN_ID},
                "context": {"open_chat_id": CHAT_ID, "open_message_id": MSG_ID},
                "action": {"tag": "button", "value": _valid_value()},
            },
        }).encode()
        return SimpleNamespace(remote="127.0.0.1", content_length=None, headers={}, content=_WebhookBody(raw))

    async def _timed_call(tok: str) -> tuple[str, float, dict]:
        t0 = time.monotonic()
        resp = await adapter._handle_webhook_request(_make_req(tok))
        return tok, time.monotonic() - t0, json.loads(resp.body)

    try:
        results = await asyncio.gather(*(_timed_call(f"tok_wh_burst_{i}") for i in range(5)))
        succeeded = [(tok, dt, body) for tok, dt, body in results if "card" in body]
        rejected = [(tok, dt, body) for tok, dt, body in results if "card" not in body]

        assert len(succeeded) == 4
        assert len(rejected) == 1
        for _tok, dt, body in succeeded:
            assert dt < 1.5, f"admitted webhook request breached 1.5s budget: {dt:.3f}s"
            assert body["card"]["data"]["header"]["title"]["content"] == "执行中"

        rej_tok, rej_dt, rej_body = rejected[0]
        assert rej_dt < 0.5, f"5th webhook request queued instead of failing fast: {rej_dt:.3f}s"
        assert rej_body["toast"]["content"] == _DESK_TIMEOUT_NEUTRAL_TOAST
        assert rej_tok not in adapter._settled_desk_tokens
        assert len(desk_ipc.server.requests) == 4

        # Retrying the rejected 5th request with the same token now succeeds cleanly.
        desk_ipc.server.handler_fn = desk_ipc.server._default_handler
        retry_resp = await adapter._handle_webhook_request(_make_req(rej_tok))
        retry_body = json.loads(retry_resp.body)
        assert retry_body["card"]["data"]["header"]["title"]["content"] == "执行中"
        assert rej_tok in adapter._settled_desk_tokens
        adapter._handle_card_action_event.assert_not_called()
    finally:
        cancel_wait.set()
        adapter._shutdown_desk_confirm_executor()


@pytest.mark.asyncio
async def test_webhook_ingress_deadline_propagated_across_worker_boundary(monkeypatch, desk_ipc):
    """Pre-UDS delay + UDS delay exceeding webhook ingress budget must abort using ingress deadline."""
    stop_wait = threading.Event()

    def _delayed_uds(path, payload, hdrs):
        stop_wait.wait(timeout=0.30)
        return 200, {
            "ok": True,
            "code": "ALREADY_SETTLED",
            "card": {"header": {"title": {"tag": "plain_text", "content": "已处理"}}, "elements": []},
        }

    desk_ipc.server.handler_fn = _delayed_uds
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    adapter._desk_confirm_timeout = 0.40
    adapter._loop = asyncio.get_running_loop()

    real_webhook_card = adapter._on_webhook_card_action

    def _delayed_worker_entry(payload):
        # Simulate worker scheduling / pre-UDS work consuming 0.25s of the 0.40s budget.
        # UDS alone takes 0.30s (< 0.40s), so only ingress-deadline propagation aborts at ~0.40s.
        stop_wait.wait(timeout=0.25)
        return real_webhook_card(payload)

    monkeypatch.setattr(adapter, "_on_webhook_card_action", _delayed_worker_entry)

    raw_body = json.dumps({
        "schema": "2.0",
        "header": {"event_type": "card.action.trigger"},
        "event": {
            "token": "tok_ingress_dl",
            "operator": {"open_id": OWNER_OPEN_ID},
            "context": {"open_chat_id": CHAT_ID, "open_message_id": MSG_ID},
            "action": {"tag": "button", "value": _valid_value()},
        },
    }).encode()
    req = SimpleNamespace(remote="127.0.0.1", content_length=None, headers={}, content=_WebhookBody(raw_body))

    try:
        t0 = time.monotonic()
        web_resp = await adapter._handle_webhook_request(req)
        elapsed = time.monotonic() - t0
        body = json.loads(web_resp.body)
        assert elapsed < 0.52, f"ingress deadline was not enforced across worker boundary ({elapsed:.3f}s)"
        assert "card" not in body
        assert body["toast"]["content"] == _DESK_TIMEOUT_NEUTRAL_TOAST
        assert "tok_ingress_dl" not in adapter._settled_desk_tokens
    finally:
        stop_wait.set()
        adapter._shutdown_desk_confirm_executor()


def _run_raw_uds_sequence(responses: list[bytes]):
    """Context manager yielding (sock_path, key_file, hits_counter) serving raw HTTP byte payloads in order."""
    import contextlib

    @contextlib.contextmanager
    def _ctx():
        with tempfile.TemporaryDirectory(prefix="dk_raw_") as raw_dir:
            base = Path(raw_dir)
            key_file = base / "confirm_ipc.key"
            key_file.write_bytes(TEST_SECRET + b"\n")
            os.chmod(key_file, 0o600)
            sock_path = base / "confirm.sock"
            stop_event = threading.Event()
            state = {"hits": 0}

            srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            srv.bind(str(sock_path))
            srv.listen(4)
            srv.settimeout(0.1)

            def _serve() -> None:
                while not stop_event.is_set():
                    try:
                        conn, _ = srv.accept()
                    except TimeoutError:
                        continue
                    except OSError:
                        break
                    with conn:
                        conn.settimeout(1.0)
                        try:
                            _drain_http_request(conn)
                        except OSError:
                            continue
                        idx = min(state["hits"], len(responses) - 1)
                        state["hits"] += 1
                        try:
                            conn.sendall(responses[idx])
                        except OSError:
                            pass

            thread = threading.Thread(target=_serve, daemon=True)
            thread.start()
            try:
                yield sock_path, key_file, state
            finally:
                stop_event.set()
                srv.close()
                thread.join(timeout=2.0)

    return _ctx()


def test_premature_eof_on_content_length_410_is_retryable_and_retry_returns_full_card(monkeypatch):
    """Truncated Content-Length 410 must NOT settle toast-only; same-token retry returns full expired card."""
    full_body = json.dumps({
        "ok": False,
        "code": "CONFIRMATION_EXPIRED",
        "card": {"header": {"title": {"tag": "plain_text", "content": "确认卡已过期"}}, "elements": []},
    }, ensure_ascii=False).encode()
    truncated_410 = (
        b"HTTP/1.1 410 Gone\r\n"
        b"Content-Type: application/json\r\n"
        b"Content-Length: 200\r\n"
        b"Connection: close\r\n\r\n"
        + full_body[:20]
    )
    complete_410 = (
        b"HTTP/1.1 410 Gone\r\n"
        b"Content-Type: application/json\r\n"
        + f"Content-Length: {len(full_body)}\r\n".encode()
        + b"Connection: close\r\n\r\n"
        + full_body
    )

    with _run_raw_uds_sequence([truncated_410, complete_410]) as (sock_path, key_file, state):
        adapter = _make_adapter(
            monkeypatch,
            extra={"desk_confirm_ipc_sock": str(sock_path), "desk_confirm_ipc_key_file": str(key_file)},
        )
        # Attempt 1: premature EOF after 20/200 bytes -> retryable transport failure, NOT cached.
        resp1 = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_trunc_410"))
        assert resp1.card is None
        assert resp1.toast is not None and resp1.toast.content == _DESK_TIMEOUT_NEUTRAL_TOAST
        assert "tok_trunc_410" not in adapter._settled_desk_tokens
        assert "tok_trunc_410" not in adapter._inflight_desk_tokens

        # Attempt 2 (same token): complete 410 -> authoritative expired card settled & returned.
        resp2 = adapter._on_card_action_trigger(_make_click(_valid_value(), token="tok_trunc_410"))
        assert state["hits"] == 2
        assert resp2.card is not None
        assert resp2.card.data["header"]["title"]["content"] == "确认卡已过期"
        assert resp2.toast is not None and "已过期" in resp2.toast.content
        assert "tok_trunc_410" in adapter._settled_desk_tokens


@pytest.mark.parametrize(
    ("case_name", "bad_raw_response"),
    [
        (
            "malformed_content_length",
            b"HTTP/1.1 410 Gone\r\nContent-Type: application/json\r\nContent-Length: abc\r\nConnection: close\r\n\r\n{}",
        ),
        (
            "conflicting_content_length",
            b"HTTP/1.1 410 Gone\r\nContent-Length: 10\r\nContent-Length: 20\r\nConnection: close\r\n\r\n0123456789",
        ),
        (
            "oversized_content_length",
            b"HTTP/1.1 410 Gone\r\nContent-Length: 256\r\nConnection: close\r\n\r\n" + (b"x" * 256),
        ),
        (
            "conflicting_te_and_cl",
            b"HTTP/1.1 410 Gone\r\nTransfer-Encoding: chunked\r\nContent-Length: 2\r\nConnection: close\r\n\r\n2\r\n{}\r\n0\r\n\r\n",
        ),
        (
            "incomplete_chunked",
            b'HTTP/1.1 410 Gone\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n14\r\n{"ok":false,"code":"\r\n',
        ),
        (
            "oversized_chunked",
            b"HTTP/1.1 410 Gone\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\nc9\r\n"
            + (b"a" * 201)
            + b"\r\n0\r\n\r\n",
        ),
        (
            "oversized_eof_delimited",
            b"HTTP/1.1 410 Gone\r\nConnection: close\r\n\r\n" + (b"z" * 201),
        ),
        (
            "truncated_json_eof_delimited",
            b'HTTP/1.1 410 Gone\r\nConnection: close\r\n\r\n{"ok":false,"code":"CONFIRMATION_',
        ),
    ],
)
def test_malformed_chunked_and_oversized_http_responses_are_retryable(monkeypatch, case_name, bad_raw_response):
    import plugins.platforms.feishu.adapter_desk_confirm as desk_mod

    monkeypatch.setattr(desk_mod, "_DESK_MAX_RESPONSE_BYTES", 200)
    valid_body = json.dumps({
        "ok": False,
        "code": "CONFIRMATION_EXPIRED",
        "card": {"header": {"title": {"tag": "plain_text", "content": "已过期卡片"}}, "elements": []},
    }, ensure_ascii=False).encode()
    assert len(valid_body) <= 200
    # Serve recovery response using valid chunked encoding to verify valid chunked also works end-to-end.
    valid_chunked = (
        b"HTTP/1.1 410 Gone\r\n"
        b"Content-Type: application/json\r\n"
        b"Transfer-Encoding: chunked\r\n"
        b"Connection: close\r\n\r\n"
        + f"{len(valid_body):x}\r\n".encode()
        + valid_body
        + b"\r\n0\r\n\r\n"
    )

    with _run_raw_uds_sequence([bad_raw_response, valid_chunked]) as (sock_path, key_file, state):
        adapter = _make_adapter(
            monkeypatch,
            extra={"desk_confirm_ipc_sock": str(sock_path), "desk_confirm_ipc_key_file": str(key_file)},
        )
        tok = f"tok_bad_{case_name}"
        resp1 = adapter._on_card_action_trigger(_make_click(_valid_value(), token=tok))
        assert resp1.card is None
        assert resp1.toast is not None and resp1.toast.content == _DESK_TIMEOUT_NEUTRAL_TOAST
        assert tok not in adapter._settled_desk_tokens
        assert tok not in adapter._inflight_desk_tokens

        resp2 = adapter._on_card_action_trigger(_make_click(_valid_value(), token=tok))
        assert state["hits"] == 2
        assert resp2.card is not None
        assert resp2.card.data["header"]["title"]["content"] == "已过期卡片"
        assert tok in adapter._settled_desk_tokens


@pytest.mark.asyncio
async def test_webhook_card_action_routes_desk_confirm_inline(monkeypatch, desk_ipc):
    adapter = _make_adapter(
        monkeypatch,
        extra={"desk_confirm_ipc_sock": str(desk_ipc.sock), "desk_confirm_ipc_key_file": str(desk_ipc.key)},
    )
    adapter._loop = asyncio.get_running_loop()
    adapter._handle_card_action_event = AsyncMock()

    body = adapter._on_webhook_card_action({
        "schema": "2.0",
        "header": {"event_type": "card.action.trigger"},
        "event": {
            "token": "tok_webhook_1",
            "operator": {"open_id": OWNER_OPEN_ID},
            "context": {"open_chat_id": CHAT_ID, "open_message_id": MSG_ID},
            "action": {"tag": "button", "value": _valid_value()},
        },
    })
    assert body["card"]["type"] == "raw"
    assert body["card"]["data"]["header"]["title"]["content"] == "执行中"
    adapter._handle_card_action_event.assert_not_called()
