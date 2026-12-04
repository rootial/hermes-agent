"""Terminal fail-closed Feishu card callback adapter for hermes-desk manual confirm IPC."""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import re
import stat
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, NamedTuple, Optional

import httpx

from gateway.platforms._shared import get_scoped_secret as _get_scoped_secret

from .cards import validate_card_action

logger = logging.getLogger(__name__)

_DESK_CONFIRM_ID_RE = re.compile(r"\A[A-Za-z0-9_-]{1,128}\Z")
_DESK_CONFIRM_TIMEOUT_SECONDS = 1.5
_DESK_SETTLED_TOKENS_MAX = 512
_DESK_SUCCESS_STATUS_CODES = frozenset({200, 202})
_DESK_SETTLE_STATUS_CODES = frozenset({200, 202, 403, 404, 409, 410})
_DESK_TOAST_TYPES = frozenset({"info", "success", "warning", "error"})
_DESK_UNAUTHORIZED_TOAST = "[拒绝] 无权限操作此确认卡"
_DESK_TIMEOUT_NEUTRAL_TOAST = "确认请求处理超时，结果待核实，请稍候查看卡片更新或再次点击查询最新状态"
_DESK_INFLIGHT_TOAST = "确认请求正在处理中，请稍候查看卡片更新"
_DESK_BAD_VERSION_TOAST = "确认卡协议版本不受支持，请使用最新卡片"
_DESK_BAD_PAYLOAD_TOAST = "确认卡参数无效，请使用最新卡片"
_DESK_UNCONFIGURED_TOAST = "确认服务未启用或 IPC 配置未就绪"
# Env names aligned with hermes-desk config.py + explicit socket overrides.
_DESK_IPC_SOCK_ENV_KEYS = ("HERMES_DESK_CONFIRM_IPC_SOCK",)
_DESK_IPC_DIR_ENV_KEYS = ("HERMES_DESK_MANUAL_CONFIRM_IPC_DIR", "HERMES_DESK_IPC_DIR")
_DESK_IPC_KEY_ENV_KEYS = ("HERMES_DESK_MANUAL_CONFIRM_IPC_KEY_FILE", "HERMES_DESK_CONFIRM_IPC_KEY_FILE")

_DESK_ERROR_TOASTS: dict[str, str] = {
    "OWNER_OPEN_ID_MISMATCH": _DESK_UNAUTHORIZED_TOAST, "CHAT_ID_MISMATCH": "[拒绝] 当前会话无权限操作此确认卡",
    "CARD_MESSAGE_ID_MISMATCH": "[拒绝] 卡片消息标识不匹配", "ACCOUNT_UID_MISMATCH": "[拒绝] 账户标识不匹配",
    "ACCOUNT_UID_NOT_CONFIGURED": "[拒绝] Desk 账户未配置", "NON_MANUAL_CONFIRMATION_FORBIDDEN": "[拒绝] 非手动确认单禁止此操作",
    "ENTRY_MODE_WITHDRAWN": "[拒绝] 当前已关闭手动确认开仓模式", "MISSING_IPC_SIGNATURE_HEADERS": "[拒绝] 内部鉴权失败",
    "INVALID_IPC_TIMESTAMP": "[拒绝] 内部鉴权时间戳异常", "IPC_TIMESTAMP_OUT_OF_WINDOW": "[拒绝] 内部鉴权已超时，请重试",
    "INVALID_IPC_SIGNATURE": "[拒绝] 内部鉴权失败", "CONFIRMATION_NOT_FOUND": "未找到对应的确认单",
    "PROPOSAL_NOT_FOUND": "未找到对应的开仓提案", "PLAN_VERSION_MISMATCH": "确认卡版本已过期，请以最新卡片为准",
    "PLAN_STATE_CONFLICT": "计划状态已变更，当前无法操作", "CONFIRMATION_STATE_CONFLICT": "确认单状态已变更，请刷新查看最新状态",
    "CONFIRMATION_NOT_PENDING": "确认单已处理，当前不可重复操作", "CARD_DELIVERY_FAILED": "确认卡投递失败，该确认单已失效",
    "CARD_MESSAGE_ID_CONFLICT": "确认卡消息标识冲突", "PROPOSAL_NOT_ELIGIBLE": "开仓提案当前不满足执行条件",
    "INTENT_ALREADY_EXISTS": "该提案已创建执行单，请勿重复操作", "CONFIRMATION_EXPIRED": "确认卡已过期（0秒宽限）",
}
_DESK_STATUS_FALLBACK_TOASTS: dict[int, str] = {
    403: _DESK_UNAUTHORIZED_TOAST, 404: "确认单不存在或已失效",
    409: "确认单状态已变更，请查看最新卡片", 410: "确认卡已过期（0秒宽限）",
}


class _DeskIpcConfigError(Exception):
    pass

class _DeskConfirmRequest(NamedTuple):
    confirm_id: str
    action: str
    plan_version: int
    operator_open_id: str
    chat_id: str
    feishu_message_id: str
    token: str


def _parse_desk_confirm_request(event: Any, action_value: dict[str, Any]) -> tuple[Optional[_DeskConfirmRequest], Optional[str]]:
    if action_value.get("desk_confirm") != "v1":
        return None, _DESK_BAD_VERSION_TOAST
    cid, action, raw_pv = action_value.get("confirm_id"), action_value.get("action"), action_value.get("plan_version")
    pv: Optional[int] = None
    if isinstance(raw_pv, int) and not isinstance(raw_pv, bool) and raw_pv >= 1:
        pv = raw_pv
    elif isinstance(raw_pv, str) and (t := raw_pv.strip()).isascii() and t.isdigit() and (v := int(t)) >= 1:
        pv = v
    if not isinstance(cid, str) or not _DESK_CONFIRM_ID_RE.match(cid) or action not in {"approve", "reject"} or pv is None:
        return None, _DESK_BAD_PAYLOAD_TOAST
    op, ctx = getattr(event, "operator", None), getattr(event, "context", None)
    open_id, chat_id = str(getattr(op, "open_id", "") or "").strip(), str(getattr(ctx, "open_chat_id", "") or "").strip()
    msg_id, token = str(getattr(ctx, "open_message_id", "") or "").strip(), str(getattr(event, "token", "") or "").strip()
    if any(not v or len(v) > 128 for v in (open_id, chat_id, msg_id)):
        return None, _DESK_BAD_PAYLOAD_TOAST
    return _DeskConfirmRequest(cid, str(action), pv, open_id, chat_id, msg_id, token), None


def _resolve_desk_ipc_paths(extra: dict[str, Any]) -> tuple[Optional[Path], Optional[Path]]:
    def _env(names: tuple[str, ...]) -> str:
        return next((v for n in names if (v := str(_get_scoped_secret(n, "") or "").strip())), "")
    sock_candidates = (
        (str(extra.get("desk_confirm_ipc_sock") or "").strip(), False), (str(extra.get("desk_confirm_ipc_dir") or "").strip(), True),
        (_env(_DESK_IPC_SOCK_ENV_KEYS), False), (_env(_DESK_IPC_DIR_ENV_KEYS), True),
    )
    sock_path = next((Path(r).expanduser() / "confirm.sock" if d else Path(r).expanduser() for r, d in sock_candidates if r), None)
    key_raw = str(extra.get("desk_confirm_ipc_key_file") or "").strip() or _env(_DESK_IPC_KEY_ENV_KEYS)
    return sock_path, (Path(key_raw).expanduser() if key_raw else None)


def _load_desk_hmac_secret(key_path: Path) -> bytes:
    resolved = key_path.expanduser()
    try:
        st = os.lstat(resolved)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            raise _DeskIpcConfigError("key_not_regular_file")
        if (stat.S_IMODE(st.st_mode) & 0o007) != 0:
            raise _DeskIpcConfigError("key_world_accessible")
        raw = resolved.read_bytes().strip()
    except OSError as exc:
        raise _DeskIpcConfigError(f"key_io_failed:{type(exc).__name__}") from None
    if len(raw) < 16:
        raise _DeskIpcConfigError("key_too_short")
    return raw


def _compute_desk_ipc_signature(secret: bytes, *, method: str, path: str, timestamp: str, raw_body: bytes) -> str:
    canonical = f"{method.upper()}\n{path}\n{timestamp}\n{hashlib.sha256(raw_body).hexdigest()}".encode()
    return hmac.new(secret, canonical, hashlib.sha256).hexdigest()


def _extract_optional_toast(body: dict[str, Any]) -> tuple[Optional[str], str]:
    raw = body.get("toast")
    if isinstance(raw, dict):
        ttype = str(raw.get("type") or "info").strip().lower()
        return (str(raw.get("content") or "").strip() or None), (ttype if ttype in _DESK_TOAST_TYPES else "info")
    return (raw.strip(), "info") if isinstance(raw, str) and raw.strip() else (None, "info")


def _resolve_error_toast(status_code: int, body: dict[str, Any]) -> str:
    code = str(body.get("error") or body.get("code") or "").strip()
    return _DESK_ERROR_TOASTS.get(code) or _DESK_ERROR_TOASTS.get(code.split(":", 1)[0]) or _DESK_STATUS_FALLBACK_TOASTS.get(status_code, _DESK_TIMEOUT_NEUTRAL_TOAST)


class FeishuDeskConfirmMixin:
    """Synchronous UDS IPC card-callback handler for hermes-desk confirmation cards."""

    _desk_confirm_timeout: float = _DESK_CONFIRM_TIMEOUT_SECONDS

    def _init_desk_confirm_state(self) -> None:
        self._desk_confirm_lock = threading.Lock()
        self._inflight_desk_tokens: set[str] = set()
        self._settled_desk_tokens: OrderedDict[str, Any] = OrderedDict()

    def _desk_card_response(self, *, card_data: Optional[dict[str, Any]] = None, toast_text: Optional[str] = None, toast_type: str = "warning") -> Any:
        if card_data is None and toast_text is not None and toast_type == "warning":
            return self._card_toast(toast_text)
        response = self._card_response(card_data)
        if response is not None and toast_text is not None:
            from plugins.platforms.feishu import adapter as feishu_adapter
            if (toast_cls := getattr(feishu_adapter, "CallBackToast", None)) is not None:
                response.toast = toast_cls()
                response.toast.type, response.toast.content = toast_type, toast_text
        return response

    def _post_desk_confirm_ipc(self, req: _DeskConfirmRequest, *, sock_path: Path, secret: bytes) -> tuple[int, Optional[dict[str, Any]]]:
        try:
            st = os.lstat(sock_path)
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISSOCK(st.st_mode):
                raise _DeskIpcConfigError("socket_not_unix_socket")
        except FileNotFoundError:
            pass  # Let httpx surface ConnectError as retryable transient failure.
        path = f"/internal/confirm/{req.confirm_id}/feishu-callback"
        raw_body = json.dumps({"action": req.action, "plan_version": req.plan_version, "operator_open_id": req.operator_open_id, "chat_id": req.chat_id, "feishu_message_id": req.feishu_message_id}, ensure_ascii=False, separators=(",", ":")).encode()
        ts = f"{time.time():.3f}"
        sig = _compute_desk_ipc_signature(secret, method="POST", path=path, timestamp=ts, raw_body=raw_body)
        t = max(0.05, float(self._desk_confirm_timeout))
        timeout = httpx.Timeout(t, connect=min(0.3, t), write=min(0.2, t), read=t, pool=min(0.2, t))
        headers = {"Content-Type": "application/json", "X-Desk-Confirm-Timestamp": ts, "X-Desk-Confirm-Signature": sig}
        with httpx.Client(transport=httpx.HTTPTransport(uds=str(sock_path)), timeout=timeout, trust_env=False) as client:
            resp = client.post(f"http://hermes-desk.local{path}", content=raw_body, headers=headers)
        try:
            parsed = resp.json()
        except ValueError:
            parsed = None
        return resp.status_code, (parsed if isinstance(parsed, dict) else None)

    def _interpret_desk_ipc_result(self, status_code: int, body: Optional[dict[str, Any]]) -> tuple[Any, bool]:
        if status_code in _DESK_SUCCESS_STATUS_CODES:
            if body is None:
                return self._card_toast(_DESK_TIMEOUT_NEUTRAL_TOAST), False
            card = body.get("card") if isinstance(body.get("card"), dict) else None
            toast_text, toast_type = _extract_optional_toast(body)
            return self._desk_card_response(card_data=card, toast_text=toast_text or (None if card else "确认操作已受理"), toast_type=toast_type), True
        if status_code in _DESK_SETTLE_STATUS_CODES:
            parsed = body or {}
            card = parsed.get("card") if isinstance(parsed.get("card"), dict) else None
            return self._desk_card_response(card_data=card, toast_text=_resolve_error_toast(status_code, parsed), toast_type="warning"), True
        return self._card_toast(_DESK_TIMEOUT_NEUTRAL_TOAST), False

    def _acquire_desk_token(self, token: str) -> tuple[bool, Any]:
        if not token:
            return True, None
        with self._desk_confirm_lock:
            if token in self._settled_desk_tokens:
                self._settled_desk_tokens.move_to_end(token)
                return False, self._settled_desk_tokens[token]
            if token in self._inflight_desk_tokens:
                return False, self._desk_card_response(toast_text=_DESK_INFLIGHT_TOAST, toast_type="info")
            self._inflight_desk_tokens.add(token)
        return True, None

    def _release_desk_token(self, token: str, *, settled_response: Any = None) -> None:
        if not token:
            return
        with self._desk_confirm_lock:
            self._inflight_desk_tokens.discard(token)
            if settled_response is not None:
                self._settled_desk_tokens[token] = settled_response
                self._settled_desk_tokens.move_to_end(token)
                while len(self._settled_desk_tokens) > _DESK_SETTLED_TOKENS_MAX:
                    self._settled_desk_tokens.popitem(last=False)

    def _handle_desk_confirm_card_action(self, *, event: Any, action_value: dict[str, Any], loop: Any) -> Any:
        """Terminal fail-closed handler for all ``desk_confirm`` card clicks."""
        del loop  # Synchronous UDS IPC; never schedules onto the gateway/LLM event loop.
        try:
            return self._handle_desk_confirm_card_action_inner(event=event, action_value=action_value)
        except Exception:
            logger.exception("[Feishu] Unexpected desk confirm callback error")
            return self._card_toast(_DESK_TIMEOUT_NEUTRAL_TOAST)

    def _handle_desk_confirm_card_action_inner(self, *, event: Any, action_value: dict[str, Any]) -> Any:
        if not hasattr(self, "_desk_confirm_lock"):
            self._init_desk_confirm_state()
        chat_id = str(getattr(getattr(event, "context", None), "open_chat_id", "") or "").strip()
        raw_cid = action_value.get("confirm_id")
        ident = raw_cid if isinstance(raw_cid, str) and _DESK_CONFIRM_ID_RE.match(raw_cid) else "invalid"
        if validate_card_action(self, event=event, state={"chat_id": chat_id}, label="desk confirm", ident=ident) is None:
            return self._card_toast(_DESK_UNAUTHORIZED_TOAST)
        req, err_toast = _parse_desk_confirm_request(event, action_value)
        if req is None:
            logger.warning("[Feishu] Invalid desk confirm payload for confirm_id=%s", ident)
            return self._card_toast(err_toast or _DESK_BAD_PAYLOAD_TOAST)
        sock_path, key_path = _resolve_desk_ipc_paths(getattr(getattr(self, "config", None), "extra", None) or {})
        if sock_path is None or key_path is None:
            logger.warning("[Feishu] Desk confirm IPC unconfigured for confirm_id=%s", req.confirm_id)
            return self._card_toast(_DESK_UNCONFIGURED_TOAST)
        try:
            secret = _load_desk_hmac_secret(key_path)
        except _DeskIpcConfigError as exc:
            logger.warning("[Feishu] Desk confirm IPC key error (%s) for confirm_id=%s", exc, req.confirm_id)
            return self._card_toast(_DESK_UNCONFIGURED_TOAST)
        acquired, cached = self._acquire_desk_token(req.token)
        if not acquired:
            return cached
        settled: Any = None
        try:
            status_code, body = self._post_desk_confirm_ipc(req, sock_path=sock_path, secret=secret)
            response, should_settle = self._interpret_desk_ipc_result(status_code, body)
            if status_code not in _DESK_SUCCESS_STATUS_CODES:
                code = str((body or {}).get("error") or (body or {}).get("code") or "unknown")
                logger.warning("[Feishu] Desk confirm IPC HTTP %s (code=%s) for confirm_id=%s", status_code, code, req.confirm_id)
            settled = response if should_settle else None
            return response
        except _DeskIpcConfigError as exc:
            logger.warning("[Feishu] Desk confirm IPC socket error (%s) for confirm_id=%s", exc, req.confirm_id)
            return self._card_toast(_DESK_UNCONFIGURED_TOAST)
        except (httpx.HTTPError, OSError) as exc:
            logger.warning("[Feishu] Desk confirm IPC transport error (%s) for confirm_id=%s", type(exc).__name__, req.confirm_id)
            return self._card_toast(_DESK_TIMEOUT_NEUTRAL_TOAST)
        finally:
            self._release_desk_token(req.token, settled_response=settled)
