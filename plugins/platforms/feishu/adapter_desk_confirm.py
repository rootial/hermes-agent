"""Terminal fail-closed Feishu card callback adapter for hermes-desk manual confirm IPC."""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import http.client
import logging
import re
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, NamedTuple, Optional

from gateway.platforms._shared import get_scoped_secret as _get_scoped_secret

from .cards import (
    DeskIpcConfigError,
    load_desk_hmac_secret,
    post_desk_confirm_uds,
    validate_card_action,
)

logger = logging.getLogger(__name__)

_DESK_CONFIRM_ID_RE = re.compile(r"\A[A-Za-z0-9_-]{1,128}\Z")
_DESK_CONFIRM_TIMEOUT_SECONDS = 1.5
_DESK_SETTLED_TOKENS_MAX = 512
MAX_INFLIGHT_DESK_TOKENS = 64
_DESK_MAX_RESPONSE_BYTES = 1_048_576
_DESK_WEBHOOK_EXECUTOR_WORKERS = 4
_DESK_SUCCESS_STATUS_CODES = frozenset({200, 202})
_DESK_ALWAYS_SETTLE_ERROR_STATUSES = frozenset({404, 409, 410})
_DESK_SETTLE_403_CODES = frozenset({
    "OWNER_OPEN_ID_MISMATCH",
    "CHAT_ID_MISMATCH",
    "ACCOUNT_UID_MISMATCH",
    "CARD_MESSAGE_ID_MISMATCH",
    "NON_MANUAL_CONFIRMATION_FORBIDDEN",
    "ENTRY_MODE_WITHDRAWN",
    "MANUAL_TRACK_FEISHU_CALLBACK_REQUIRED",
    "CONFIRMATION_ACCESS_DENIED",
})
_DESK_INGRESS_DEADLINE: contextvars.ContextVar[Optional[float]] = contextvars.ContextVar(
    "desk_confirm_ingress_deadline", default=None,
)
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
    "OWNER_OPEN_ID_MISMATCH": _DESK_UNAUTHORIZED_TOAST,
    "CHAT_ID_MISMATCH": "[拒绝] 当前会话无权限操作此确认卡",
    "CARD_MESSAGE_ID_MISMATCH": "[拒绝] 卡片消息标识不匹配",
    "ACCOUNT_UID_MISMATCH": "[拒绝] 账户标识不匹配",
    "ACCOUNT_UID_NOT_CONFIGURED": "[拒绝] Desk 账户未配置",
    "NON_MANUAL_CONFIRMATION_FORBIDDEN": "[拒绝] 非手动确认单禁止此操作",
    "MANUAL_TRACK_FEISHU_CALLBACK_REQUIRED": "[拒绝] 非手动确认单禁止此操作",
    "CONFIRMATION_ACCESS_DENIED": _DESK_UNAUTHORIZED_TOAST,
    "ENTRY_MODE_WITHDRAWN": "[拒绝] 当前已关闭手动确认开仓模式",
    "MISSING_IPC_SIGNATURE_HEADERS": "[拒绝] 内部鉴权失败",
    "IPC_AUTH_MISSING": "[拒绝] 内部鉴权失败",
    "INVALID_IPC_TIMESTAMP": "[拒绝] 内部鉴权时间戳异常",
    "IPC_TIMESTAMP_OUT_OF_WINDOW": "[拒绝] 内部鉴权已超时，请重试",
    "INVALID_IPC_SIGNATURE": "[拒绝] 内部鉴权失败",
    "IPC_SIGNATURE_INVALID": "[拒绝] 内部鉴权失败",
    "CONFIRMATION_NOT_FOUND": "未找到对应的确认单",
    "PROPOSAL_NOT_FOUND": "未找到对应的开仓提案",
    "PLAN_VERSION_MISMATCH": "确认卡版本已过期，请以最新卡片为准",
    "PLAN_STATE_CONFLICT": "计划状态已变更，当前无法操作",
    "CONFIRMATION_STATE_CONFLICT": "确认单状态已变更，请刷新查看最新状态",
    "CONFIRMATION_NOT_PENDING": "确认单已处理，当前不可重复操作",
    "CARD_DELIVERY_FAILED": "确认卡投递失败，该确认单已失效",
    "CARD_MESSAGE_ID_CONFLICT": "确认卡消息标识冲突",
    "PROPOSAL_NOT_ELIGIBLE": "开仓提案当前不满足执行条件",
    "INTENT_ALREADY_EXISTS": "该提案已创建执行单，请勿重复操作",
    "CONFIRMATION_EXPIRED": "确认卡已过期（0秒宽限）",
}
_DESK_STATUS_FALLBACK_TOASTS: dict[int, str] = {
    403: _DESK_UNAUTHORIZED_TOAST,
    404: "确认单不存在或已失效",
    409: "确认单状态已变更，请查看最新卡片",
    410: "确认卡已过期（0秒宽限）",
}


class _DeskConfirmRequest(NamedTuple):
    confirm_id: str
    action: str
    plan_version: int
    operator_open_id: str
    chat_id: str
    feishu_message_id: str
    token: str


def _parse_desk_confirm_request(
    event: Any, action_value: dict[str, Any],
) -> tuple[Optional[_DeskConfirmRequest], Optional[str]]:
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
    open_id = str(getattr(op, "open_id", "") or "").strip()
    chat_id = str(getattr(ctx, "open_chat_id", "") or "").strip()
    msg_id = str(getattr(ctx, "open_message_id", "") or "").strip()
    token = str(getattr(event, "token", "") or "").strip()
    if any(not v or len(v) > 128 for v in (open_id, chat_id, msg_id)):
        return None, _DESK_BAD_PAYLOAD_TOAST
    return _DeskConfirmRequest(cid, str(action), pv, open_id, chat_id, msg_id, token), None


def _resolve_desk_ipc_paths(extra: dict[str, Any]) -> tuple[Optional[Path], Optional[Path]]:
    def _env(names: tuple[str, ...]) -> str:
        return next((v for n in names if (v := str(_get_scoped_secret(n, "") or "").strip())), "")
    sock_candidates = (
        (str(extra.get("desk_confirm_ipc_sock") or "").strip(), False),
        (str(extra.get("desk_confirm_ipc_dir") or "").strip(), True),
        (_env(_DESK_IPC_SOCK_ENV_KEYS), False),
        (_env(_DESK_IPC_DIR_ENV_KEYS), True),
    )
    sock_path = next(
        (Path(r).expanduser() / "confirm.sock" if d else Path(r).expanduser() for r, d in sock_candidates if r),
        None,
    )
    key_raw = str(extra.get("desk_confirm_ipc_key_file") or "").strip() or _env(_DESK_IPC_KEY_ENV_KEYS)
    return sock_path, (Path(key_raw).expanduser() if key_raw else None)


def _extract_optional_toast(body: dict[str, Any]) -> tuple[Optional[str], str]:
    raw = body.get("toast")
    if isinstance(raw, dict):
        ttype = str(raw.get("type") or "info").strip().lower()
        return (str(raw.get("content") or "").strip() or None), (ttype if ttype in _DESK_TOAST_TYPES else "info")
    return (raw.strip(), "info") if isinstance(raw, str) and raw.strip() else (None, "info")


def _resolve_error_toast(status_code: int, body: dict[str, Any]) -> str:
    code = str(body.get("error") or body.get("code") or "").strip()
    return (
        _DESK_ERROR_TOASTS.get(code)
        or _DESK_ERROR_TOASTS.get(code.split(":", 1)[0])
        or _DESK_STATUS_FALLBACK_TOASTS.get(status_code, _DESK_TIMEOUT_NEUTRAL_TOAST)
    )


class FeishuDeskConfirmMixin:
    """Synchronous UDS IPC card-callback handler for hermes-desk confirmation cards."""

    _desk_confirm_timeout: float = _DESK_CONFIRM_TIMEOUT_SECONDS

    def _init_desk_confirm_state(self) -> None:
        self._desk_confirm_lock = threading.Lock()
        self._inflight_desk_tokens: set[str] = set()
        self._settled_desk_tokens: OrderedDict[str, Any] = OrderedDict()
        self._desk_confirm_executor: Optional[concurrent.futures.ThreadPoolExecutor] = None
        self._desk_webhook_slots: Optional[threading.BoundedSemaphore] = None
        self._desk_confirm_closing = False

    def _ensure_desk_confirm_state(self) -> None:
        if not hasattr(self, "_desk_confirm_lock"):
            self._init_desk_confirm_state()

    @staticmethod
    def _is_desk_confirm_webhook_payload(payload: dict[str, Any]) -> bool:
        action_value = ((payload.get("event") or {}).get("action") or {}).get("value")
        return isinstance(action_value, dict) and "desk_confirm" in action_value

    def _get_desk_confirm_executor(
        self,
    ) -> Optional[tuple[concurrent.futures.ThreadPoolExecutor, threading.BoundedSemaphore]]:
        self._ensure_desk_confirm_state()
        with self._desk_confirm_lock:
            if getattr(self, "_desk_confirm_closing", False):
                return None
            executor = getattr(self, "_desk_confirm_executor", None)
            slots = getattr(self, "_desk_webhook_slots", None)
            if executor is None or getattr(executor, "_shutdown", False) or slots is None:
                executor = concurrent.futures.ThreadPoolExecutor(
                    max_workers=_DESK_WEBHOOK_EXECUTOR_WORKERS,
                    thread_name_prefix="hermes-feishu-desk-confirm",
                )
                slots = threading.BoundedSemaphore(_DESK_WEBHOOK_EXECUTOR_WORKERS)
                self._desk_confirm_executor, self._desk_webhook_slots = executor, slots
            return executor, slots

    def _shutdown_desk_confirm_executor(self) -> None:
        lock = getattr(self, "_desk_confirm_lock", None)
        if lock is None:
            return
        with lock:
            self._desk_confirm_closing = True
            executor = getattr(self, "_desk_confirm_executor", None)
            self._desk_confirm_executor, self._desk_webhook_slots = None, None
        if executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)

    def _rearm_desk_confirm_executor(self) -> None:
        if hasattr(self, "_desk_confirm_lock"):
            with self._desk_confirm_lock:
                self._desk_confirm_closing = False

    async def _run_desk_confirm_webhook(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Offload Desk UDS callbacks off the webhook loop with non-blocking admission & ingress deadline."""
        deadline = time.monotonic() + max(0.05, float(self._desk_confirm_timeout))
        pair = self._get_desk_confirm_executor()
        if pair is None:
            return {"toast": {"type": "warning", "content": _DESK_TIMEOUT_NEUTRAL_TOAST}}
        executor, slots = pair
        if not slots.acquire(blocking=False):
            logger.warning("[Feishu] Desk confirm webhook executor at capacity (%d)", _DESK_WEBHOOK_EXECUTOR_WORKERS)
            return {"toast": {"type": "warning", "content": _DESK_TIMEOUT_NEUTRAL_TOAST}}
        ctx = contextvars.copy_context()

        def _worker() -> dict[str, Any]:
            tok = _DESK_INGRESS_DEADLINE.set(deadline)
            try:
                return self._on_webhook_card_action(payload)
            finally:
                _DESK_INGRESS_DEADLINE.reset(tok)
                slots.release()

        try:
            fut = asyncio.get_running_loop().run_in_executor(executor, ctx.run, _worker)
        except RuntimeError:
            slots.release()
            return {"toast": {"type": "warning", "content": _DESK_TIMEOUT_NEUTRAL_TOAST}}
        return await fut

    def _desk_card_response(
        self, *, card_data: Optional[dict[str, Any]] = None, toast_text: Optional[str] = None, toast_type: str = "warning",
    ) -> Any:
        if card_data is None and toast_text is not None and toast_type == "warning":
            return self._card_toast(toast_text)
        response = self._card_response(card_data)
        if response is not None and toast_text is not None:
            from plugins.platforms.feishu import adapter as feishu_adapter
            if (toast_cls := getattr(feishu_adapter, "CallBackToast", None)) is not None:
                response.toast = toast_cls()
                response.toast.type, response.toast.content = toast_type, toast_text
        return response

    def _post_desk_confirm_ipc(
        self, req: _DeskConfirmRequest, *, sock_path: Path, secret: bytes, deadline: Optional[float] = None,
    ) -> tuple[int, Optional[dict[str, Any]]]:
        local_deadline = time.monotonic() + max(0.05, float(self._desk_confirm_timeout))
        effective_deadline = min(local_deadline, deadline) if deadline is not None else local_deadline
        return post_desk_confirm_uds(
            sock_path=sock_path,
            path=f"/internal/confirm/{req.confirm_id}/feishu-callback",
            payload={
                "action": req.action,
                "plan_version": req.plan_version,
                "operator_open_id": req.operator_open_id,
                "chat_id": req.chat_id,
                "feishu_message_id": req.feishu_message_id,
            },
            secret=secret,
            deadline=effective_deadline,
            max_response_bytes=_DESK_MAX_RESPONSE_BYTES,
        )

    def _interpret_desk_ipc_result(self, status_code: int, body: Optional[dict[str, Any]]) -> tuple[Any, bool]:
        if body is None:
            return self._card_toast(_DESK_TIMEOUT_NEUTRAL_TOAST), False
        if status_code in _DESK_SUCCESS_STATUS_CODES:
            card = body.get("card") if isinstance(body.get("card"), dict) else None
            toast_text, toast_type = _extract_optional_toast(body)
            return self._desk_card_response(
                card_data=card, toast_text=toast_text or (None if card else "确认操作已受理"), toast_type=toast_type,
            ), True
        if status_code in _DESK_ALWAYS_SETTLE_ERROR_STATUSES or status_code == 403:
            card = body.get("card") if isinstance(body.get("card"), dict) else None
            code = str(body.get("error") or body.get("code") or "").strip()
            should_settle = status_code in _DESK_ALWAYS_SETTLE_ERROR_STATUSES or code in _DESK_SETTLE_403_CODES
            return self._desk_card_response(
                card_data=card, toast_text=_resolve_error_toast(status_code, body), toast_type="warning",
            ), should_settle
        return self._card_toast(_DESK_TIMEOUT_NEUTRAL_TOAST), False

    def _acquire_desk_token(self, token: str) -> tuple[bool, Any]:
        with self._desk_confirm_lock:
            if token and token in self._settled_desk_tokens:
                self._settled_desk_tokens.move_to_end(token)
                return False, self._settled_desk_tokens[token]
            if token and token in self._inflight_desk_tokens:
                return False, self._desk_card_response(toast_text=_DESK_INFLIGHT_TOAST, toast_type="info")
            if len(self._inflight_desk_tokens) >= MAX_INFLIGHT_DESK_TOKENS:
                logger.warning("[Feishu] Desk confirm in-flight token cap (%d) reached", MAX_INFLIGHT_DESK_TOKENS)
                return False, self._card_toast(_DESK_TIMEOUT_NEUTRAL_TOAST)
            if token:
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
        except Exception as exc:  # health: allow BLE001 -- terminal fail-closed boundary; log class name only
            logger.warning("[Feishu] Unexpected desk confirm callback error (%s)", type(exc).__name__)
            return self._card_toast(_DESK_TIMEOUT_NEUTRAL_TOAST)

    def _handle_desk_confirm_card_action_inner(self, *, event: Any, action_value: dict[str, Any]) -> Any:
        self._ensure_desk_confirm_state()
        local_deadline = time.monotonic() + max(0.05, float(self._desk_confirm_timeout))
        ingress = _DESK_INGRESS_DEADLINE.get()
        deadline = min(local_deadline, ingress) if ingress is not None else local_deadline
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
            secret = load_desk_hmac_secret(key_path)
        except DeskIpcConfigError as exc:
            logger.warning("[Feishu] Desk confirm IPC key error (%s) for confirm_id=%s", exc, req.confirm_id)
            return self._card_toast(_DESK_UNCONFIGURED_TOAST)
        acquired, cached = self._acquire_desk_token(req.token)
        if not acquired:
            return cached
        settled: Any = None
        try:
            status_code, body = self._post_desk_confirm_ipc(req, sock_path=sock_path, secret=secret, deadline=deadline)
            response, should_settle = self._interpret_desk_ipc_result(status_code, body)
            if status_code not in _DESK_SUCCESS_STATUS_CODES:
                code = str((body or {}).get("error") or (body or {}).get("code") or "unknown")
                logger.warning("[Feishu] Desk confirm IPC HTTP %s (code=%s) for confirm_id=%s", status_code, code, req.confirm_id)
            settled = response if should_settle else None
            return response
        except DeskIpcConfigError as exc:
            logger.warning("[Feishu] Desk confirm IPC socket error (%s) for confirm_id=%s", exc, req.confirm_id)
            return self._card_toast(_DESK_UNCONFIGURED_TOAST)
        except (OSError, http.client.HTTPException) as exc:
            logger.warning("[Feishu] Desk confirm IPC transport error (%s) for confirm_id=%s", type(exc).__name__, req.confirm_id)
            return self._card_toast(_DESK_TIMEOUT_NEUTRAL_TOAST)
        finally:
            self._release_desk_token(req.token, settled_response=settled)
