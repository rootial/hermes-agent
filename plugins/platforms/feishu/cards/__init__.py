"""Feishu interactive-card topics used by ``feishu/adapter.py``.

``authz``: who may answer an approval / update-prompt / clarify / choice card (the operator and
chat re-checks every click lane runs) and the chat_mode -> dm/group/forum mapping the chat-info
cache and card clicks share.
``desk_ipc``: monotonic-deadline AF_UNIX HTTP/1.1 client, bounded body reader, and HMAC signing
for hermes-desk confirmation callbacks.
"""

from .authz import (
    cached_chat_type,
    is_operator_authorized,
    map_chat_type,
    pop_validated_prompt_state,
    resolve_source_chat_type,
    validate_card_action,
)
from .desk_ipc import (
    DeskIpcConfigError,
    load_desk_hmac_secret,
    post_desk_confirm_uds,
)

__all__ = [
    "DeskIpcConfigError",
    "cached_chat_type",
    "is_operator_authorized",
    "load_desk_hmac_secret",
    "map_chat_type",
    "pop_validated_prompt_state",
    "post_desk_confirm_uds",
    "resolve_source_chat_type",
    "validate_card_action",
]
