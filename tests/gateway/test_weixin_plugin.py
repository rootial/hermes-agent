"""Tests for the Weixin platform adapter."""

import asyncio
import base64
import json
from unittest.mock import AsyncMock, Mock, patch

import pytest

from gateway.config import PlatformConfig
from gateway.config import GatewayConfig, Platform
from plugins.platforms.weixin import adapter as weixin
from plugins.platforms.weixin.adapter import ContextTokenStore, WeixinAdapter
from gateway.outbound.targets import _parse_target_ref


def _make_adapter() -> WeixinAdapter:
    return WeixinAdapter(
        PlatformConfig(
            enabled=True,
            token="test-token",
            extra={"account_id": "test-account"},
        )
    )


@pytest.mark.asyncio
async def test_registered_accounts_use_independent_pollers_and_media_routes(tmp_path, monkeypatch):
    monkeypatch.setattr(weixin, "get_hermes_home", lambda: tmp_path)
    for account_id in ("account-one", "account-two"):
        weixin.save_weixin_account(str(tmp_path), account_id=account_id, token=f"fixture-{account_id}", base_url=weixin.ILINK_BASE_URL)
        weixin._save_sync_buf(str(tmp_path), account_id, f"cursor-{account_id}")
    cursors = {}
    both_polling = asyncio.Event()

    async def updates(session, *, token, sync_buf, **kwargs):
        cursors[token] = sync_buf
        if len(cursors) == 2:
            both_polling.set()
        await asyncio.Event().wait()

    send_file = AsyncMock(return_value="sent")
    monkeypatch.setattr(weixin, "_get_updates", updates)
    monkeypatch.setattr(WeixinAdapter, "_acquire_platform_lock", lambda *args: True)
    monkeypatch.setattr(WeixinAdapter, "_send_file", send_file)
    adapter = WeixinAdapter(PlatformConfig(enabled=True, token="unrelated", extra={"account_id": "other"}))
    assert await adapter.connect()
    try:
        await asyncio.wait_for(both_polling.wait(), timeout=2)
        assert cursors == {f"fixture-{account_id}": f"cursor-{account_id}" for account_id in ("account-one", "account-two")}
        sent = await adapter.send_image_file("account-two:peer", image_path="fixture.png")
        assert sent.success
        send_file.assert_awaited_once_with("peer", "fixture.png", "")
        secondary = weixin._LIVE_ADAPTERS["fixture-account-two"]
        assert adapter.owns_account_transport(secondary)
        await secondary._token_store.set("account-two", "peer", "fixture-context-two")
        assert adapter._token_store.get("account-one", "peer") is None
        send_text = AsyncMock(return_value=weixin.SendResult(success=True, message_id="fixture-send"))
        monkeypatch.setattr(secondary, "_send_text", send_text)
        delivery = await weixin.send_weixin_direct(extra={}, token=None, chat_id="account-two:peer", message="test")
        assert delivery["context_token_used"] is True
        assert delivery["message_id"] == "fixture-send"
        send_text.assert_awaited_once_with("peer", "test", None)
        assert (await adapter.send("unknown-account:peer", "text")).success is False
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_multi_account_env_vars_do_not_shadow_secondary_account_identity_or_overrides(tmp_path, monkeypatch):
    monkeypatch.setattr(weixin, "get_hermes_home", lambda: tmp_path)
    weixin.save_weixin_account(str(tmp_path), account_id="account-one", token="persisted-one", base_url="https://persisted-one.example")
    weixin.save_weixin_account(str(tmp_path), account_id="account-two", token="persisted-two", base_url="https://persisted-two.example")
    weixin._save_sync_buf(str(tmp_path), "account-one", "cursor-one")
    weixin._save_sync_buf(str(tmp_path), "account-two", "cursor-two")
    accounts_dir = tmp_path / "weixin" / "accounts"
    (accounts_dir / "account-one.context-tokens.json").write_text(json.dumps({"peer-one": "ctx-one"}), encoding="utf-8")
    (accounts_dir / "account-two.context-tokens.json").write_text(json.dumps({"peer-two": "ctx-two"}), encoding="utf-8")

    monkeypatch.setenv("WEIXIN_ACCOUNT_ID", "account-one")
    monkeypatch.setenv("WEIXIN_TOKEN", "env-token-one")
    monkeypatch.setenv("WEIXIN_BASE_URL", "https://env-one.example")
    monkeypatch.setenv("WEIXIN_DM_POLICY", "pairing")

    poll_calls = {}
    both_polled = asyncio.Event()

    async def updates(session, *, base_url, token, sync_buf, **kwargs):
        poll_calls[token] = (base_url, sync_buf)
        if len(poll_calls) == 2:
            both_polled.set()
            await asyncio.Event().wait()
        return {"ret": 0, "msgs": [], "get_updates_buf": f"next-{sync_buf}"}

    monkeypatch.setattr(weixin, "_get_updates", updates)
    monkeypatch.setattr(WeixinAdapter, "_acquire_platform_lock", lambda *args: True)

    cfg = PlatformConfig(
        enabled=True,
        extra={
            "account_id": "account-one",
            "accounts": [{"account_id": "account-two", "dm_policy": "allowlist"}],
        },
    )
    adapter = WeixinAdapter(cfg)
    assert adapter._account_id == "account-one"
    assert adapter._token == "env-token-one"
    assert adapter._base_url == "https://env-one.example"
    assert adapter._dm_policy == "pairing"
    assert "_weixin_pinned_keys" not in (adapter.config.extra or {})

    assert list(adapter._account_adapters) == ["account-two"]
    secondary = adapter._account_adapters["account-two"]
    assert secondary._account_id == "account-two"
    assert secondary._token == "persisted-two"
    assert secondary._base_url == "https://persisted-two.example"
    assert secondary._dm_policy == "allowlist"
    assert "_weixin_pinned_keys" not in (secondary.config.extra or {})

    assert await adapter.connect()
    try:
        await asyncio.wait_for(both_polled.wait(), timeout=2)
        assert poll_calls == {
            "env-token-one": ("https://env-one.example", "cursor-one"),
            "persisted-two": ("https://persisted-two.example", "cursor-two"),
        }
        assert adapter._token_store.get("account-one", "peer-one") == "ctx-one"
        assert adapter._token_store.get("account-two", "peer-two") is None
        assert secondary._token_store.get("account-two", "peer-two") == "ctx-two"
        assert secondary._token_store.get("account-one", "peer-one") is None
        assert weixin._LIVE_ADAPTERS["persisted-two"] is secondary

        # Live-adapter reuse path in send_weixin_direct
        live_send = AsyncMock(return_value=weixin.SendResult(success=True, message_id="live-msg"))
        monkeypatch.setattr(secondary, "_send_text", live_send)
        live_res = await weixin.send_weixin_direct(extra=cfg.extra, token=None, chat_id="account-two:peer-two", message="hi")
        assert live_res["success"] is True
        assert live_res["context_token_used"] is True
        live_send.assert_awaited_once_with("peer-two", "hi", None)
    finally:
        await adapter.disconnect()

    # Throwaway-adapter fallback path in send_weixin_direct (while WEIXIN_ACCOUNT_ID is still set to account-one)
    captured = {}

    async def fake_send_message(session, *, base_url, token, to, text, context_token, client_id):
        captured.update(base_url=base_url, token=token, to=to, text=text, context_token=context_token)
        return {"ret": 0}

    monkeypatch.setattr(weixin, "_send_message", fake_send_message)
    throwaway_res = await weixin.send_weixin_direct(extra=cfg.extra, token=None, chat_id="account-two:peer-two", message="fallback")
    assert throwaway_res["success"] is True
    assert throwaway_res["context_token_used"] is True
    assert captured == {
        "base_url": "https://persisted-two.example",
        "token": "persisted-two",
        "to": "peer-two",
        "text": "fallback",
        "context_token": "ctx-two",
    }

    # Reversed env primary (WEIXIN_ACCOUNT_ID matches second entry in accounts.json) & direct account_only=True
    monkeypatch.setenv("WEIXIN_ACCOUNT_ID", "account-two")
    monkeypatch.setenv("WEIXIN_TOKEN", "env-token-two")
    reversed_adapter = WeixinAdapter(PlatformConfig(enabled=True))
    assert reversed_adapter._account_id == "account-one"
    assert reversed_adapter._token == "persisted-one"
    assert list(reversed_adapter._account_adapters) == ["account-two"]
    assert reversed_adapter._account_adapters["account-two"]._account_id == "account-two"
    assert reversed_adapter._account_adapters["account-two"]._token == "env-token-two"

    direct_child = WeixinAdapter(
        PlatformConfig(enabled=True, token="tok-child", extra={"account_id": "account-one"}),
        account_only=True,
    )
    assert direct_child._account_id == "account-one"


@pytest.mark.asyncio
async def test_secondary_account_native_admission_provenance_and_recovery(tmp_path, monkeypatch):
    """Secondary Weixin accounts must pass native SessionAuthority provenance, replay, and recovery."""
    from pathlib import Path
    from gateway.platforms.event import MessageEvent, MessageType
    from gateway.run import GatewayRunner
    from gateway.run_runtime import initialize_gateway_runtime
    from gateway.runtime_ownership import process_ownership
    from gateway.session import SessionSource
    from gateway.session_envelope import check_native_route, prepare_native, restore_native
    from gateway.session_ingress_context import (
        capture_provenance, native_callback, register_transport_home, restore_provenance,
    )
    from persistence.core.errors import AuthorityRefusal
    from persistence_assembly import close_stores_under

    home = tmp_path / ".hermes"
    home.mkdir(mode=0o700)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(weixin, "get_hermes_home", lambda: home)
    for account_id in ("account-one", "account-two"):
        weixin.save_weixin_account(
            str(home), account_id=account_id, token=f"token-{account_id}", base_url=weixin.ILINK_BASE_URL,
        )

    both_polling = asyncio.Event()
    seen_tokens = set()

    async def updates(session, *, token, **kwargs):
        seen_tokens.add(token)
        if len(seen_tokens) == 2:
            both_polling.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(weixin, "_get_updates", updates)
    monkeypatch.setattr(WeixinAdapter, "_acquire_platform_lock", lambda *args: True)

    adapter = WeixinAdapter(PlatformConfig(enabled=True))
    secondary = adapter._account_adapters["account-two"]
    runner = GatewayRunner(GatewayConfig())
    process_ownership.reserve([home])
    try:
        await initialize_gateway_runtime(runner)
        register_transport_home(runner, None, home)
        runner.adapters = {Platform.WEIXIN: adapter}
        adapter.gateway_runner = runner
        runner._is_user_authorized_for_source = lambda *a, **k: True

        assert await adapter.connect()
        await asyncio.wait_for(both_polling.wait(), timeout=2)
        assert adapter.account_transport("account-one") is adapter
        assert adapter.account_transport("account-two") is secondary
        assert adapter.account_transport("unknown-account") is None

        primary_source = adapter.build_source(
            chat_id="peer-one", chat_type="dm", user_id="peer-one", account_id="account-one",
        )
        secondary_source = secondary.build_source(
            chat_id="peer-two", chat_type="dm", user_id="peer-two", account_id="account-two",
        )
        primary_event = MessageEvent(
            text="hi primary", message_type=MessageType.TEXT, source=primary_source, message_id="m1",
        )
        secondary_event = MessageEvent(
            text="hi secondary", message_type=MessageType.TEXT, source=secondary_source, message_id="m2",
        )

        with native_callback(runner, primary_event, home):
            primary_prov = capture_provenance(runner, primary_event)
        with native_callback(runner, secondary_event, home):
            secondary_prov = capture_provenance(runner, secondary_event)
            payload = await prepare_native(runner, secondary_event)

        assert primary_prov is not None and secondary_prov is not None
        assert primary_prov["connector"] != secondary_prov["connector"]
        assert payload["native_text_v1"]["provenance"] == secondary_prov

        # Replaying the envelope re-pins the secondary transport (not primary)
        replayed = restore_native(payload, runner)
        assert runner._adapter_for_source(replayed.source) is secondary
        assert replayed.source._transport_adapter_ref() is secondary

        # Restored origin without a live _transport_adapter_ref (startup recovery path)
        entry = runner.session_store.get_or_create_session(secondary_source)
        restored_origin = SessionSource.from_dict(secondary_source.to_dict())
        assert getattr(restored_origin, "_transport_adapter_ref", None) is None
        assert runner._adapter_for_source(restored_origin) is secondary
        checked_source, checked_route = await check_native_route(
            runner, payload, entry.session_id, restored_origin, runner._adapter_for_source(restored_origin),
        )
        assert checked_source.account_id == "account-two"
        assert "account-two" in checked_route

        # Spoofed account_id from primary adapter is refused fail-closed
        spoofed_source = adapter.build_source(
            chat_id="peer-two", chat_type="dm", user_id="peer-two", account_id="account-two",
        )
        spoofed_event = MessageEvent(
            text="spoof", message_type=MessageType.TEXT, source=spoofed_source, message_id="m3",
        )
        with native_callback(runner, spoofed_event, home):
            with pytest.raises(AuthorityRefusal, match="not_found"):
                capture_provenance(runner, spoofed_event)

        # Disconnected secondary account fails closed on capture, restore, and delivery lookup
        secondary._running = False
        assert adapter.account_transport("account-two") is None
        assert runner._adapter_for_source(restored_origin) is None
        with native_callback(runner, secondary_event, home):
            with pytest.raises(AuthorityRefusal, match="not_found"):
                capture_provenance(runner, secondary_event)
        with pytest.raises(AuthorityRefusal, match="not_found"):
            restore_provenance(runner, SessionSource.from_dict(secondary_source.to_dict()), secondary_prov)
    finally:
        await adapter.disconnect()
        for authority in list(getattr(runner, "session_authorities", []) or []):
            close_stores_under(authority.persistence.scope.profile_dir)
        process_ownership.release(home)


@pytest.mark.asyncio
async def test_poll_preserves_chat_order_while_other_chats_progress(monkeypatch):
    adapter = _make_adapter()
    adapter._poll_session = object()
    adapter._running = True
    other_chat_processed = asyncio.Event()
    seen = []

    async def updates(*args, **kwargs):
        adapter._running = False
        return {"msgs": [
            {"message_id": "first", "from_user_id": "chat-one"},
            {"message_id": "second", "from_user_id": "chat-one"},
            {"message_id": "other", "from_user_id": "chat-two"},
        ]}

    async def process(message):
        message_id = message["message_id"]
        if message_id == "first":
            await other_chat_processed.wait()
        seen.append(message_id)
        if message_id == "other":
            other_chat_processed.set()

    monkeypatch.setattr(weixin, "_get_updates", updates)
    monkeypatch.setattr(adapter, "_process_message_safe", process)

    await asyncio.wait_for(adapter._poll_loop(), timeout=2)
    await asyncio.sleep(0)

    assert seen == ["other", "first", "second"]




class TestWeixinFormatting:

    def test_format_message_preserves_markdown_tables(self):
        adapter = _make_adapter()

        content = (
            "| Setting | Value |\n"
            "| --- | --- |\n"
            "| Timeout | 30s |\n"
            "| Retries | 3 |\n"
        )

        assert adapter.format_message(content) == content.strip()


    def test_format_message_wraps_long_plain_lines_for_copying(self):
        adapter = _make_adapter()

        content = (
            "Here is a long issue template line with many copyable fields "
            + " ".join(f"field_{idx}=value_{idx}" for idx in range(24))
        )

        formatted = adapter.format_message(content)

        assert "\n" in formatted
        assert all(len(line) <= weixin.WEIXIN_COPY_LINE_WIDTH for line in formatted.splitlines())
        assert " ".join(formatted.split()) == " ".join(content.split())

    def test_format_message_sanitizes_currency_dollars_and_bold_parens_for_weixin(self):
        adapter = _make_adapter()

        content = (
            "1. **高控盘且 OI 创回调后新高**：币安单所 OI 达 **1,511 万枚 EVAA（约 $4,050 万）**，"
            "Bybit 另有 320 万枚（$862 万），合计超过流通盘 2 倍。"
        )
        formatted = adapter.format_message(content)

        assert "$" not in formatted
        assert "**1,511 万枚 EVAA**（约 USD 4,050 万）" in formatted
        assert "（USD 862 万）" in formatted
        assert adapter.format_message(formatted) == formatted

    def test_format_message_normalizes_bold_punctuation_boundaries_and_preserves_links(self):
        adapter = _make_adapter()

        content = (
            "**核心结论：**达到**（约 $4,050 万）**水平，属于**“高控盘”**状态，"
            "涨幅达**+15.2%**左右，请看**[EVAA 研报](https://example.com/a**b?x=$1)**。"
        )
        formatted = adapter.format_message(content)

        assert formatted == (
            "**核心结论**：达到（**约 USD 4,050 万**）水平，属于“**高控盘**”状态，"
            "涨幅达 **+15.2%** 左右，请看 **[EVAA 研报](https://example.com/a**b?x=$1)**。"
        )
        assert adapter.format_message(formatted) == formatted

    def test_format_message_wraps_without_splitting_bold_spans(self):
        adapter = _make_adapter()

        content = "A " * 55 + "**1,511 万枚 EVAA 核心持仓数据** " + "B " * 20
        formatted = adapter.format_message(content)
        lines = formatted.splitlines()

        assert len(lines) >= 2
        assert any("**1,511 万枚 EVAA 核心持仓数据**" in line for line in lines)
        assert all(line.count("**") % 2 == 0 for line in lines)
        assert adapter.format_message(formatted) == formatted

    def test_format_message_strips_unmatched_bold_but_preserves_code_rules_and_bullets(self):
        adapter = _make_adapter()

        content = (
            "这是 **未闭合加粗 文本\n"
            "**悬空开头 **完整加粗** 结束\n"
            "空格 ** 坏加粗 ** 结束\n"
            "代码 `$4,050` 和 `**raw**` 与 $HOME 与 \\$200 与 HK$5.20\n"
            "***\n"
            "* 列表项 2 * 3 = 6\n"
            "```python\n"
            "price = '$4,050'\n"
            "banner = '**raw'\n"
            "```"
        )
        formatted = adapter.format_message(content)
        lines = formatted.splitlines()

        assert lines[0] == "这是 未闭合加粗 文本"
        assert lines[1] == "悬空开头 **完整加粗** 结束"
        assert "**" not in lines[2]
        assert "`$4,050`" in lines[3] and "`**raw**`" in lines[3]
        assert "$HOME" in lines[3] and "\\$200" in lines[3] and "HKD 5.20" in lines[3]
        assert lines[4] == "***"
        assert lines[5] == "* 列表项 2 * 3 = 6"
        assert "price = '$4,050'" in formatted
        assert "banner = '**raw'" in formatted
        assert adapter.format_message(formatted) == formatted

    def test_format_message_preserves_cjk_prose_and_keeps_list_markers_attached(self):
        adapter = _make_adapter()

        content = (
            "1. **messaging-output-formatting**（[SKILL.md](file:///Users/demo/.hermes/profiles/owl/skills/"
            "productivity/messaging-output-formatting/SKILL.md)）：新增微信 Markdown 避坑条目，记录了避免裸写"
            "美元符号触发公式解析、将括号与标点移出加粗外、防止折行切断加粗，以及维护 `format_message()` 幂等性。\n"
            "2. " + "x" * 130 + " tail words"
        )
        formatted = adapter.format_message(content)
        lines = formatted.splitlines()

        assert lines[0].startswith("1. **messaging-output-formatting**")
        assert "新增微信 Markdown 避坑条目" in lines[0]
        assert lines[1].startswith("2. " + "x" * 130)
        assert not any(line.strip() in {"1.", "2."} for line in lines)
        assert adapter.format_message(formatted) == formatted


class TestWeixinChunking:


    def test_split_text_keeps_four_line_structured_blocks_together(self):
        adapter = _make_adapter()

        content = adapter.format_message(
            "今天结论：\n"
            "- 留存下降 3%\n"
            "- 转化上涨 8%\n"
            "- 主要问题在首日激活"
        )
        chunks = adapter._split_text(content)

        assert chunks == ["今天结论：\n- 留存下降 3%\n- 转化上涨 8%\n- 主要问题在首日激活"]


    def test_split_text_keeps_complete_code_block_together_when_possible(self):
        adapter = _make_adapter()
        adapter.MAX_MESSAGE_LENGTH = 80

        content = adapter.format_message(
            "## Intro\n\nShort paragraph.\n\n```python\nprint('hello world')\nprint('again')\n```\n\nTail paragraph."
        )
        chunks = adapter._split_text(content)

        assert len(chunks) >= 2
        assert any(
            "```python\nprint('hello world')\nprint('again')\n```" in chunk
            for chunk in chunks
        )
        assert all(chunk.count("```") % 2 == 0 for chunk in chunks)


    def test_split_text_can_restore_legacy_multiline_splitting_via_config(self):
        adapter = WeixinAdapter(
            PlatformConfig(
                enabled=True,
                extra={
                    "account_id": "acct",
                    "token": "***",
                    "split_multiline_messages": True,
                },
            )
        )

        content = adapter.format_message("第一行\n第二行\n第三行")
        chunks = adapter._split_text(content)

        assert chunks == ["第一行", "第二行", "第三行"]


class TestWeixinConfig:

    def test_get_connected_platforms_includes_weixin_with_token(self):
        config = GatewayConfig(
            platforms={
                Platform.WEIXIN: PlatformConfig(
                    enabled=True,
                    token="bot-token",
                    extra={"account_id": "bot-account"},
                )
            }
        )

        assert config.get_connected_platforms() == [Platform.WEIXIN]


class TestWeixinStatePersistence:
    def test_save_weixin_account_preserves_existing_file_on_replace_failure(self, tmp_path, monkeypatch):
        account_path = tmp_path / "weixin" / "accounts" / "acct.json"
        account_path.parent.mkdir(parents=True, exist_ok=True)
        original = {"token": "old-token", "base_url": "https://old.example.com"}
        account_path.write_text(json.dumps(original), encoding="utf-8")

        def _boom(_src, _dst):
            raise OSError("disk full")

        monkeypatch.setattr("utils.files.os.replace", _boom)

        try:
            weixin.save_weixin_account(
                str(tmp_path),
                account_id="acct",
                token="new-token",
                base_url="https://new.example.com",
                user_id="wxid_new",
            )
        except OSError:
            pass
        else:
            raise AssertionError("expected save_weixin_account to propagate replace failure")

        assert json.loads(account_path.read_text(encoding="utf-8")) == original

    @pytest.mark.asyncio
    async def test_context_token_persist_runs_off_event_loop_thread(self, tmp_path):
        """atomic_json_write() calls os.fsync(), which blocks until the write
        reaches stable storage. ContextTokenStore.set() runs on the event
        loop for every inbound message carrying a context_token
        (_process_message), so the persist step must be offloaded to a
        thread — mirrors test_directory_write_runs_off_event_loop_thread in
        test_channel_directory.py for the same #83906 bug class."""
        import threading

        store = ContextTokenStore(str(tmp_path))
        loop_thread = threading.get_ident()
        write_threads = []

        def fake_write(path, data, *args, **kwargs):
            write_threads.append(threading.get_ident())

        with patch("plugins.platforms.weixin.adapter.atomic_json_write", side_effect=fake_write):
            await store.set("acct-1", "user-1", "ctx-token-abc")

        assert store.get("acct-1", "user-1") == "ctx-token-abc"
        assert write_threads
        assert all(tid != loop_thread for tid in write_threads)

    @pytest.mark.asyncio
    async def test_concurrent_context_token_persists_land_in_order(self, tmp_path):
        """Two in-flight set() calls (two concurrent inbound messages) must not
        let an older snapshot overwrite a newer one on disk. Without
        serialization the first (slow) flush lands last and drops user-2."""
        import asyncio as _asyncio
        import time

        store = ContextTokenStore(str(tmp_path))
        writes = []
        calls = [0]

        def slow_first_write(path, data, *args, **kwargs):
            idx = calls[0]
            calls[0] += 1
            if idx == 0:
                time.sleep(0.05)
            writes.append(dict(data))

        with patch("plugins.platforms.weixin.adapter.atomic_json_write", side_effect=slow_first_write):
            first = _asyncio.create_task(store.set("acct-1", "user-1", "t1"))
            await _asyncio.sleep(0.005)
            second = _asyncio.create_task(store.set("acct-1", "user-2", "t2"))
            await _asyncio.gather(first, second)

        assert writes[-1] == {"user-1": "t1", "user-2": "t2"}




class TestWeixinSendMessageIntegration:
    def test_parse_target_ref_accepts_weixin_ids(self):
        assert _parse_target_ref("weixin", "wxid_test123") == ("wxid_test123", None, True)
        assert _parse_target_ref("weixin", "filehelper") == ("filehelper", None, True)
        assert _parse_target_ref("weixin", "group@chatroom") == ("group@chatroom", None, True)


class TestWeixinChunkDelivery:
    def _connected_adapter(self, context_token="ctx-token") -> WeixinAdapter:
        adapter = _make_adapter()
        adapter._session = object()
        adapter._send_session = adapter._session
        adapter._token = "test-token"
        adapter._base_url = "https://weixin.example.com"
        adapter._token_store.get = lambda account_id, chat_id: context_token
        return adapter


    @patch("plugins.platforms.weixin.adapter.asyncio.sleep", new_callable=AsyncMock)
    @patch("plugins.platforms.weixin.adapter._send_message", new_callable=AsyncMock)
    def test_send_retries_failed_chunk_before_continuing(self, send_message_mock, sleep_mock):
        adapter = self._connected_adapter()
        adapter.MAX_MESSAGE_LENGTH = 12
        calls = {"count": 0}

        async def flaky_send(*args, **kwargs):
            calls["count"] += 1
            if calls["count"] == 2:
                raise RuntimeError("temporary iLink failure")

        send_message_mock.side_effect = flaky_send

        # Use double newlines so _pack_markdown_blocks splits into 3 blocks
        result = asyncio.run(adapter.send("wxid_test123", "first\n\nsecond\n\nthird"))

        assert result.success is True
        # 3 chunks, but chunk 2 fails once and retries → 4 _send_message calls total
        assert send_message_mock.await_count == 4
        # The retried chunk should reuse the same client_id for deduplication
        first_try = send_message_mock.await_args_list[1].kwargs
        retry = send_message_mock.await_args_list[2].kwargs
        assert first_try["text"] == retry["text"]
        assert first_try["client_id"] == retry["client_id"]

    @patch("plugins.platforms.weixin.adapter.asyncio.sleep", new_callable=AsyncMock)
    @patch("plugins.platforms.weixin.adapter._send_message", new_callable=AsyncMock)
    def test_repeated_rate_limits_open_circuit_for_followup_sends(self, send_message_mock, sleep_mock):
        adapter = self._connected_adapter()
        adapter._send_chunk_retries = 3
        adapter._send_chunk_retry_delay_seconds = 0
        adapter._rate_limit_circuit_threshold = 2
        adapter._rate_limit_circuit_window_seconds = 60
        adapter._rate_limit_circuit_open_seconds = 60

        send_message_mock.return_value = {
            "ret": weixin.RATE_LIMIT_ERRCODE,
            "errcode": weixin.RATE_LIMIT_ERRCODE,
            "errmsg": "frequency limit",
        }

        first = asyncio.run(adapter.send("wxid_test123", "first"))
        second = asyncio.run(adapter.send("wxid_test123", "second"))

        assert first.success is False
        assert "cooldown" in (first.error or "")
        assert f"ret={weixin.RATE_LIMIT_ERRCODE}" in first.error
        assert f"errcode={weixin.RATE_LIMIT_ERRCODE}" in first.error
        assert "errmsg=frequency limit" in first.error
        assert second.success is False
        assert "cooldown" in (second.error or "")
        # The first rate-limit response is retried once. The second response
        # crosses the sliding-window threshold, opens the breaker, and both the
        # rest of the current chunk and follow-up sends fail fast.
        assert send_message_mock.await_count == 2
        assert sleep_mock.await_count == 1

    @pytest.mark.parametrize("error_field", ["ret", "errcode"])
    @patch("plugins.platforms.weixin.adapter._send_message", new_callable=AsyncMock)
    def test_prepare_failed_retries_without_context_token(self, send_message_mock, error_field):
        adapter = self._connected_adapter()
        adapter._rate_limit_circuit_threshold = 1
        adapter._token_store._cache[adapter._token_store._key(adapter._account_id, "wxid_test123")] = "ctx-token"
        prepare_failed = {error_field: weixin.RATE_LIMIT_ERRCODE, "errmsg": "prepare failed"}
        send_message_mock.side_effect = [prepare_failed, {"ret": 0}]

        result = asyncio.run(adapter.send("wxid_test123", "hello"))

        assert result.success is True
        assert [call.kwargs["context_token"] for call in send_message_mock.await_args_list] == ["ctx-token", None]
        assert adapter._rate_limit_circuit_until == 0.0

    @pytest.mark.parametrize("stored_token", [None, "ctx-token"])
    @patch("plugins.platforms.weixin.adapter._send_message", new_callable=AsyncMock)
    def test_prepare_failed_without_recovery_is_not_a_rate_limit(self, send_message_mock, stored_token):
        """No token to drop (fresh pairing, #80125) or a tokenless re-send that still fails: the error names the
        real cause and the rate-limit breaker stays closed, instead of "rate limited; cooldown active" for 30s."""
        from gateway.platforms.base import classify_send_error

        adapter = self._connected_adapter(context_token=stored_token)
        adapter._rate_limit_circuit_threshold = 1
        send_message_mock.return_value = {"ret": weixin.RATE_LIMIT_ERRCODE, "errmsg": "prepare failed"}

        result = asyncio.run(adapter.send("wxid_test123", "hello"))

        assert result.success is False
        assert "prepare failed" in (result.error or "") and "cooldown" not in (result.error or "")
        # The platform-neutral classifier must not route it back into the rate-limited redelivery lane either.
        assert classify_send_error(None, result.error or "") != "rate_limited"
        assert adapter._rate_limit_cooldown_remaining() == 0.0
        assert [call.kwargs["context_token"] for call in send_message_mock.await_args_list] == (
            [None] if stored_token is None else ["ctx-token", None])

    @patch("plugins.platforms.weixin.adapter._send_message", new_callable=AsyncMock)
    def test_tokenless_resend_does_not_consume_retry_budget(self, send_message_mock):
        """With ``send_chunk_retries=0`` the stale-session re-send must still happen: it is a different payload,
        not a failed attempt, so it must not eat the (only) retry slot and fall out of the loop (#112709)."""
        adapter = self._connected_adapter()
        adapter._send_chunk_retries = 0
        send_message_mock.side_effect = [{"ret": weixin.SESSION_EXPIRED_ERRCODE, "errmsg": "session expired"}, {"ret": 0}]

        result = asyncio.run(adapter.send("wxid_test123", "hello"))

        assert result.success is True
        assert [call.kwargs["context_token"] for call in send_message_mock.await_args_list] == ["ctx-token", None]

    @patch.object(weixin, "_send_items", new_callable=AsyncMock)
    @patch.object(weixin, "_upload_ciphertext", new=AsyncMock(return_value="enc-q"))
    @patch.object(weixin, "_get_upload_url", new=AsyncMock(return_value={"upload_full_url": "https://cdn.example.com/upload"}))
    def test_media_send_reads_ret_and_resends_without_token_on_stale_session(self, send_items_mock, tmp_path):
        """The media leg (cron media_files / send_document) must honour iLink ret like _send_text_chunk: a stale-token
        ``ret=-2 prepare failed`` gets one tokenless re-send, and a persistent error is a failure, not success (#112709)."""
        adapter = self._connected_adapter()
        doc = tmp_path / "report.pdf"
        doc.write_bytes(b"%PDF-1.4")
        send_items_mock.return_value = {"ret": -2, "errmsg": "prepare failed"}

        result = asyncio.run(adapter.send_document("wxid_test123", str(doc)))

        assert result.success is False
        assert "session not ready" in (result.error or "") and "prepare failed" in (result.error or "")
        assert [call.kwargs["context_token"] for call in send_items_mock.await_args_list] == ["ctx-token", None]


class TestWeixinOutboundMedia:


    def test_send_file_uses_post_for_upload_full_url_and_hex_encoded_aes_key(self, tmp_path):
        class _UploadResponse:
            def __init__(self):
                self.status = 200
                self.headers = {"x-encrypted-param": "enc-param"}

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def read(self):
                return b""

            async def text(self):
                return ""

        class _RecordingSession:
            def __init__(self):
                self.post_calls = []

            def post(self, url, **kwargs):
                self.post_calls.append((url, kwargs))
                return _UploadResponse()

            def put(self, *_args, **_kwargs):
                raise AssertionError("upload_full_url branch should use POST")

        image_path = tmp_path / "demo.png"
        image_path.write_bytes(b"fake-png-bytes")

        adapter = _make_adapter()
        session = _RecordingSession()
        adapter._session = session
        adapter._send_session = session
        adapter._token = "test-token"
        adapter._base_url = "https://weixin.example.com"
        adapter._cdn_base_url = "https://cdn.example.com/c2c"
        adapter._token_store.get = lambda account_id, chat_id: None

        aes_key = bytes(range(16))
        expected_aes_key = base64.b64encode(aes_key.hex().encode("ascii")).decode("ascii")

        with patch("plugins.platforms.weixin.adapter._get_upload_url", new=AsyncMock(return_value={"upload_full_url": "https://upload.example.com/media"})), \
             patch("plugins.platforms.weixin.adapter._api_post", new_callable=AsyncMock) as api_post_mock, \
             patch("plugins.platforms.weixin.adapter.secrets.token_hex", return_value="filekey-123"), \
             patch("plugins.platforms.weixin.adapter.secrets.token_bytes", return_value=aes_key):
            message_id = asyncio.run(adapter._send_file("wxid_test123", str(image_path), ""))

        assert message_id.startswith("hermes-weixin-")
        assert len(session.post_calls) == 1
        upload_url, upload_kwargs = session.post_calls[0]
        assert upload_url == "https://upload.example.com/media"
        assert upload_kwargs["headers"] == {"Content-Type": "application/octet-stream"}
        assert upload_kwargs["data"]
        payload = api_post_mock.await_args.kwargs["payload"]
        media = payload["msg"]["item_list"][0]["image_item"]["media"]
        assert media["encrypt_query_param"] == "enc-param"
        assert media["aes_key"] == expected_aes_key


class TestWeixinRemoteMediaSafety:
    def test_download_remote_media_blocks_unsafe_urls(self):
        adapter = _make_adapter()

        with patch("tools.url_safety.is_safe_url", return_value=False):
            try:
                asyncio.run(adapter._download_remote_media("http://127.0.0.1/private.png"))
            except ValueError as exc:
                assert "Blocked unsafe URL" in str(exc)
            else:
                raise AssertionError("expected ValueError for unsafe URL")


class TestWeixinMarkdownLinks:
    """Markdown links should be preserved so WeChat can render them natively."""


    def test_format_message_preserves_links_inside_code_blocks(self):
        adapter = _make_adapter()

        content = "See below:\n\n```\n[link](https://example.com)\n```\n\nDone."
        result = adapter.format_message(content)
        assert "[link](https://example.com)" in result


class TestWeixinBlankMessagePrevention:
    """Regression tests for the blank-bubble bugs.

    Three separate guards now prevent a blank WeChat message from ever being
    dispatched:

    1. ``_split_text_for_weixin_delivery("")`` returns ``[]`` — not ``[""]``.
    2. ``send()`` filters out empty/whitespace-only chunks before calling
       ``_send_text_chunk``.
    3. ``_send_message()`` raises ``ValueError`` for empty text as a last-resort
       safety net.
    """


    def test_split_text_returns_empty_list_for_empty_string_split_per_line(self):
        adapter = WeixinAdapter(
            PlatformConfig(
                enabled=True,
                extra={
                    "account_id": "acct",
                    "token": "test-tok",
                    "split_multiline_messages": True,
                },
            )
        )
        assert adapter._split_text("") == []




class TestWeixinMediaBuilder:
    """Media builder uses base64(hex_key), not base64(raw_bytes) for aes_key."""


    def test_voice_builder_for_audio_files_uses_file_attachment_type(self):
        adapter = _make_adapter()
        media_type, builder = adapter._outbound_media_builder("note.mp3")
        assert media_type == weixin.MEDIA_FILE

        item = builder(
            encrypt_query_param="eq",
            aes_key_for_api="fakekey",
            ciphertext_size=512,
            plaintext_size=500,
            filename="note.mp3",
            rawfilemd5="abc",
        )
        assert item["type"] == weixin.ITEM_FILE
        assert item["file_item"]["file_name"] == "note.mp3"


class TestWeixinSendImageFileParameterName:
    """Regression test for send_image_file parameter name mismatch.

    The gateway calls send_image_file(chat_id=..., image_path=...) but the
    WeixinAdapter previously used 'path' as the parameter name, causing
    image sending to fail. This test ensures the interface stays correct.
    """

    @patch.object(WeixinAdapter, "send_document", new_callable=AsyncMock)
    def test_send_image_file_uses_image_path_parameter(self, send_document_mock):
        """Verify send_image_file accepts image_path and forwards to send_document."""
        adapter = _make_adapter()
        adapter._session = object()
        adapter._send_session = adapter._session
        adapter._token = "test-token"

        send_document_mock.return_value = weixin.SendResult(success=True, message_id="test-id")

        # This is the call pattern used by gateway/run.py extract_media
        result = asyncio.run(
            adapter.send_image_file(
                chat_id="wxid_test123",
                image_path="/tmp/test_image.png",
                caption="Test caption",
                metadata={"thread_id": "thread-123"},
            )
        )

        assert result.success is True
        send_document_mock.assert_awaited_once_with(
            chat_id="wxid_test123",
            file_path="/tmp/test_image.png",
            caption="Test caption",
            metadata={"thread_id": "thread-123"},
        )


class TestWeixinVoiceSending:
    def _connected_adapter(self) -> WeixinAdapter:
        adapter = _make_adapter()
        adapter._session = object()
        adapter._send_session = adapter._session
        adapter._token = "test-token"
        adapter._base_url = "https://weixin.example.com"
        adapter._token_store.get = lambda account_id, chat_id: "ctx-token"
        return adapter


    @patch.object(weixin, "_api_post", new_callable=AsyncMock)
    @patch.object(weixin, "_upload_ciphertext", new_callable=AsyncMock)
    @patch.object(weixin, "_get_upload_url", new_callable=AsyncMock)
    def test_send_file_sets_voice_metadata_for_silk_payload(
        self,
        get_upload_url_mock,
        upload_ciphertext_mock,
        api_post_mock,
        tmp_path,
    ):
        adapter = self._connected_adapter()
        silk = tmp_path / "voice.silk"
        silk.write_bytes(b"\x02#!SILK_V3\x01\x00")
        get_upload_url_mock.return_value = {"upload_full_url": "https://cdn.example.com/upload"}
        upload_ciphertext_mock.return_value = "enc-q"
        api_post_mock.return_value = {"success": True}

        asyncio.run(adapter._send_file("wxid_test123", str(silk), ""))

        payload = api_post_mock.await_args.kwargs["payload"]
        voice_item = payload["msg"]["item_list"][0]["voice_item"]
        assert voice_item.get("playtime", 0) == 0
        assert voice_item["encode_type"] == 6
        assert voice_item["sample_rate"] == 24000
        assert voice_item["bits_per_sample"] == 16


class TestIsStaleSessionRet:
    """Regression test for #17228: distinguish stale-session ret=-2 from rate-limit ret=-2."""


    def test_ret_minus_2_with_freq_limit_is_not_stale(self):
        # Genuine rate limit — must NOT be treated as stale session.
        assert weixin._is_stale_session_ret(-2, None, "freq limit") is False




class TestWeixinContentDedup:
    """Regression tests for Issue #16182 — upstream API sends duplicate content
    with different message_ids, bypassing message_id deduplication.
    """

    def test_duplicate_content_with_different_message_ids_is_dropped(self):
        adapter = _make_adapter()
        adapter._poll_session = object()
        adapter.handle_message = AsyncMock()
        # Tighten the text-debounce delay so the flush completes quickly.
        adapter._text_batch_delay_seconds = 0.05
        adapter._text_batch_split_delay_seconds = 0.05

        base_msg = {
            "from_user_id": "wxid_user1",
            "item_list": [{"type": 1, "text_item": {"text": "hello world"}}],
        }

        async def _drive():
            # Both inbound messages share the same event loop so the debounce
            # task created by the first one survives to be flushed.
            await adapter._process_message({**base_msg, "message_id": "msg-1"})
            await adapter._process_message({**base_msg, "message_id": "msg-2"})
            # Wait out the quiet period so the buffered text batch flushes.
            await asyncio.sleep(0.2)

        asyncio.run(_drive())

        # Content-dedup drops the second (duplicate) message before it is even
        # enqueued, so only one combined dispatch reaches handle_message.
        assert adapter.handle_message.await_count == 1
        event = adapter.handle_message.await_args[0][0]
        assert event.text == "hello world"


class TestWeixinTextDebounce:
    """Text-debounce batching for rapid multi-message bursts (issue #35301).

    Delays are read from ``config.extra`` (config.yaml), not env vars.
    """


    def test_batch_delays_overridden_via_config_extra(self):
        adapter = WeixinAdapter(
            PlatformConfig(
                enabled=True,
                token="test-token",
                extra={
                    "account_id": "test-account",
                    "text_batch_delay_seconds": "0.5",
                    "text_batch_split_delay_seconds": 1.5,
                },
            )
        )
        assert adapter._text_batch_delay_seconds == 0.5
        assert adapter._text_batch_split_delay_seconds == 1.5


class _StubResponse:
    def __init__(self, *, status=200, body="{}", delay=0.0):
        self.status = status
        self.ok = 200 <= status < 300
        self._body = body
        self._delay = delay

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False

    async def text(self):
        if self._delay:
            await asyncio.sleep(self._delay)
        return self._body


class _StubSession:
    """Records request kwargs and returns a configurable async-CM response.

    Unlike aiohttp.ClientSession it installs no TimerContext, so it cannot
    reproduce aiohttp's cross-loop crash directly; these tests instead pin the
    observable contract of the asyncio.wait_for migration.
    """

    def __init__(self, response):
        self._response = response
        self.post_calls = []
        self.get_calls = []

    def post(self, url, **kwargs):
        self.post_calls.append((url, kwargs))
        return self._response

    def get(self, url, **kwargs):
        self.get_calls.append((url, kwargs))
        return self._response


class TestWeixinApiTimeout:


    def test_get_updates_returns_empty_sentinel_on_timeout(self):
        # wait_for raises asyncio.TimeoutError, which _get_updates swallows into
        # an empty long-poll batch rather than propagating.
        session = _StubSession(_StubResponse(delay=1.0))
        result = asyncio.run(
            weixin._get_updates(
                session,
                base_url="https://weixin.example.com",
                token="tok",
                sync_buf="buf-123",
                timeout_ms=1,
            )
        )
        assert result == {"ret": 0, "msgs": [], "get_updates_buf": "buf-123"}


class TestWeixinPollLoopSyncBuf:
    """The long-poll cursor write (fsync + rename) must not run on the event loop."""

    def _run_polls(self, monkeypatch, buffers):
        import threading

        adapter = _make_adapter()
        adapter._running = True
        adapter._poll_session = Mock()
        responses = iter(buffers)
        saves = []

        async def _get_updates(*args, **kwargs):
            try:
                return {"ret": 0, "msgs": [], "get_updates_buf": next(responses)}
            except StopIteration:
                adapter._running = False
                return {"ret": 0, "msgs": []}

        def _save(hermes_home, account_id, sync_buf):
            saves.append((sync_buf, threading.get_ident()))

        monkeypatch.setattr(weixin, "_get_updates", _get_updates)
        monkeypatch.setattr(weixin, "_load_sync_buf", lambda *a: "buf-0")
        monkeypatch.setattr(weixin, "_save_sync_buf", _save)

        async def scenario():
            await adapter._poll_loop()
            return threading.get_ident()

        return saves, asyncio.run(scenario())

    def test_cursor_write_runs_off_the_loop_thread(self, monkeypatch):
        saves, loop_thread = self._run_polls(monkeypatch, ["buf-1"])
        assert [buf for buf, _ in saves] == ["buf-1"]
        assert all(thread != loop_thread for _, thread in saves)

    def test_unchanged_cursor_is_not_rewritten(self, monkeypatch):
        # Empty long-polls (and the timeout sentinel) echo the current buffer back.
        saves, _ = self._run_polls(monkeypatch, ["buf-0", "buf-1", "buf-1", "buf-2"])
        assert [buf for buf, _ in saves] == ["buf-1", "buf-2"]


class TestWeixinVoiceAlwaysDownloaded:
    """Regression tests for #27300: when WeChat (Weixin) returns a
    ``voice_item.text`` (Tencent Cloud's STT) we must still download
    the raw audio and route it through Hermes' own STT pipeline.

    Non-Chinese users currently see garbled transcriptions because the
    existing code short-circuits in two places: the voice download
    returns ``None`` whenever Tencent provided *any* text (even
    incorrect), and ``_extract_text`` returns that text as the message
    body. The fix is to always download and never return Tencent's
    text — the central STT pipeline in ``gateway/run.py`` produces
    the actual body from the downloaded audio.
    """

    def _make_voice_item(self, text: str = "") -> dict:
        """Build a minimal voice item with media + optional Tencent text."""
        return {
            "type": weixin.ITEM_VOICE,
            "voice_item": {
                "text": text,
                "media": {
                    "encrypt_query_param": "q",
                    "aes_key": "a" * 32,
                    "full_url": "https://example.invalid/voice.silk",
                },
            },
        }




    @pytest.mark.asyncio
    async def test_collect_media_includes_voice_when_tencent_text_set(self, tmp_path, monkeypatch):
        """#27300 INTEGRATION: ``_collect_media`` should add a ``.silk``
        path to ``media_paths`` even when Tencent returned text, so the
        central STT pipeline can re-transcribe. Currently the
        short-circuit in the voice download means the audio is never
        downloaded, and the message body is whatever Tencent wrote
        (garbled for non-Chinese audio).
        """
        adapter = _make_adapter()
        adapter._cdn_base_url = "https://example.invalid"
        adapter._poll_session = Mock()

        monkeypatch.setattr(weixin, "cache_audio_from_bytes_async",
                            AsyncMock(side_effect=lambda data, ext: str(tmp_path / f"voice.{ext.lstrip('.')}")))

        async def _fake_download(session, *, cdn_base_url, encrypted_query_param,
                                 aes_key_b64, full_url, timeout_seconds):
            return b"\\x00FAKE"

        monkeypatch.setattr(weixin, "_download_and_decrypt_media", _fake_download)

        media_paths: list = []
        media_types: list = []
        item = self._make_voice_item(text="какой-то текст")
        await adapter._collect_media(item, media_paths, media_types)

        assert len(media_paths) == 1, (
            "_collect_media dropped the voice attachment because "
            "voice_item.text was set — Hermes' STT never gets a "
            "chance to re-transcribe (#27300)."
        )
        assert media_types == ["audio/silk"]


class TestWeixinVoiceGatewayHandoff:
    """#27300 integration-level regression: the routing fix must not only
    download the audio and drop Tencent's text at the adapter level — the
    inbound voice item must surface as a VOICE ``MessageEvent`` carrying the
    ``audio/silk`` media, and that event must reach the runner's central STT
    pipeline (``_enrich_message_with_transcription``) instead of being trusted
    as already-transcribed text. This covers the gateway-runner handoff that the
    adapter-only tests above do not exercise.
    """

    def _inbound_voice_message(self, text: str) -> dict:
        return {
            "from_user_id": "user-123",
            "to_user_id": "test-account",
            "message_id": "msg-voice-1",
            "msg_type": 1,
            "item_list": [
                {
                    "type": weixin.ITEM_VOICE,
                    "voice_item": {
                        "text": text,
                        "media": {
                            "encrypt_query_param": "q",
                            "aes_key": "a" * 32,
                            "full_url": "https://example.invalid/voice.silk",
                        },
                    },
                }
            ],
        }


    @pytest.mark.asyncio
    async def test_voice_event_body_is_not_tencent_text(self, tmp_path, monkeypatch):
        """The VOICE event handed to the runner must NOT carry Tencent's STT
        text as its body — the central pipeline's transcript replaces it.
        """
        adapter = _make_adapter()
        adapter._poll_session = Mock()
        adapter._token = None
        adapter._cdn_base_url = "https://example.invalid"

        monkeypatch.setattr(weixin, "cache_audio_from_bytes_async",
                            AsyncMock(side_effect=lambda data, ext: str(tmp_path / f"voice.{ext.lstrip('.')}")))
        async def _fake_download(*a, **k):
            return b"\x00\x01FAKE_SILK"
        monkeypatch.setattr(weixin, "_download_and_decrypt_media", _fake_download)

        captured = {}

        async def _capture(event):
            captured["event"] = event

        adapter.handle_message = _capture

        tencent_text = "garbled English phonemes for a Russian voice"
        await adapter._process_message(self._inbound_voice_message(tencent_text))

        assert "event" in captured
        event = captured["event"]
        # The text field must be empty (Tencent text dropped) so the runner
        # has no pre-filled body and routes the audio to STT.
        assert event.text != tencent_text, (
            "VOICE event body leaked Tencent's STT text — runner would trust "
            "the wrong transcript instead of re-transcribing (#27300)."
        )


def test_register_declares_weixin_platform_entry():
    """Weixin ships as a bundled platform plugin: register() wires the adapter, setup, and the
    out-of-process sender that core used to hard-code (_BUILTIN_ADAPTERS / _send_weixin / _setup_weixin)."""
    captured = {}

    class _Ctx:
        def register_platform(self, **kwargs):
            captured.update(kwargs)

    weixin.register(_Ctx())
    assert captured["name"] == "weixin" and captured["label"] == "Weixin / WeChat" and captured["emoji"] == "💬"
    assert captured["adapter_factory"] is WeixinAdapter
    assert captured["check_fn"] is weixin.check_weixin_requirements
    assert captured["setup_fn"] is weixin.interactive_setup
    assert captured["standalone_sender_fn"] is weixin._standalone_send
    assert captured["required_env"] == ["WEIXIN_ACCOUNT_ID", "WEIXIN_TOKEN"]
    assert (captured["allowed_users_env"], captured["allow_all_env"], captured["cron_deliver_env_var"]) == (
        "WEIXIN_ALLOWED_USERS", "WEIXIN_ALLOW_ALL_USERS", "WEIXIN_HOME_CHANNEL")
    assert captured["install_hint"] == "Weixin: aiohttp/cryptography not installed"
    assert captured["max_message_length"] == 0 and captured["allow_update_command"] is True


def test_is_connected_requires_account_and_token(monkeypatch):
    for name in ("WEIXIN_ACCOUNT_ID", "WEIXIN_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    from gateway.config import PlatformConfig
    assert weixin._is_connected(PlatformConfig(enabled=True, token="t", extra={"account_id": "a"}))
    assert not weixin._is_connected(PlatformConfig(enabled=True, token="t"))
    assert not weixin._is_connected(PlatformConfig(enabled=True, extra={"account_id": "a"}))
