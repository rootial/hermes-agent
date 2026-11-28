"""Desktop/TUI model and reasoning picks on a messaging chat (#141152).

``session.mutate`` ``model`` / ``reasoning`` on a Telegram chat a viewer opened was refused with
``runtime_coordination_required`` (only LOCAL sessions have a frozen policy), and the reasoning pill
never got a level. The pick is the chat's own ``/model`` / ``/reasoning`` override, so the chat's next
turn runs it and every viewer reads it back, also when the chat was compressed and the viewer named
the compression segment. Real GatewayRunner, SessionAuthority and SQLite store.
"""
import pytest

from gateway.run import GatewayRunner
from persistence.conversation.lineage import CompressionChild
from persistence.conversation.messages import NewMessage
from tests.fixtures.storage_holder import raw_holder
from tests.fixtures.storage_seed import seed_messages


@pytest.fixture(autouse=True)
def _home(tmp_path, monkeypatch):
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))


async def _compressed_chat(tmp_path):
    """A Telegram chat compressed once; the viewer resumes it by its segment id, as history pickers do."""
    import json
    from gateway.config import GatewayConfig, Platform
    from gateway.session import SessionSource
    from gateway.session_authority import initialize_session_authority
    from gateway.session_controls import AuthorityConnection
    runner = GatewayRunner(GatewayConfig())
    authority = await initialize_session_authority(runner, profile_id='default', instance_id='owner')
    source = SessionSource(platform=Platform.TELEGRAM, chat_id='4242', user_id='u-4242', chat_type='dm')
    root = authority.register(source).session_id
    route = runner.session_store._generate_session_key(source)
    db = authority.persistence
    seed_messages(db, root, {'role': 'user', 'content': 'first'})
    db.lineage.publish_compression_child(root, CompressionChild(session_id='seg-1', source='telegram'),
                                         [NewMessage.from_live({'role': 'user', 'content': 'summary'})],
                                         require_compression_lease=False)
    assert runner.session_store.advance_compression_session(route, root, 'seg-1') is not None
    db.routing.record_session_peer('seg-1', source='telegram', user_id=source.user_id, session_key=route,
                                   chat_id=source.chat_id, chat_type='dm', origin_json=json.dumps(source.to_dict()))
    # The segment's own fences moved on (its turns ran there); the viewer holds the mount's.
    raw_holder(db)._execute_write(lambda conn: conn.execute(
        "UPDATE sessions SET runtime_revision=7, runtime_generation=3 WHERE id='seg-1'"))
    viewer = AuthorityConnection(authority, object(), {
        'provider': 'local', 'user_id': 'viewer', 'profile_id': 'default', 'instance_id': 'owner',
        'capabilities': ['session:read', 'session:control']})
    resumed = await viewer.dispatch({'id': 1, 'method': 'session.resume', 'params': {'session_id': 'seg-1'}})
    assert resumed.get('result', {}).get('session_id') == root, resumed
    return runner, source, route, viewer, root, resumed['result']


def _mutate(sid, fences, operation, payload, request_id):
    return {'id': request_id, 'method': 'session.mutate', 'params': {
        'session_id': sid, 'request_id': request_id, 'operation': operation, 'payload': payload,
        'expected_revision': fences['revision'], 'expected_generation': fences['execution_generation']}}


@pytest.mark.asyncio
async def test_a_reasoning_pick_on_a_compressed_messaging_chat_is_the_chats_next_turn_level(tmp_path):
    runner, source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    try:
        before = await viewer.dispatch({'id': 2, 'method': 'session.info', 'params': {'session_id': root}})
        assert isinstance(before.get('result', {}).get('reasoning_effort'), str), before  # the pill resolves

        picked = await viewer.dispatch(_mutate('seg-1', fences, 'reasoning', {'effort': 'high'}, 'pick-high'))

        assert picked.get('result', {}).get('effort') == 'high', picked
        level = runner._resolve_session_reasoning_config(source=source, session_key=route, model='')
        assert level and level.get('effort') == 'high', level
        info = await viewer.dispatch({'id': 3, 'method': 'session.info', 'params': {'session_id': root}})
        assert info['result']['reasoning_effort'] == 'high', info
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_a_model_pick_on_a_messaging_chat_is_the_chats_next_turn_model(tmp_path, monkeypatch):
    from hermes_cli import model_selection_guards, model_switch
    monkeypatch.setattr(model_switch, 'switch_model', lambda **k: model_switch.ModelSwitchResult(
        success=True, new_model=k['raw_input'], target_provider='custom', base_url='http://127.0.0.1:9/v1'))
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])
    runner, source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    try:
        picked = await viewer.dispatch(_mutate(root, fences, 'model', {'model': 'picked', 'reasoning': 'low'}, 'pick'))

        assert picked.get('result', {}).get('model') == 'picked', picked
        assert runner._session_model_override(route)['model'] == 'picked'
        assert runner.session_store.get_model_override(route)['model'] == 'picked'  # survives a restart
        level = runner._resolve_session_reasoning_config(source=source, session_key=route, model='picked')
        assert level and level.get('effort') == 'low', level
        info = await viewer.dispatch({'id': 3, 'method': 'session.info', 'params': {'session_id': root}})
        assert (info['result']['model'], info['result']['reasoning_effort']) == ('picked', 'low'), info
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_a_messaging_pick_is_fenced_by_its_receipt_and_revision(tmp_path):
    """An exact retry of an older pick answers its stored receipt (the chat keeps the newer level); a
    reused request id with another payload and a retry on stale fences are refused, as on LOCAL."""
    runner, source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    try:
        first = await viewer.dispatch(_mutate(root, fences, 'reasoning', {'effort': 'high'}, 'pick-a'))
        assert first['result']['revision'] == fences['revision'] + 1, first
        second = await viewer.dispatch(_mutate(root, first['result'], 'reasoning', {'effort': 'low'}, 'pick-b'))
        assert second['result']['revision'] == fences['revision'] + 2, second

        retried = await viewer.dispatch(_mutate(root, fences, 'reasoning', {'effort': 'high'}, 'pick-a'))

        assert retried.get('result') == first['result'], retried
        level = runner._resolve_session_reasoning_config(source=source, session_key=route, model='')
        assert level and level.get('effort') == 'low', level
        reused = await viewer.dispatch(_mutate(root, fences, 'reasoning', {'effort': 'medium'}, 'pick-a'))
        assert reused.get('error', {}).get('data', {}).get('reason') == 'admission_conflict', reused
        stale = await viewer.dispatch(_mutate(root, fences, 'reasoning', {'effort': 'medium'}, 'pick-c'))
        assert stale.get('error', {}).get('data', {}).get('reason') == 'revision_conflict', stale
        level = runner._resolve_session_reasoning_config(source=source, session_key=route, model='')
        assert level.get('effort') == 'low', level
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_a_cold_model_pick_resolves_against_the_chats_saved_provider(tmp_path, monkeypatch):
    """After a restart the chat's /model override lives only in the session store: a bare model pick
    resolves against that saved provider and base URL and keeps them, not config.yaml's provider."""
    from hermes_cli import model_selection_guards, model_switch
    seen = {}

    def switch(**k):
        seen.update(k)
        return model_switch.ModelSwitchResult(success=True, new_model=k['raw_input'],
                                              target_provider=k['current_provider'], base_url=k['current_base_url'])
    monkeypatch.setattr(model_switch, 'switch_model', switch)
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])
    runner, _source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    saved = {'model': 'saved-model', 'provider': 'custom', 'base_url': 'http://127.0.0.1:9/v1'}
    runner.session_store.set_model_override(route, saved)
    assert runner._session_model_override(route) is None  # on disk only, as after a restart
    try:
        picked = await viewer.dispatch(_mutate(root, fences, 'model', {'model': 'picked'}, 'cold-pick'))

        assert picked.get('result', {}).get('model') == 'picked', picked
        assert (seen['current_provider'], seen['current_base_url']) == ('custom', 'http://127.0.0.1:9/v1'), seen
        stored = runner.session_store.get_model_override(route)
        assert (stored['model'], stored['provider'], stored['base_url']) == ('picked', 'custom', 'http://127.0.0.1:9/v1')
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_a_messaging_chats_effort_wire_is_clamped_for_its_api_mode(tmp_path, monkeypatch):
    """A chat on the Codex app-server route displays ``ultra`` on the wire, as that route sends it;
    clamping without the route's api_mode showed ``max``."""
    import gateway.run as gateway_run
    monkeypatch.setattr(gateway_run, '_hermes_home', tmp_path)
    (tmp_path / 'config.yaml').write_text(
        'model:\n  default: gpt-5.6\n  provider: openai-codex\n  api_mode: codex_app_server\n')
    runner, _source, _route, viewer, root, fences = await _compressed_chat(tmp_path)
    try:
        picked = await viewer.dispatch(_mutate(root, fences, 'reasoning', {'effort': 'ultra'}, 'pick-ultra'))
        assert picked.get('result', {}).get('effort') == 'ultra', picked

        info = await viewer.dispatch({'id': 3, 'method': 'session.info', 'params': {'session_id': root}})

        assert (info['result']['model'], info['result']['reasoning_effort_wire']) == ('gpt-5.6', 'ultra'), info
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_messaging_resume_and_info_report_standing_route_over_fallback_agent(tmp_path, monkeypatch):
    """``session.resume`` on a messaging chat returns a lightweight standing-route ``info`` (model,
    provider, effort) validating against ``CanonicalSnapshot``, even when a cached/running agent ran a
    429 fallback model or in-memory override was cleared after restart."""
    from types import SimpleNamespace
    import gateway.run as gateway_run
    from tui_gateway.contracts.canonical_sessions import CanonicalSnapshot

    monkeypatch.setattr(gateway_run, '_hermes_home', tmp_path)
    (tmp_path / 'config.yaml').write_text(
        'model:\n  default: group/owl\n  provider: magpie\n'
        'providers:\n  magpie:\n    base_url: http://127.0.0.1:3425/v1\n    api_mode: chat_completions\n'
    )
    runner, _source, route, viewer, root, resumed = await _compressed_chat(tmp_path)
    try:
        # Initial resume already carries standing model + provider and satisfies the strict schema.
        CanonicalSnapshot.model_validate(resumed)
        assert (resumed['info']['model'], resumed['info']['provider']) == ('group/owl', 'magpie'), resumed['info']

        # Persisted override wins even if a running/cached agent is on a 429 fallback model.
        runner.session_store.set_model_override(route, {
            'model': 'group/vision-verify', 'provider': 'magpie', 'base_url': 'http://127.0.0.1:3425/v1'})
        runner._session_model_overrides.pop(route, None)
        fallback_agent = SimpleNamespace(model='group/report', provider='custom',
                                         base_url='http://127.0.0.1:3425/v1/', api_mode='chat_completions')
        monkeypatch.setattr(runner, '_resident_agent_for', lambda key: fallback_agent if key == route else None)

        warm = await viewer.dispatch({'id': 2, 'method': 'session.resume', 'params': {'session_id': root, 'omit_messages': True}})
        CanonicalSnapshot.model_validate(warm['result'])
        assert (warm['result']['info']['model'], warm['result']['info']['provider']) == (
            'group/vision-verify', 'magpie'), warm['result']['info']

        info = await viewer.dispatch({'id': 3, 'method': 'session.info', 'params': {'session_id': root}})
        assert (info['result']['model'], info['result']['provider']) == (
            'group/vision-verify', 'magpie'), info['result']
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_messaging_pick_publishes_fenced_session_info_and_updated_and_clears_once_restore(tmp_path, monkeypatch):
    """A committed messaging pick stamps its ``session.info`` frame with epoch/generation (without
    admission_id or running) so Desktop's execution fence accepts idle and active updates, emits
    ``session.updated`` with the new revision for peer viewers, and clears any armed ``--once`` restore."""
    from types import SimpleNamespace
    from gateway.session_controls import AuthorityConnection
    from hermes_cli import model_selection_guards, model_switch

    monkeypatch.setattr(model_switch, 'switch_model', lambda **k: model_switch.ModelSwitchResult(
        success=True, new_model=k['raw_input'], target_provider=k.get('explicit_provider') or 'magpie',
        base_url='http://127.0.0.1:3425/v1'))
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])
    runner, _source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    frames = []

    class RecordingTransport:
        def write(self, frame):
            frames.append(frame)
            return True

    peer = AuthorityConnection(viewer.authority, RecordingTransport(), {
        'provider': 'local', 'user_id': 'peer', 'profile_id': 'default', 'instance_id': 'owner',
        'capabilities': ['session:read', 'session:control']})
    try:
        peer_resume = await peer.dispatch({'id': 10, 'method': 'session.resume', 'params': {'session_id': root}})
        assert peer_resume['result']['session_id'] == root

        # Arm a pending --once restore and simulate an active execution stamp with admission_id.
        runner._claim_one_turn_restore(route, {'model': 'old-model', 'provider': 'magpie'})
        live = viewer.authority.sessions[root]
        active_stamp = {'authority_epoch': viewer.authority.epoch, 'execution_generation': fences['execution_generation'],
                        'admission_id': 'adm-live'}
        live.event_stream.execution = dict(active_stamp)
        frames.clear()

        picked = await viewer.dispatch(_mutate(
            root, fences, 'model', {'model': 'group/owl', 'provider': 'magpie'}, 'pick-owl'))
        assert picked['result']['model'] == 'group/owl', picked
        assert picked['result']['provider'] == 'magpie', picked

        # Pending --once restore was cleared and shared stream.execution stayed untouched.
        assert runner._peek_session_state(route).conversation.one_turn_restore is None
        assert live.event_stream.execution == active_stamp

        info_frames = [f['params'] for f in frames if f.get('params', {}).get('type') == 'session.info']
        updated_frames = [f['params'] for f in frames if f.get('params', {}).get('type') == 'session.updated']
        assert len(info_frames) == 1, frames
        assert info_frames[0]['authority_epoch'] == viewer.authority.epoch
        assert info_frames[0]['execution_generation'] == fences['execution_generation']
        assert 'admission_id' not in info_frames[0]
        assert 'running' not in info_frames[0]['payload']
        assert (info_frames[0]['payload']['model'], info_frames[0]['payload']['provider']) == ('group/owl', 'magpie')
        assert len(updated_frames) == 1 and updated_frames[0]['payload']['revision'] == picked['result']['revision']
    finally:
        await peer.close()
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_messaging_pick_conflict_before_commit_does_not_mutate_route(tmp_path, monkeypatch):
    """If a concurrent turn settlement advances ``runtime_revision`` between prepare and commit,
    ``apply_chat_pick`` refuses with ``revision_conflict`` and leaves the chat's standing override intact."""
    from hermes_cli import model_selection_guards, model_switch

    runner, _source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    runner.session_store.set_model_override(route, {'model': 'initial-model', 'provider': 'magpie'})

    def racing_switch(**k):
        # Simulate turn settlement advancing the mount's revision while model resolution runs.
        raw_holder(viewer.authority.persistence)._execute_write(
            lambda conn: conn.execute("UPDATE sessions SET runtime_revision=runtime_revision+1 WHERE id=?", (root,)))
        return model_switch.ModelSwitchResult(
            success=True, new_model=k['raw_input'], target_provider='magpie', base_url='http://127.0.0.1:3425/v1')

    monkeypatch.setattr(model_switch, 'switch_model', racing_switch)
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])
    try:
        conflict = await viewer.dispatch(_mutate(
            root, fences, 'model', {'model': 'conflicting-model', 'provider': 'magpie'}, 'race-pick'))
        assert conflict.get('error', {}).get('data', {}).get('reason') == 'revision_conflict', conflict
        assert runner.session_store.get_model_override(route)['model'] == 'initial-model'
        assert (runner._session_model_override(route) or {}).get('model') in (None, 'initial-model')
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_messaging_route_info_honors_openai_runtime_and_provider_only_channel_override(tmp_path, monkeypatch):
    """``messaging_route_info`` mirrors ``model.openai_runtime: codex_app_server``, keeps config's
    model on a provider-only channel override (matching ``_resolve_channel_runtime``), and does not
    leak ``api_mode`` across providers."""
    from types import SimpleNamespace
    import gateway.run as gateway_run
    from gateway.session_messaging_picks import messaging_route_info

    monkeypatch.setattr(gateway_run, '_hermes_home', tmp_path)
    (tmp_path / 'config.yaml').write_text(
        'model:\n  default: gpt-5.6\n  provider: openai-codex\n  openai_runtime: codex_app_server\n'
        'providers:\n'
        '  alt:\n'
        '    base_url: http://127.0.0.1:3425/v1\n'
        '    api_mode: chat_completions\n'
        '    default_model: alt/default-model\n'
    )
    runner, _source, _route, viewer, root, fences = await _compressed_chat(tmp_path)
    try:
        picked = await viewer.dispatch(_mutate(root, fences, 'reasoning', {'effort': 'ultra'}, 'pick-ultra'))
        assert picked['result']['effort'] == 'ultra'
        live = viewer.authority.sessions[root]

        # model.openai_runtime: codex_app_server keeps `ultra` on the wire even without explicit api_mode.
        codex_info = messaging_route_info(runner, live)
        assert (codex_info['model'], codex_info['provider'], codex_info['reasoning_effort_wire']) == (
            'gpt-5.6', 'openai-codex', 'ultra'), codex_info

        # Provider-only channel override keeps config's model (matching _resolve_channel_runtime)
        # while switching provider and api_mode without inheriting codex_app_server.
        monkeypatch.setattr(runner, '_channel_override_for',
                            lambda _s: SimpleNamespace(model='', provider='alt'))
        alt_info = messaging_route_info(runner, live)
        assert (alt_info['model'], alt_info['provider']) == ('gpt-5.6', 'alt'), alt_info
        assert alt_info['reasoning_effort_wire'] == 'max', alt_info
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_messaging_model_reset_clears_override_and_publishes_default(tmp_path, monkeypatch):
    """``/model reset`` through ``session.mutate`` resolves via ``agent.i18n``, clears both memory
    and persisted overrides, and publishes the default route."""
    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, '_hermes_home', tmp_path)
    (tmp_path / 'config.yaml').write_text(
        'model:\n  default: group/owl\n  provider: magpie\n'
        'providers:\n  magpie:\n    base_url: http://127.0.0.1:3425/v1\n    api_mode: chat_completions\n'
    )
    runner, _source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    runner._session_model_overrides[route] = {'model': 'group/vision-verify', 'provider': 'magpie'}
    runner.session_store.set_model_override(route, {'model': 'group/vision-verify', 'provider': 'magpie'})
    try:
        res = await viewer.dispatch(_mutate(root, fences, 'model', {'model': 'reset'}, 'pick-reset'))
        assert 'result' in res, res
        assert (res['result']['model'], res['result']['provider']) == ('group/owl', 'magpie'), res['result']
        assert runner._session_model_override(route) is None
        assert runner.session_store.get_model_override(route) is None
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_messaging_pick_exact_retry_repairs_confirmed_same_model_provider_change_and_keeps_chat_reasoning(
    tmp_path, monkeypatch
):
    """Exact retry repairs an interrupted apply (including confirmed guarded switches and same-model
    provider changes) using the already-confirmed applier, while an exact retry of an already-applied
    reasoning pick never overwrites a later in-chat ``/reasoning`` change at the same revision."""
    from types import SimpleNamespace
    from hermes_cli import model_selection_guards, model_switch

    monkeypatch.setattr(model_switch, 'switch_model', lambda **k: model_switch.ModelSwitchResult(
        success=True, new_model=k['raw_input'], target_provider=k.get('explicit_provider') or 'b',
        base_url='http://127.0.0.1:9/v1'))
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [
        SimpleNamespace(kind='cost', title='cost', message='confirm pricey switch')])
    runner, source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    runner.session_store.set_model_override(route, {'model': 'same-model', 'provider': 'a', 'base_url': 'http://127.0.0.1:1/v1'})
    real_commit_fn = viewer.authority.persistence.runtime.commit_chat_pick
    fail_once = {'armed': True}

    def flaky_commit(*args, **kwargs):
        if fail_once['armed']:
            raise RuntimeError('transient sqlite failure')
        return real_commit_fn(*args, **kwargs)

    monkeypatch.setattr(viewer.authority.persistence.runtime, 'commit_chat_pick', flaky_commit)
    try:
        ask = await viewer.dispatch(_mutate(
            root, fences, 'model', {'model': 'same-model', 'provider': 'b'}, 'confirm-req'))
        assert ask['result']['status'] == 'confirmation_required', ask
        token = ask['result']['confirm']

        # First confirmed attempt fails atomically inside commit_chat_pick (same model, different provider):
        # memory, session_store, state.db routing, and revision all stay on 'a', so retry succeeds cleanly.
        with pytest.raises(RuntimeError, match='transient sqlite failure'):
            await viewer.dispatch(_mutate(
                root, fences, 'model', {'model': 'same-model', 'provider': 'b', 'confirm': token}, 'retry-confirmed'))
        assert runner.session_store.get_model_override(route)['provider'] == 'a'
        assert runner._session_model_override(route)['provider'] == 'a'
        from gateway.session_contract import SessionRef
        assert viewer.authority._handle(SessionRef(viewer.authority.profile_id, root)).revision == fences['revision']

        # Exact retry commits atomically without re-triggering confirmation guard.
        fail_once['armed'] = False
        repaired = await viewer.dispatch(_mutate(
            root, fences, 'model', {'model': 'same-model', 'provider': 'b', 'confirm': token}, 'retry-confirmed'))
        assert (repaired['result']['model'], repaired['result']['provider']) == ('same-model', 'b'), repaired
        assert runner.session_store.get_model_override(route)['provider'] == 'b'

        # Completed model pick followed by in-chat /model override at the same revision:
        # exact retry replays receipt without touching the newer in-chat override.
        runner.session_store.set_model_override(route, {'model': 'in-chat-model', 'provider': 'c', 'base_url': 'http://127.0.0.1:2/v1'})
        runner._session_model_overrides[route] = {'model': 'in-chat-model', 'provider': 'c', 'base_url': 'http://127.0.0.1:2/v1'}
        replayed = await viewer.dispatch(_mutate(
            root, fences, 'model', {'model': 'same-model', 'provider': 'b', 'confirm': token}, 'retry-confirmed'))
        assert replayed['result'] == repaired['result']
        assert runner.session_store.get_model_override(route)['provider'] == 'c'
        assert runner._session_model_override(route)['provider'] == 'c'

        # Completed reasoning pick followed by in-chat /reasoning low (same mount revision):
        # exact retry of the old high pick must NOT revert low back to high.
        r1 = await viewer.dispatch(_mutate(root, repaired['result'], 'reasoning', {'effort': 'high'}, 'reason-hi'))
        assert r1['result']['effort'] == 'high'
        runner._apply_reasoning_selection(route, 'telegram', 'low')
        r1_retry = await viewer.dispatch(_mutate(root, repaired['result'], 'reasoning', {'effort': 'high'}, 'reason-hi'))
        assert r1_retry['result'] == r1['result']
        level = runner._resolve_session_reasoning_config(source=source, session_key=route, model='')
        assert level and level.get('effort') == 'low', level

        # If a concurrent turn settles before commit_chat_pick writes, the single transaction refuses
        # revision_conflict and leaves memory, session_store, and state.db completely untouched.
        def racing_commit(*args, **kwargs):
            raw_holder(viewer.authority.persistence)._execute_write(
                lambda conn: conn.execute("UPDATE sessions SET runtime_revision=runtime_revision+1 WHERE id=?", (root,)))
            return real_commit_fn(*args, **kwargs)

        monkeypatch.setattr(viewer.authority.persistence.runtime, 'commit_chat_pick', racing_commit)
        ask2 = await viewer.dispatch(_mutate(
            root, r1['result'], 'model', {'model': 'rolled-back', 'provider': 'd'}, 'confirm-rb'))
        token2 = ask2['result']['confirm']
        conflict = await viewer.dispatch(_mutate(
            root, r1['result'], 'model', {'model': 'rolled-back', 'provider': 'd', 'confirm': token2}, 'race-commit'))
        assert conflict.get('error', {}).get('data', {}).get('reason') == 'revision_conflict', conflict
        assert runner.session_store.get_model_override(route)['model'] == 'in-chat-model'
        assert runner._session_model_override(route)['model'] == 'in-chat-model'
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_messaging_pick_clears_once_restore_before_awaiting_persistence(tmp_path, monkeypatch):
    """An in-flight ``--once`` turn finalizer running while the atomic commit awaits cannot
    revert the standing model pick in memory or on disk."""
    import asyncio
    from hermes_cli import model_selection_guards, model_switch

    monkeypatch.setattr(model_switch, 'switch_model', lambda **k: model_switch.ModelSwitchResult(
        success=True, new_model=k['raw_input'], target_provider='magpie', base_url='http://127.0.0.1:3425/v1'))
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])
    runner, _source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    real_commit = viewer.authority.persistence.runtime.commit_chat_pick
    started = asyncio.Event()
    release = asyncio.Event()
    loop = asyncio.get_running_loop()

    def paused_commit(*args, **kwargs):
        loop.call_soon_threadsafe(started.set)
        asyncio.run_coroutine_threadsafe(release.wait(), loop).result(timeout=5)
        return real_commit(*args, **kwargs)

    monkeypatch.setattr(viewer.authority.persistence.runtime, 'commit_chat_pick', paused_commit)
    runner._session_model_overrides[route] = {'model': 'temporary-once', 'provider': 'magpie'}
    runner._claim_one_turn_restore(route, {'had_override': True, 'override': {'model': 'prior-model', 'provider': 'magpie'}})
    try:
        pick_task = asyncio.create_task(viewer.dispatch(_mutate(
            root, fences, 'model', {'model': 'picked-standing', 'provider': 'magpie'}, 'once-race')))
        await started.wait()
        # Simulate the in-flight --once turn's finally block running mid-commit.
        runner._restore_pending_one_turn_model_override(route)
        release.set()
        picked = await pick_task
        assert picked['result']['model'] == 'picked-standing', picked
        assert runner._session_model_override(route)['model'] == 'picked-standing'
        assert runner.session_store.get_model_override(route)['model'] == 'picked-standing'
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_api_server_session_keeps_chat_pick_routing(tmp_path):
    """``Platform.API_SERVER`` sessions have no frozen LOCAL policy and must stay routed through
    ``apply_chat_pick`` instead of failing with ``runtime_coordination_required``."""
    from gateway.config import GatewayConfig, Platform
    from gateway.session import SessionSource
    from gateway.session_authority import initialize_session_authority
    from gateway.session_controls import AuthorityConnection

    runner = GatewayRunner(GatewayConfig())
    authority = await initialize_session_authority(runner, profile_id='default', instance_id='owner')
    source = SessionSource(platform=Platform.API_SERVER, chat_id='api-chat-1', user_id='api-user', chat_type='dm')
    sid = authority.register(source).session_id
    viewer = AuthorityConnection(authority, object(), {
        'provider': 'local', 'user_id': 'viewer', 'profile_id': 'default', 'instance_id': 'owner',
        'capabilities': ['session:read', 'session:control']})
    try:
        resumed = await viewer.dispatch({'id': 1, 'method': 'session.resume', 'params': {'session_id': sid}})
        picked = await viewer.dispatch(_mutate(sid, resumed['result'], 'reasoning', {'effort': 'high'}, 'api-reason'))
        assert picked.get('result', {}).get('effort') == 'high', picked
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_concurrent_messaging_resume_does_not_regress_revision(tmp_path, monkeypatch):
    """If another viewer commits a pick while ``session.resume`` awaits transcript I/O, the resume
    reply carries the newer revision alongside the newer ``info`` instead of regressing CAS."""
    import asyncio
    from gateway import session_controls
    from gateway.session_controls import AuthorityConnection
    from hermes_cli import model_selection_guards, model_switch

    monkeypatch.setattr(model_switch, 'switch_model', lambda **k: model_switch.ModelSwitchResult(
        success=True, new_model=k['raw_input'], target_provider='magpie', base_url='http://127.0.0.1:3425/v1'))
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])
    runner, _source, _route, viewer, root, fences = await _compressed_chat(tmp_path)
    peer = AuthorityConnection(viewer.authority, object(), {
        'provider': 'local', 'user_id': 'peer', 'profile_id': 'default', 'instance_id': 'owner',
        'capabilities': ['session:read', 'session:control']})
    real_transcript = session_controls._resume_transcript
    in_transcript = asyncio.Event()
    resume_done = asyncio.Event()

    async def slow_transcript(*args, **kwargs):
        in_transcript.set()
        await resume_done.wait()
        return await real_transcript(*args, **kwargs)

    monkeypatch.setattr(session_controls, '_resume_transcript', slow_transcript)
    try:
        resume_task = asyncio.create_task(peer.dispatch({
            'id': 20, 'method': 'session.resume', 'params': {'session_id': root, 'omit_messages': True}}))
        await in_transcript.wait()
        picked = await viewer.dispatch(_mutate(
            root, fences, 'model', {'model': 'group/owl', 'provider': 'magpie'}, 'concurrent-pick'))
        resume_done.set()
        resumed = (await resume_task)['result']
        assert resumed['revision'] == picked['result']['revision'], (resumed['revision'], picked['result']['revision'])
        assert (resumed['info']['model'], resumed['info']['provider']) == ('group/owl', 'magpie'), resumed['info']
    finally:
        await peer.close()
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_refused_model_pick_never_leaks_to_peer_resume_sqlite_or_concurrent_reasoning(tmp_path, monkeypatch):
    """A model pick refused at ``commit_chat_pick`` must never expose ``refused-model`` to a
    concurrent peer ``session.resume``, never write ``refused-model`` to the compression tip's
    SQLite ``sessions.model``, never clobber a concurrent in-chat ``/reasoning`` change, and a
    refused standalone ``reasoning`` pick must never clear an armed ``--once`` restore."""
    import asyncio
    from gateway.session_controls import AuthorityConnection
    from hermes_cli import model_selection_guards, model_switch

    monkeypatch.setattr(model_switch, 'switch_model', lambda **k: model_switch.ModelSwitchResult(
        success=True, new_model=k['raw_input'], target_provider='magpie', base_url='http://127.0.0.1:3425/v1'))
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])
    runner, source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    runner.session_store.set_model_override(route, {'model': 'standing-model', 'provider': 'magpie'})
    runner._session_model_overrides.pop(route, None)
    runner._apply_reasoning_selection(route, 'telegram', 'medium')
    # Seed the compression tip's SQLite model column so we can verify it stays untouched on refusal.
    tip_entry = runner.session_store.get_or_create_session(source)
    await runner.persistence.aio.sessions.update_model(tip_entry.session_id, 'standing-model', provider='magpie')

    peer = AuthorityConnection(viewer.authority, object(), {
        'provider': 'local', 'user_id': 'peer', 'profile_id': 'default', 'instance_id': 'owner',
        'capabilities': ['session:read', 'session:control']})
    real_commit = viewer.authority.persistence.runtime.commit_chat_pick
    in_commit = asyncio.Event()
    release_commit = asyncio.Event()
    loop = asyncio.get_running_loop()

    def slow_conflicting_commit(*args, **kwargs):
        loop.call_soon_threadsafe(in_commit.set)
        asyncio.run_coroutine_threadsafe(release_commit.wait(), loop).result(timeout=5)
        raw_holder(viewer.authority.persistence)._execute_write(
            lambda conn: conn.execute("UPDATE sessions SET runtime_revision=runtime_revision+1 WHERE id=?", (root,)))
        return real_commit(*args, **kwargs)

    monkeypatch.setattr(viewer.authority.persistence.runtime, 'commit_chat_pick', slow_conflicting_commit)
    try:
        pick_task = asyncio.create_task(viewer.dispatch(_mutate(
            root, fences, 'model', {'model': 'refused-model', 'provider': 'magpie'}, 'refused-pick')))
        await in_commit.wait()

        # Peer resume while commit is pending must still see standing-model, never refused-model.
        peer_res = await peer.dispatch({'id': 30, 'method': 'session.resume', 'params': {'session_id': root, 'omit_messages': True}})
        assert peer_res['result']['info']['model'] == 'standing-model', peer_res['result']['info']
        # A cold turn rehydrating while commit is pending must also stay on standing-model.
        runner._rehydrate_session_model_override(route)
        assert runner._session_model_override(route)['model'] == 'standing-model'
        # In-chat /reasoning low arrives during commit wait.
        runner._apply_reasoning_selection(route, 'telegram', 'low')
        release_commit.set()

        conflict = await pick_task
        assert conflict.get('error', {}).get('data', {}).get('reason') == 'revision_conflict', conflict
        assert runner.session_store.get_model_override(route)['model'] == 'standing-model'
        # Tip session SQLite row was never dirtied with refused-model.
        tip_row = await runner.persistence.aio.sessions.get(tip_entry.session_id)
        assert tip_row.model == 'standing-model', tip_row.model
        # In-chat /reasoning low survived rollback untouched.
        level = runner._resolve_session_reasoning_config(source=source, session_key=route, model='')
        assert level and level.get('effort') == 'low', level

        # Standalone refused reasoning pick must not clear an armed --once restore.
        monkeypatch.setattr(viewer.authority.persistence.runtime, 'commit_chat_pick', real_commit)
        once_snap = {'had_override': True, 'override': {'model': 'standing-model', 'provider': 'magpie'}}
        runner._claim_one_turn_restore(route, once_snap)
        stale_reason = await viewer.dispatch(_mutate(root, fences, 'reasoning', {'effort': 'high'}, 'stale-reason'))
        assert stale_reason.get('error', {}).get('data', {}).get('reason') == 'revision_conflict', stale_reason
        assert runner._peek_session_state(route).conversation.one_turn_restore == once_snap
    finally:
        await peer.close()
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_compressed_segment_pick_emits_owner_session_id_in_session_updated(tmp_path):
    """A pick targeting a compression segment id emits ``session.updated`` addressed with
    ``payload.session_id == root`` so peer Desktop viewers adopt the bumped CAS revision."""
    from gateway.session_controls import AuthorityConnection

    runner, _source, _route, viewer, root, fences = await _compressed_chat(tmp_path)
    frames = []

    class RecordingTransport:
        def write(self, frame):
            frames.append(frame)
            return True

    peer = AuthorityConnection(viewer.authority, RecordingTransport(), {
        'provider': 'local', 'user_id': 'peer', 'profile_id': 'default', 'instance_id': 'owner',
        'capabilities': ['session:read', 'session:control']})
    try:
        peer_resume = await peer.dispatch({'id': 1, 'method': 'session.resume', 'params': {'session_id': root}})
        assert peer_resume['result']['session_id'] == root
        frames.clear()

        picked = await viewer.dispatch(_mutate('seg-1', fences, 'reasoning', {'effort': 'high'}, 'seg-pick'))
        assert picked['result']['session_id'] == 'seg-1'
        updated = [f['params'] for f in frames if f.get('params', {}).get('type') == 'session.updated']
        assert len(updated) == 1, frames
        assert updated[0]['session_id'] == root
        assert updated[0]['payload']['session_id'] == root
        assert updated[0]['payload']['revision'] == picked['result']['revision']

        # Peer adopts that revision and succeeds on its next mutation without revision_conflict.
        next_fences = {'revision': updated[0]['payload']['revision'], 'execution_generation': fences['execution_generation']}
        peer_pick = await peer.dispatch(_mutate(root, next_fences, 'reasoning', {'effort': 'low'}, 'peer-follow'))
        assert peer_pick.get('result', {}).get('effort') == 'low', peer_pick
    finally:
        await peer.close()
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_messaging_route_info_canonicalizes_chatgpt_alias_with_codex_app_server(tmp_path, monkeypatch):
    """``provider: chatgpt`` with ``model.openai_runtime: codex_app_server`` projects
    ``provider='openai-codex'`` and ``reasoning_effort_wire='ultra'`` matching actual turn routing."""
    import gateway.run as gateway_run
    from gateway.session_messaging_picks import messaging_route_info

    monkeypatch.setattr(gateway_run, '_hermes_home', tmp_path)
    (tmp_path / 'config.yaml').write_text(
        'model:\n  default: gpt-5.6\n  provider: chatgpt\n  openai_runtime: codex_app_server\n'
    )
    runner, _source, _route, viewer, root, fences = await _compressed_chat(tmp_path)
    try:
        picked = await viewer.dispatch(_mutate(root, fences, 'reasoning', {'effort': 'ultra'}, 'pick-ultra-chatgpt'))
        assert picked['result']['effort'] == 'ultra'
        info = messaging_route_info(runner, viewer.authority.sessions[root])
        assert (info['model'], info['provider'], info['reasoning_effort_wire']) == (
            'gpt-5.6', 'openai-codex', 'ultra'), info
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_api_server_warm_session_info_preserves_resident_agent_route(tmp_path, monkeypatch):
    """A warm ``Platform.API_SERVER`` session reports its resident agent's model, effort, and
    service tier rather than being overwritten by global ``config.yaml``."""
    from types import SimpleNamespace
    import gateway.run as gateway_run
    from gateway.config import GatewayConfig, Platform
    from gateway.session import SessionSource
    from gateway.session_authority import initialize_session_authority
    from gateway.session_controls import AuthorityConnection

    monkeypatch.setattr(gateway_run, '_hermes_home', tmp_path)
    (tmp_path / 'config.yaml').write_text('model:\n  default: gpt-5.6\n  provider: openai-codex\n')
    runner = GatewayRunner(GatewayConfig())
    authority = await initialize_session_authority(runner, profile_id='default', instance_id='owner')
    source = SessionSource(platform=Platform.API_SERVER, chat_id='api-warm-1', user_id='api-user', chat_type='dm')
    sid = authority.register(source).session_id
    route = authority.sessions[sid].route
    warm_agent = SimpleNamespace(
        model='o3', provider='openai', base_url='https://api.openai.com/v1', api_mode='codex_responses',
        reasoning_config={'effort': 'high'}, service_tier='priority',
    )
    monkeypatch.setattr(runner, '_resident_agent_for', lambda key: warm_agent if key == route else None)
    viewer = AuthorityConnection(authority, object(), {
        'provider': 'local', 'user_id': 'viewer', 'profile_id': 'default', 'instance_id': 'owner',
        'capabilities': ['session:read', 'session:control']})
    try:
        info = (await viewer.dispatch({'id': 1, 'method': 'session.info', 'params': {'session_id': sid}}))['result']
        assert info['model'] == 'o3', info
        assert info['reasoning_effort'] == 'high', info
        assert info['service_tier'] == 'priority', info
    finally:
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_post_commit_publish_failure_never_rolls_back_committed_override(tmp_path, monkeypatch):
    """A SQLite or event-stream failure during post-commit publish must never roll back an
    already-committed model override in ``state.db``, ``SessionStore``, or memory."""
    import sqlite3
    from gateway import session_local
    from gateway.config import GatewayConfig
    from gateway.session import SessionStore
    from hermes_cli import model_selection_guards, model_switch

    monkeypatch.setattr(model_switch, 'switch_model', lambda **k: model_switch.ModelSwitchResult(
        success=True, new_model=k['raw_input'], target_provider='magpie', base_url='http://127.0.0.1:3425/v1'))
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])
    runner, _source, route, viewer, root, fences = await _compressed_chat(tmp_path)
    runner.session_store.set_model_override(route, {'model': 'prior-model', 'provider': 'magpie'})

    def failing_info(*_args, **_kwargs):
        raise sqlite3.OperationalError('transient publish read error')

    monkeypatch.setattr(session_local, 'local_session_info', failing_info)
    reopened = None
    try:
        picked = await viewer.dispatch(_mutate(
            root, fences, 'model', {'model': 'committed-model', 'provider': 'magpie'}, 'post-commit-err'))
        assert picked.get('result', {}).get('model') == 'committed-model', picked
        assert runner._session_model_override(route)['model'] == 'committed-model'
        assert runner.session_store.get_model_override(route)['model'] == 'committed-model'

        # Re-opening a fresh SessionStore from state.db sees committed-model atomically.
        reopened = SessionStore(tmp_path / 'sessions', GatewayConfig())
        assert reopened.get_model_override(route)['model'] == 'committed-model'

        # Exact retry replays the committed receipt and keeps state consistent.
        replayed = await viewer.dispatch(_mutate(
            root, fences, 'model', {'model': 'committed-model', 'provider': 'magpie'}, 'post-commit-err'))
        assert replayed['result'] == picked['result']
        assert runner.session_store.get_model_override(route)['model'] == 'committed-model'
    finally:
        if reopened is not None:
            reopened.close_all_db_handles()
        await viewer.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_distinct_authority_handle_uses_atomic_path_and_turn_marker_upsert_preserves_override(
    tmp_path, monkeypatch
):
    """A distinct ``Persistence`` handle on the same ``state.db`` (as ``_build_profile_authority``
    opens at startup) uses the single-transaction atomic commit path, and a concurrent
    ``SessionStore.mark_turn_active`` single-entry upsert during publication preserves the committed
    ``model_override`` in ``gateway_routing``."""
    from gateway.config import GatewayConfig, Platform
    from gateway.session import SessionSource, SessionStore
    from gateway.session_authority import initialize_session_authority
    from gateway.session_controls import AuthorityConnection
    from hermes_cli import model_selection_guards, model_switch
    from persistence_assembly import open_persistence

    monkeypatch.setattr(model_switch, 'switch_model', lambda **k: model_switch.ModelSwitchResult(
        success=True, new_model=k['raw_input'], target_provider='magpie', base_url='http://127.0.0.1:3425/v1'))
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])
    runner = GatewayRunner(GatewayConfig())
    # Open a distinct handle to the same state.db, mirroring _build_profile_authority.
    distinct_handle = open_persistence(runner.session_store._routing_persistence.scope)
    assert distinct_handle is not runner.session_store._routing_persistence
    assert runner.session_store._routing_persistence.serves_same_store(distinct_handle)
    authority = await initialize_session_authority(
        runner, profile_id='default', instance_id='owner', persistence=distinct_handle)
    source = SessionSource(platform=Platform.TELEGRAM, chat_id='7777', user_id='u-atomic', chat_type='dm')
    root = authority.register(source).session_id
    route = runner.session_store._generate_session_key(source)
    runner.session_store.set_model_override(route, {'model': 'prior-model', 'provider': 'magpie'})

    # Ensure the fallback set_model_override is never used on same-store distinct handles.
    async def forbidden_fallback(*_a, **_k):
        raise AssertionError('same-store distinct handle bypassed atomic commit path')

    monkeypatch.setattr(runner.async_session_store, 'set_model_override', forbidden_fallback)

    # Interleave a real mark_turn_active single-entry upsert right after the SQLite transaction
    # commits and while _atomic_override_dirty is active.
    real_commit = distinct_handle.runtime.commit_chat_pick
    marker_ran = {'done': False}

    def commit_then_mark_turn(*args, **kwargs):
        committed = real_commit(*args, **kwargs)
        return committed

    real_reconcile = runner.session_store._reconcile_recovered_routing_locked

    def instrumented_commit_atomic(session_key, override, commit_fn):
        # Run Step 1 + Step 2, trigger mark_turn_active between Step 2 and Step 3, then finish.
        from gateway.session import sanitize_model_override
        import json, threading
        cleaned = sanitize_model_override(override)
        with runner.session_store._lock:
            real_reconcile()
            scope = runner.session_store._routing_scope()
        with runner.session_store._lazy("_save_lock", threading.Lock):
            result, applied = commit_fn(scope, session_key, cleaned)
            if applied:
                runner.session_store._lazy("_atomic_override_dirty", dict)[session_key] = cleaned
        # Now _save_lock is released and self._entries[session_key] still holds prior-model:
        # fire a real single-entry turn-marker upsert on this exact route.
        runner.session_store.mark_turn_active(session_key)
        marker_ran['done'] = True
        # Inspect raw state.db BEFORE Step 3 runs: mark_turn_active must NOT have reverted model_override!
        raw_entry = json.loads(
            distinct_handle.routing.load_routing_entries(routing_scope=scope)[session_key]
        )
        assert raw_entry.get('model_override', {}).get('model') == 'atomic-new', raw_entry
        assert raw_entry.get('turn_active') is True or raw_entry.get('active_turn_started_at'), raw_entry
        # Finish Step 3 cleanup.
        with runner.session_store._lock:
            entry = runner.session_store._entry_locked(session_key)
            entry.model_override = cleaned
            with runner.session_store._lazy("_save_lock", threading.Lock):
                runner.session_store._atomic_override_dirty.pop(session_key, None)
        return result, applied

    monkeypatch.setattr(runner.session_store, 'commit_model_override_atomically', instrumented_commit_atomic)
    monkeypatch.setattr(distinct_handle.runtime, 'commit_chat_pick', commit_then_mark_turn)
    viewer = AuthorityConnection(authority, object(), {
        'provider': 'local', 'user_id': 'viewer', 'profile_id': 'default', 'instance_id': 'owner',
        'capabilities': ['session:read', 'session:control']})
    reopened = None
    try:
        resumed = (await viewer.dispatch({'id': 1, 'method': 'session.resume', 'params': {'session_id': root}}))['result']
        picked = await viewer.dispatch(_mutate(
            root, resumed, 'model', {'model': 'atomic-new', 'provider': 'magpie'}, 'atomic-pick'))
        assert picked.get('result', {}).get('model') == 'atomic-new', picked
        assert marker_ran['done'] is True
        reopened = SessionStore(tmp_path / 'sessions', GatewayConfig())
        assert reopened.get_model_override(route)['model'] == 'atomic-new'
    finally:
        if reopened is not None:
            reopened.close_all_db_handles()
        await viewer.close()
        distinct_handle.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_cross_store_multiplex_pick_recovers_outbox_on_restart_and_retry(tmp_path, monkeypatch):
    """In multiplex mode (secondary profile's ``state.db`` separate from launch home's shared
    ``gateway_routing``), a committed pick records a durable outbox marker in the secondary DB so
    both startup recovery (``initialize_session_authority``) and exact retry flush the override."""
    from gateway.config import GatewayConfig, Platform
    from gateway.session import SessionSource
    from gateway.session_authority import initialize_session_authority
    from gateway.session_controls import AuthorityConnection
    from hermes_cli import model_selection_guards, model_switch
    from persistence_assembly import open_persistence, profile_scope

    monkeypatch.setattr(model_switch, 'switch_model', lambda **k: model_switch.ModelSwitchResult(
        success=True, new_model=k['raw_input'], target_provider='magpie', base_url='http://127.0.0.1:3425/v1'))
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])
    runner = GatewayRunner(GatewayConfig())
    secondary_home = tmp_path / 'profiles' / 'owl'
    secondary_home.mkdir(parents=True)
    secondary_db = open_persistence(profile_scope(secondary_home))
    assert not runner.session_store._routing_persistence.serves_same_store(secondary_db)

    authority = await initialize_session_authority(
        runner, profile_id=str(secondary_home), instance_id='owner', persistence=secondary_db, register=False)
    source = SessionSource(platform=Platform.TELEGRAM, chat_id='8888', user_id='u-owl', chat_type='dm')
    root = authority.register(source).session_id
    route = runner.session_store._generate_session_key(source)
    runner.session_store.set_model_override(route, {'model': 'prior-owl', 'provider': 'magpie'})

    real_set = runner.async_session_store.set_model_override
    fail_cross = {'armed': True}

    async def failing_shared_write(key, override, **kwargs):
        assert kwargs.get('require_db') is True, kwargs
        if fail_cross['armed']:
            raise RuntimeError('simulated crash before shared routing write')
        return await real_set(key, override, **kwargs)

    monkeypatch.setattr(runner.async_session_store, 'set_model_override', failing_shared_write)
    viewer = AuthorityConnection(authority, object(), {
        'provider': 'local', 'user_id': 'viewer', 'profile_id': str(secondary_home), 'instance_id': 'owner',
        'capabilities': ['session:read', 'session:control']})
    try:
        resumed = (await viewer.dispatch({'id': 1, 'method': 'session.resume', 'params': {'session_id': root}}))['result']
        # Secondary DB commits receipt + outbox, then process dies/fails before shared routing write.
        with pytest.raises(RuntimeError, match='simulated crash before shared routing write'):
            await viewer.dispatch(_mutate(
                root, resumed, 'model', {'model': 'owl-committed', 'provider': 'magpie'}, 'owl-pick-1'))
        assert runner.session_store.get_model_override(route)['model'] == 'prior-owl'
        assert len(secondary_db.runtime.pending_chat_pick_routes()) == 1

        # Case 1: Startup recovery on restart drains the outbox into shared SessionStore and clears it.
        fail_cross['armed'] = False
        restarted = await initialize_session_authority(
            runner, profile_id=str(secondary_home), instance_id='owner-2', persistence=secondary_db, register=False)
        assert runner.session_store.get_model_override(route)['model'] == 'owl-committed'
        assert secondary_db.runtime.pending_chat_pick_routes() == []

        # Case 2: Exact retry without restart also flushes an unflushed outbox marker cleanly.
        restarted.register(source)
        v2 = AuthorityConnection(restarted, object(), {
            'provider': 'local', 'user_id': 'viewer', 'profile_id': str(secondary_home), 'instance_id': 'owner-2',
            'capabilities': ['session:read', 'session:control']})
        try:
            r2 = (await v2.dispatch({'id': 2, 'method': 'session.resume', 'params': {'session_id': root}}))['result']
            fail_cross['armed'] = True
            with pytest.raises(RuntimeError, match='simulated crash before shared routing write'):
                await v2.dispatch(_mutate(
                    root, r2, 'model', {'model': 'owl-retry-model', 'provider': 'magpie'}, 'owl-pick-2'))
            assert runner.session_store.get_model_override(route)['model'] == 'owl-committed'
            fail_cross['armed'] = False
            replayed = await v2.dispatch(_mutate(
                root, r2, 'model', {'model': 'owl-retry-model', 'provider': 'magpie'}, 'owl-pick-2'))
            assert replayed['result']['model'] == 'owl-retry-model'
            assert runner.session_store.get_model_override(route)['model'] == 'owl-retry-model'
            assert secondary_db.runtime.pending_chat_pick_routes() == []
        finally:
            await v2.close()
    finally:
        await viewer.close()
        secondary_db.close()
        runner.session_store.close_all_db_handles()


@pytest.mark.asyncio
async def test_cross_store_sqlite_failure_keeps_outbox_pending_and_repairs_even_if_memory_matched(
    tmp_path, monkeypatch
):
    """In cross-store multiplex mode, a shared SQLite routing write failure must NOT be masked by
    a successful ``sessions.json`` mirror fallback: the RPC returns ``storage_unavailable``, the
    outbox marker stays pending, and a retry after SQLite recovers writes the authoritative DB row
    even if an earlier fallback had already updated the in-memory ``SessionEntry``."""
    import json
    import sqlite3
    from gateway.config import GatewayConfig, Platform
    from gateway.session import SessionSource, SessionStore
    from gateway.session_authority import initialize_session_authority
    from gateway.session_controls import AuthorityConnection
    from hermes_cli import model_selection_guards, model_switch
    from persistence_assembly import open_persistence, profile_scope

    monkeypatch.setattr(model_switch, 'switch_model', lambda **k: model_switch.ModelSwitchResult(
        success=True, new_model=k['raw_input'], target_provider='magpie', base_url='http://127.0.0.1:3425/v1'))
    monkeypatch.setattr(model_selection_guards, 'selection_warnings', lambda *a, **k: [])

    runner = GatewayRunner(GatewayConfig())
    secondary_home = tmp_path / 'profiles' / 'owl'
    secondary_home.mkdir(parents=True)
    secondary_db = open_persistence(profile_scope(secondary_home))
    assert not runner.session_store._routing_persistence.serves_same_store(secondary_db)

    authority = await initialize_session_authority(
        runner, profile_id=str(secondary_home), instance_id='owner', persistence=secondary_db, register=False)
    source = SessionSource(platform=Platform.TELEGRAM, chat_id='8889', user_id='u-owl-fb', chat_type='dm')
    root = authority.register(source).session_id
    route = runner.session_store._generate_session_key(source)
    runner.session_store.set_model_override(route, {'model': 'prior-owl', 'provider': 'magpie'})
    viewer = AuthorityConnection(authority, object(), {
        'provider': 'local', 'user_id': 'viewer', 'profile_id': str(secondary_home), 'instance_id': 'owner',
        'capabilities': ['session:read', 'session:control']})
    reopened = None
    try:
        resumed = (await viewer.dispatch({'id': 1, 'method': 'session.resume', 'params': {'session_id': root}}))['result']
        # Abort shared SQLite gateway_routing inserts for the new model while sessions.json remains writable.
        with sqlite3.connect(tmp_path / 'state.db') as conn:
            conn.executescript("""
                CREATE TRIGGER test_abort_shared_route
                BEFORE INSERT ON gateway_routing
                WHEN json_extract(NEW.entry_json, '$.model_override.model') = 'owl-sqlite-repaired'
                BEGIN SELECT RAISE(ABORT, 'simulated shared sqlite routing failure'); END;
            """)
        req = _mutate(root, resumed, 'model', {'model': 'owl-sqlite-repaired', 'provider': 'magpie'}, 'owl-fb-1')
        failed = await viewer.dispatch(req)
        assert failed.get('error', {}).get('data', {}).get('reason') == 'storage_unavailable', failed
        assert len(secondary_db.runtime.pending_chat_pick_routes()) == 1
        with sqlite3.connect(tmp_path / 'state.db') as conn:
            row = conn.execute('SELECT entry_json FROM gateway_routing WHERE session_key=?', (route,)).fetchone()
        assert json.loads(row[0])['model_override']['model'] == 'prior-owl'

        # Even if a separate fallback write already updated the in-memory entry to the target model,
        # exact retry with require_db=True must still flush the authoritative SQLite row.
        runner.session_store._entries[route].model_override = {
            'model': 'owl-sqlite-repaired', 'provider': 'magpie', 'base_url': 'http://127.0.0.1:3425/v1'}
        with sqlite3.connect(tmp_path / 'state.db') as conn:
            conn.execute('DROP TRIGGER test_abort_shared_route')

        replayed = await viewer.dispatch(req)
        assert replayed.get('result', {}).get('model') == 'owl-sqlite-repaired', replayed
        assert secondary_db.runtime.pending_chat_pick_routes() == []
        with sqlite3.connect(tmp_path / 'state.db') as conn:
            row = conn.execute('SELECT entry_json FROM gateway_routing WHERE session_key=?', (route,)).fetchone()
        assert json.loads(row[0])['model_override']['model'] == 'owl-sqlite-repaired'

        reopened = SessionStore(tmp_path / 'sessions', GatewayConfig())
        assert reopened.get_model_override(route)['model'] == 'owl-sqlite-repaired'
    finally:
        if reopened is not None:
            reopened.close_all_db_handles()
        await viewer.close()
        secondary_db.close()
        runner.session_store.close_all_db_handles()
