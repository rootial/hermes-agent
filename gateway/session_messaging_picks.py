"""A viewer's model and reasoning picks on a messaging chat (Telegram, Discord, ...), #141152.

Desktop and the TUI send ``session.mutate`` ``model`` / ``reasoning`` for whatever session they show.
A LOCAL session commits the pick into its frozen policy; a messaging chat has no frozen policy, so
that path refused it with ``runtime_coordination_required`` and the reasoning pill waited forever for
a level. The chat's own ``/model`` and ``/reasoning`` set a per-chat override that its next turn
resolves (``_record_model_switch``, ``_apply_reasoning_selection``). A viewer's pick sets that same
override, so the chat and every viewer see one setting.

The mutation names the session a viewer resumed, which for a compressed chat is its lineage root
(``messaging_owner_ref``): the fences are checked on that row and the override is keyed by the lane's
route, so it applies to the compression tip the next turn writes.
"""
import asyncio
import logging

from persistence.core.errors import AuthorityRefusal

logger = logging.getLogger(__name__)

CHAT_PICKS = frozenset({'model', 'reasoning'})


def is_messaging_live(live):
    """True for a live messaging-platform session (excluding LOCAL, API_SERVER, and history mounts)."""
    from gateway.config import Platform
    return (live is not None and live.source is not None
            and live.source.platform not in (Platform.LOCAL, Platform.API_SERVER))


def is_chat_pick(live, operation):
    from gateway.config import Platform
    return (operation in CHAT_PICKS and live is not None
            and live.source is not None and live.source.platform != Platform.LOCAL)


def _platform_key(live):
    from gateway.run import _platform_config_key
    return _platform_config_key(live.source.platform)


def _apply_reasoning(runner, live, effort):
    """``/reasoning <level>`` (``None``: ``/reasoning reset``) as the chat would run it."""
    return runner._apply_reasoning_selection(live.route, _platform_key(live), 'reset' if effort is None else effort)


def _clear_one_turn_restore(runner, route):
    """Cancel any armed ``--once`` / ``/moa`` restore synchronously before a standing pick awaits I/O."""
    if (_otr_state := runner._peek_session_state(route)) is not None:
        _otr_state.conversation.one_turn_restore = None


async def _update_session_db_model(runner, source, model, *, provider=None, base_url=None, api_mode=None):
    """Best-effort dashboard DB update after a messaging pick has committed."""
    store = getattr(runner, 'persistence', None)
    if store is None or source is None:
        return
    try:
        entry = await runner.async_session_store.get_or_create_session(source)
        kwargs = {'provider': provider or None}
        if base_url is not None:
            kwargs['base_url'] = base_url
        if api_mode is not None:
            kwargs['api_mode'] = api_mode
        await store.aio.sessions.update_model(entry.session_id, model, **kwargs)
    except Exception:
        pass


async def _prepare_model_pick(authority, owner, live, payload, row):
    """Resolve and guard a non-LOCAL ``/model`` pick without mutating runtime or DB state yet.
    Returns ``(fields, staged_override, finalize_mem, finalize_db)``; ``finalize_mem`` is None on
    ``confirmation_required``."""
    from agent.i18n import t
    from gateway.session_mutation_model import _Route, _selection_guard_refusal, is_model_reset
    from gateway.slash_commands_model import _ModelSwitchContext
    from hermes_cli.model_switch import format_model_for_display
    from hermes_constants import get_hermes_home
    runner = authority.runner
    ctx = _ModelSwitchContext(session_key=live.route, source=live.source,
                              config_path=get_hermes_home() / 'config.yaml', persist_global=False)
    ctx.read_config()
    if is_model_reset(payload):  # the chat's own `/model reset`: its override goes, its reply is the note
        default_route = await asyncio.to_thread(
            messaging_route_info, runner, live, ignore_session_override=True)
        default_model = default_route['model']
        default_provider = default_route['provider']
        prev_override = (
            runner._session_model_override(live.route)
            or await asyncio.to_thread(runner.session_store.get_model_override, live.route))
        shown = default_model or t('gateway.shared.unknown_value')
        note = (t('gateway.model.reset_done', model=format_model_for_display(shown))
                if prev_override else t('gateway.model.reset_none', model=shown))

        def finalize_reset_mem():
            _clear_one_turn_restore(runner, live.route)
            previous = runner._session_model_overrides.pop(live.route, None) or prev_override
            if previous:
                if not hasattr(runner, '_pending_model_notes'):
                    runner._pending_model_notes = {}
                runner._pending_model_notes[live.route] = (
                    f"[Note: the session model override was cleared; model changed from "
                    f"{format_model_for_display(previous.get('model') or '')} back to the default "
                    f"{format_model_for_display(default_model)}. Adjust your self-identification accordingly.]"
                )
            runner._evict_cached_agent(live.route)

        async def finalize_reset_db():
            if prev_override:
                await _update_session_db_model(
                    runner, live.source, default_model, provider=default_provider or None)

        return {'model': default_model, 'provider': default_provider, 'note': note}, None, finalize_reset_mem, finalize_reset_db
    # After a restart the chat's saved provider/base_url is only on disk: resolve against it, not
    # config.yaml's provider, or the record step overwrites it (as run_turn_prepare rehydrates).
    runner._rehydrate_session_model_override(live.route)
    ctx.apply_override(runner._session_model_override(live.route) or {})
    result, error = await runner._perform_model_switch(ctx, payload['model'], payload.get('provider', ''), live.source)
    if error is not None:
        raise AuthorityRefusal('model_resolution_failed', detail=error)
    snapshot = {'target': owner.session_id, 'target_revision': row.revision}
    current = _Route(ctx.current_provider, ctx.current_model, ctx.current_base_url, ctx.current_api_key)
    refusal = await _selection_guard_refusal(authority, live, payload, snapshot, current, result)
    if refusal is not None:
        return refusal, None, None, None
    fields = {'model': result.new_model, 'provider': result.target_provider}
    if 'reasoning' in payload:
        fields['effort'] = payload['reasoning']
    new_override = {
        'model': result.new_model, 'provider': result.target_provider, 'api_key': result.api_key,
        'base_url': result.base_url, 'api_mode': result.api_mode,
        'owns_credentials': result.alias_endpoint_applied,
        'request_overrides': dict(result.request_overrides or {}),
        'capabilities': dict(result.runtime_capabilities or {}),
    }

    def finalize_model_mem():
        # Clear --once restore and swap the standing override synchronously in one step so an
        # in-flight temporary turn's finalizer cannot interleave and revert the standing pick.
        _clear_one_turn_restore(runner, live.route)
        if not hasattr(runner, '_pending_model_notes'):
            runner._pending_model_notes = {}
        runner._pending_model_notes[live.route] = (
            f"[Note: model was just switched from {format_model_for_display(ctx.current_model)} to "
            f"{format_model_for_display(result.new_model)} "
            f"via {result.provider_label or result.target_provider}. "
            f"Adjust your self-identification accordingly.]"
        )
        runner._session_model_overrides[live.route] = dict(new_override)
        runner._evict_cached_agent(live.route)
        if 'reasoning' in payload:
            _apply_reasoning(runner, live, payload['reasoning'])

    async def finalize_model_db():
        await _update_session_db_model(
            runner, live.source, result.new_model, provider=result.target_provider,
            base_url=result.base_url, api_mode=result.api_mode,
        )

    return fields, new_override, finalize_model_mem, finalize_model_db


def _publish_chat_pick_locked(authority, owner, live, result, *, applied):
    """Publish fenced ``session.info`` and owner-addressed ``session.updated`` under ``event_stream.lock``.

    Best-effort after commit: never raises out of a committed pick or triggers rollback."""
    from gateway.session_local import local_session_info
    # Stamp this single session.info frame with the current epoch and generation (omitting
    # admission_id and running) so idle viewers pass Desktop's execution fence without disturbing
    # an active turn's admission or busy state.
    try:
        generation = result.get('execution_generation')
        if generation is None:
            generation = authority._handle(owner).execution_generation
        live.event_stream.publish(
            owner.session_id,
            local_session_info(authority, owner),
            event_type='session.info',
            execution={'authority_epoch': authority.epoch,
                       'execution_generation': generation},
        )
        if applied:
            # Address session.updated to the mount owner (root on compressed chats) so peer Desktop
            # viewers adopt the bumped CAS revision even when the caller targeted a segment id.
            live.event_stream.publish(
                owner.session_id, {**result, 'session_id': owner.session_id}, event_type='session.updated')
    except Exception:
        logger.warning('Failed to publish committed chat pick for %s', owner.session_id, exc_info=True)


def _shares_store(routing_persistence, authority_store) -> bool:
    """True when ``SessionStore``'s routing persistence and the authority handle serve one SQLite DB."""
    if routing_persistence is None or authority_store is None:
        return False
    if routing_persistence is authority_store:
        return True
    checker = getattr(routing_persistence, 'serves_same_store', None)
    return bool(callable(checker) and checker(authority_store))


def recover_pending_chat_pick_routes(persistence, session_store) -> int:
    """Drain cross-store chat-pick route outbox markers recorded by a multiplexed secondary profile
    into the shared routing index before any viewer resumes or turn runs."""
    runtime = getattr(persistence, 'runtime', None)
    list_pending = getattr(runtime, 'pending_chat_pick_routes', None)
    if not callable(list_pending):
        return 0
    recovered = 0
    for session_id, route_key, revision, model_override in list_pending():
        session_store.set_model_override(route_key, model_override, require_db=True)
        runtime.clear_pending_chat_pick_route(session_id, revision=revision)
        recovered += 1
    return recovered


async def _flush_pending_chat_pick_route(authority, owner, live, receipt) -> None:
    """Finish flushing a cross-store outbox marker on an exact retry if the prior attempt committed
    the receipt on the secondary store before failing to write the shared routing index."""
    from gateway.session_persistence import authority_persistence
    runtime = authority_persistence(authority).runtime
    list_pending = getattr(runtime, 'pending_chat_pick_routes', None)
    if not callable(list_pending):
        return
    pending = await asyncio.to_thread(list_pending)
    for session_id, route_key, revision, model_override in pending:
        if session_id != owner.session_id or revision != receipt.get('revision'):
            continue
        runner = authority.runner
        await runner.async_session_store.set_model_override(route_key, model_override, require_db=True)
        with live.event_stream.lock:
            _clear_one_turn_restore(runner, route_key)
            if model_override:
                runner._session_model_overrides.pop(route_key, None)
                runner._rehydrate_session_model_override(route_key)
            else:
                runner._session_model_overrides.pop(route_key, None)
            runner._evict_cached_agent(route_key)
            _publish_chat_pick_locked(authority, owner, live, receipt, applied=True)
        try:
            await asyncio.to_thread(runtime.clear_pending_chat_pick_route, session_id, revision=revision)
        except Exception:
            logger.warning('Failed to clear flushed chat-pick route outbox for %s', session_id, exc_info=True)
        return


async def apply_chat_pick(authority, ref, owner, live, params, *, principal_id):
    """Apply a ``model`` / ``reasoning`` mutation to the messaging chat *live* mounted on *owner* (the
    caller authorized control and holds its mutation lock). The fences are the mount's, the ones
    ``session.resume`` handed the viewer; comparing them with a compression segment's row refused a
    pick on a compressed chat with ``stale_generation``. The receipt is keyed on that mount too: an
    exact retry answers its stored receipt without re-applying the override, and the commit bumps the
    mount's revision, so a retry of an older pick refuses ``revision_conflict``."""
    from gateway.session import sanitize_model_override
    from gateway.session_persistence import authority_persistence
    from persistence.authority.runtime import ChatPickParams, SessionRuntimeState, chat_pick_key, parse_mutation
    operation, payload = params['operation'], params['payload']
    parse_mutation(operation, payload)
    pick = ChatPickParams(request_id=params['request_id'], operation=operation, payload=payload,
                          expected_revision=params['expected_revision'],
                          expected_generation=params.get('expected_generation'))
    key, digest = chat_pick_key(principal_id, owner.session_id, pick)
    persistence = authority_persistence(authority)
    runtime = persistence.runtime
    fenced = dict(key=key, digest=digest, session_id=owner.session_id, params=pick)
    row = await asyncio.to_thread(runtime.prepare_chat_pick, authority.epoch, **fenced)
    if not isinstance(row, SessionRuntimeState):
        if operation == 'model':
            await _flush_pending_chat_pick_route(authority, owner, live, row)
        return row  # an exact retry's stored receipt
    runner = authority.runner
    if operation == 'reasoning':
        # Reasoning overrides are pure in-memory per-session state: commit first so a refused pick
        # never leaks speculative state or touches model/--once state, then apply synchronously.
        draft = {'session_id': ref.session_id, 'operation': operation, 'revision': row.revision,
                 'execution_generation': row.generation, 'effort': payload['effort']}
        result = await asyncio.to_thread(runtime.commit_chat_pick, authority.epoch, **fenced, result=draft)
        applied = result.get('revision', 0) > row.revision
        with live.event_stream.lock:
            if applied:
                _apply_reasoning(runner, live, payload['effort'])
            _publish_chat_pick_locked(authority, owner, live, result, applied=applied)
        return result

    async with runner._model_switch_lock():
        fields, staged_override, finalize_mem, finalize_db = await _prepare_model_pick(
            authority, owner, live, payload, row)
        if finalize_mem is None:
            return {'session_id': ref.session_id, 'operation': operation, **fields}
        draft = {'session_id': ref.session_id, 'operation': operation, 'revision': row.revision,
                 'execution_generation': row.generation, **fields}
        store = runner.session_store
        routing_store = getattr(store, '_routing_persistence', None)
        if (_shares_store(routing_store, persistence)
                and callable(getattr(store, 'commit_model_override_atomically', None))):
            # Same SQLite DB (standalone / launch profile, even across distinct Persistence handles):
            # commit CAS revision, receipt, and gateway_routing model_override in ONE transaction.
            def _atomic_commit(scope, route_key, cleaned):
                committed = runtime.commit_chat_pick(
                    authority.epoch, **fenced, result=draft,
                    route_override=(scope, route_key, cleaned),
                )
                return committed, committed.get('revision', 0) > row.revision

            result, applied = await asyncio.to_thread(
                store.commit_model_override_atomically, live.route, staged_override, _atomic_commit)
        else:
            # Cross-store (multiplexed secondary profile whose state.db is separate from the launch
            # home's shared routing index): record a durable outbox marker atomically with the CAS
            # receipt, flush the shared routing index, then clear the marker. Any crash or failure
            # in between is recovered on startup (recover_pending_chat_pick_routes) or exact retry.
            cleaned = sanitize_model_override(staged_override)
            result = await asyncio.to_thread(
                runtime.commit_chat_pick, authority.epoch, **fenced, result=draft,
                pending_route_override=(live.route, cleaned),
            )
            applied = result.get('revision', 0) > row.revision
            if applied:
                await runner.async_session_store.set_model_override(live.route, staged_override, require_db=True)
                try:
                    await asyncio.to_thread(
                        runtime.clear_pending_chat_pick_route, owner.session_id, revision=result['revision'])
                except Exception:
                    logger.warning(
                        'Failed to clear flushed chat-pick route outbox for %s', owner.session_id, exc_info=True)
            else:
                await _flush_pending_chat_pick_route(authority, owner, live, result)
        # Committed (or replayed): update in-memory state and publish best-effort; never roll back.
        with live.event_stream.lock:
            if applied:
                finalize_mem()
            _publish_chat_pick_locked(authority, owner, live, result, applied=applied)
        if applied:
            await finalize_db()
        return result


def messaging_route_info(runner, live, *, tier_override=None, ignore_session_override=False):
    """``model``, ``provider`` and the effort fields a messaging chat's next turn resolves, without
    building an agent or resolving credentials: session ``/model`` > ``channel_overrides`` >
    config.yaml, and the session ``/reasoning`` > per-model > global level
    (``_resolve_session_reasoning_config``)."""
    from gateway.run import _load_gateway_config, _resolve_gateway_model
    from gateway.session_local import effort_fields
    from hermes_cli.auth import _plugin_aliases
    from hermes_cli.runtime_provider import _maybe_apply_codex_app_server_runtime
    from hermes_cli.runtime_provider_custom import _get_named_custom_provider, session_provider_identity
    config = _load_gateway_config()
    block = config.get('model')
    block = block if isinstance(block, dict) else {}
    model = _resolve_gateway_model(config)
    provider = block.get('provider')
    base_url = block.get('base_url')
    api_mode = block.get('api_mode')
    channel = runner._channel_override_for(live.source)
    if channel is not None:
        if channel.provider and channel.provider != provider:
            provider = channel.provider
            base_url = None
            api_mode = None
        if channel.model:
            model = channel.model
    override = {} if ignore_session_override else (
        runner._session_model_override(live.route) or runner.session_store.get_model_override(live.route) or {})
    if override:
        if override.get('model'):
            model = override['model']
        ov_provider = override.get('provider')
        if ov_provider and ov_provider != provider:
            provider = ov_provider
            base_url = override.get('base_url')
            api_mode = override.get('api_mode')
        else:
            base_url = override.get('base_url') or base_url
            api_mode = override.get('api_mode') or api_mode
    named_entry = (_get_named_custom_provider(provider, config=config, resolve_credentials=False)
                   if isinstance(provider, str) and provider else None)
    if isinstance(named_entry, dict):
        base_url = base_url or named_entry.get('base_url')
        api_mode = api_mode or named_entry.get('api_mode')
    elif isinstance(provider, str) and provider.strip():
        # Canonicalize built-in/plugin aliases (e.g. chatgpt -> openai-codex) to match turn resolution.
        provider = _plugin_aliases().get(provider.strip().lower(), provider.strip())
    resolved_provider = session_provider_identity(provider, None, base_url, model, config=config) if provider else ''
    runtime_provider = 'custom' if named_entry is not None else str(resolved_provider or provider or '')
    requested_provider = str(provider or '') if named_entry is not None else str(resolved_provider or provider or '')
    api_mode = _maybe_apply_codex_app_server_runtime(
        provider=runtime_provider, api_mode=str(api_mode or ''), model_cfg=block,
        requested_provider=requested_provider,
    ) or None
    reasoning = runner._resolve_session_reasoning_config(source=live.source, session_key=live.route, model=model)
    tier = tier_override if tier_override is not None else runner._resolve_session_service_tier(
        source=live.source, session_key=live.route)
    return {'model': model, 'provider': resolved_provider,
            **effort_fields(reasoning, tier, model, resolved_provider or provider, base_url, api_mode)}
