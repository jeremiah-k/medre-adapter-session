"""Text budget and cross-transport sender attribution in the Session renderer.

The default (unset) ``relay_prefix`` composes the shared attribution prefix
from projected source data; Session carries multi-line text, so nothing is
flattened to one line. The byte budget bounds prefix plus text and is
reported in rendering metadata, never hidden.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from medre.core.events import (
    CanonicalEvent,
    EventKind,
    EventMetadata,
    NativeMetadata,
)
from msgspec.structs import replace as replace_event

from medre.adapters.session.renderer import SessionRenderer

TARGET = "session-test"


def message(
    native: dict[str, object] | None = None,
    sender: str = "@sam:example.org",
    text: str = "Hello from Matrix",
) -> CanonicalEvent:
    metadata = (
        EventMetadata(native=NativeMetadata(data=native)) if native else EventMetadata()
    )
    return CanonicalEvent(
        event_id="attribution-proof",
        event_kind=EventKind.MESSAGE_TEXT,
        schema_version=1,
        timestamp=datetime.now(UTC),
        source_adapter="source",
        source_transport_id=sender,
        source_channel_id="!room:example.org",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"text": text},
        metadata=metadata,
    )


def project(**fields: Any):
    def _project(*a: Any, **kw: Any) -> dict[str, str | None]:
        return {"source_sender_label": "River", **fields}

    return _project


def make_renderer(config, monkeypatch=None, source_attribution=None):
    if monkeypatch is not None:
        monkeypatch.setattr(
            "medre.adapters.session.renderer.project_source_fields",
            project(source_platform="matrix"),
        )
    return SessionRenderer(
        configs={TARGET: config},
        source_attribution=source_attribution or {},
    )


async def render(renderer, ctx, event=None):
    return await renderer.render(message() if event is None else event, ctx)


def test_non_text_event_does_not_select_renderer(config, render_context):
    renderer = make_renderer(config)
    for kind in (EventKind.SYSTEM_AUDIT, EventKind.MESSAGE_FILE):
        event = replace_event(message(), event_kind=kind)
        assert not renderer.can_render(event, render_context())
    assert renderer.can_render(message(), render_context())


def test_unknown_target_adapter_is_not_selected(config, render_context):
    renderer = make_renderer(config)
    ctx = render_context(target_adapter="other-session")
    assert not renderer.can_render(message(), ctx)


async def test_unprojected_foreign_source_renders_the_bare_sender(
    config, render_context
):
    renderer = make_renderer(config)
    result = await render(renderer, render_context())
    assert result.payload["text"] == "@sam:example.org: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "{sender}: "


async def test_untagged_sender_with_tag_like_text_passes_through_unchanged(
    config, render_context
):
    renderer = make_renderer(config)
    event = message(sender="[AB] Alice")
    result = await render(renderer, render_context(), event)
    assert result.payload["text"] == "[AB] Alice: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "{sender}: "
    assert result.metadata["relay_prefix_rendered"] == "[AB] Alice: "


async def test_projected_source_renders_origin_code_with_label(
    config, render_context, monkeypatch
):
    renderer = make_renderer(config, monkeypatch)
    result = await render(renderer, render_context(source_origin_label="MatrixRoom"))
    assert result.metadata["relay_prefix_template"] == "[SS] {sender}/{origin_label}: "
    assert result.metadata["relay_prefix_rendered"].startswith("[SS] ")
    assert result.metadata["relay_prefix_rendered"].endswith("River/MatrixRoom: ")


async def test_projected_sender_with_tag_like_text_keeps_the_sender_text(
    config, render_context, monkeypatch
):
    def _project(*a: Any, **kw: Any) -> dict[str, str | None]:
        return {"source_platform": "matrix", "source_sender_label": "[AB] Alice"}

    monkeypatch.setattr(
        "medre.adapters.session.renderer.project_source_fields", _project
    )
    renderer = make_renderer(config)
    result = await render(renderer, render_context())
    assert result.payload["text"] == "[SS] [AB] Alice: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "[SS] {sender}: "
    assert result.metadata["relay_prefix_rendered"] == "[SS] [AB] Alice: "


async def test_multiline_text_survives_rendering(config, render_context):
    renderer = make_renderer(config)
    event = message(text="line one\nline two")
    result = await render(renderer, render_context(), event)
    assert result.payload["text"].endswith("line one\nline two")


async def test_budget_truncates_prefix_plus_text(config, render_context, monkeypatch):
    from medre.adapters.session.config import SessionConfig

    tight = SessionConfig(adapter_id=TARGET, peers=config.peers, max_text_bytes=60)
    renderer = make_renderer(tight, monkeypatch)
    ctx = render_context(source_origin_label="MatrixRoom")
    result = await render(renderer, ctx, message(text="y" * 500))
    body = result.payload["text"]
    assert len(body.encode("utf-8")) <= 60
    assert result.metadata["truncated"] is True
    assert result.metadata["max_text_bytes"] == 60
    # The attribution prefix survives truncation.
    assert "River" in body


async def test_empty_text_is_refused(config, render_context):
    renderer = make_renderer(config)
    event = message(text="   ")
    import pytest

    with pytest.raises(ValueError):
        await render(renderer, render_context(), event)


async def test_explicit_empty_relay_prefix_disables_attribution(config, render_context):
    from medre.adapters.session.config import SessionConfig

    plain = SessionConfig(adapter_id=TARGET, peers=config.peers, relay_prefix="")
    renderer = make_renderer(plain)
    result = await render(renderer, render_context())
    assert result.payload["text"] == "Hello from Matrix"
    assert "relay_prefix_rendered" not in result.metadata


async def test_custom_relay_prefix_template_applies(
    config, render_context, monkeypatch
):
    from medre.adapters.session.config import SessionConfig

    custom = SessionConfig(
        adapter_id=TARGET,
        peers=config.peers,
        relay_prefix="[bridge] {sender}: ",
    )
    renderer = make_renderer(custom, monkeypatch)
    result = await render(renderer, render_context(source_origin_label="MatrixRoom"))
    assert result.payload["text"].startswith("[bridge] River: ")


async def test_context_budget_narrows_the_configured_budget(
    config, render_context, monkeypatch
):
    renderer = make_renderer(config, monkeypatch)
    ctx = render_context(max_text_bytes=40)
    result = await render(renderer, ctx, message(text="z" * 500))
    assert len(result.payload["text"].encode("utf-8")) <= 40


async def test_body_fits_the_byte_budget_beyond_the_character_cap(
    config, render_context
):
    # The byte budget is the only body bound: a body longer than any
    # implicit character limit travels whole when it fits the budget.
    from medre.adapters.session.config import SessionConfig

    plain = SessionConfig(adapter_id=TARGET, peers=config.peers, relay_prefix="")
    renderer = make_renderer(plain)
    body = "w" * 600
    result = await render(renderer, render_context(), message(text=body))
    assert result.payload["text"] == body
    assert result.metadata["truncated"] is False
