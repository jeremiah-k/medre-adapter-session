"""Session renderer for target-specific event rendering.

The :class:`SessionRenderer` converts canonical events into Session-ready
content payloads (``{"text": ...}`` for exactly one to-one send). Session
carries multi-line text, so line breaks survive; the renderer truncates the
attribution prefix plus text to the target adapter's ``max_text_bytes`` so
one delivery is always one body, and truncation is reported in rendering
metadata, never hidden. With the default (unset) ``relay_prefix`` the
renderer composes the shared attribution prefix from projected source data:
foreign sources render ``[SS] {sender}/{origin_label}: `` with the
``/{origin_label}`` segment omitted when no origin label resolved. The tag
is Session's own origin code, supplied by the renderer because core's
shared origin table has no session entry yet (the adapter is unregistered
there); same-transport sources and sources with no projected platform
render the untagged ``{sender}: ``. An explicitly empty ``relay_prefix``
disables attribution entirely; any other string is a strict custom
template validated by core's shared prefix policy.
"""

from __future__ import annotations

import re
from dataclasses import replace as _dataclass_replace
from typing import TYPE_CHECKING, Any, Mapping

from medre.adapters.metadata import project_source_fields
from medre.core.events import CanonicalEvent
from medre.core.rendering.attribution import (
    TRUNCATABLE_RELAY_LABELS,
    PrefixFormatterResult,
    format_checked_relay_prefix,
    format_default_relay_prefix,
    resolve_relay_attribution,
)
from medre.core.rendering.renderer import (
    FallbackApplied,
    RenderingContext,
    RenderingResult,
)
from medre.core.rendering.text import TextRenderer
from medre.core.rendering.text_helpers import (
    extract_event_text,
    truncate_text,
    truncate_text_bytes,
)

from .config import TEXT_BYTES_LIMIT

if TYPE_CHECKING:
    from .config import SessionConfig

_TEXT_RENDERER = TextRenderer()

#: Session's own two-letter origin code for the default attribution prefix.
#: Core's shared origin table resolves the tag from the projected source
#: platform and has no session entry yet, so the renderer supplies Session's
#: own code in place of the source platform's tag; the table entry is the
#: registration follow-up.
_SESSION_ORIGIN_CODE = "SS"

#: The composed default template opens with exactly this tag shape.
_ORIGIN_TAG = re.compile(r"^\[[A-Z]{2}\] ")


def _retag_session_origin(result: PrefixFormatterResult) -> PrefixFormatterResult:
    """Rewrite a composed default prefix's tag to Session's own code.

    The shared formatter tags a foreign source with its platform's code;
    Session messages carry ``[SS]`` instead. The tag is matched against
    ``template_used``, which opens with the literal composed tag, so
    sender text that itself starts with a bracket tag is never mistaken
    for one. Untagged prefixes (same-transport or unknown sources) have
    no tag and pass through unchanged, and explicit custom templates
    never pass through here.
    """
    matched = _ORIGIN_TAG.match(result.template_used)
    if matched is None:
        return result
    session_tag = f"[{_SESSION_ORIGIN_CODE}] "
    return _dataclass_replace(
        result,
        rendered_prefix=session_tag + result.rendered_prefix[matched.end() :],
        template_used=session_tag + result.template_used[matched.end() :],
    )


class SessionRenderer:
    """Renderer for Session peer targets."""

    name: str = "session"
    """Platform name this renderer handles."""

    _PLATFORM: str = "session"

    def __init__(
        self,
        *,
        configs: Mapping[str, "SessionConfig"],
        source_attribution: dict[str, Any] | None = None,
    ) -> None:
        if not configs:
            raise ValueError(
                "SessionRenderer requires at least one adapter config. "
                "Pass a non-empty configs mapping."
            )
        self._configs: dict[str, SessionConfig] = dict(configs)
        self._source_attribution: dict[str, Any] = dict(source_attribution or {})

    def can_render(self, event: CanonicalEvent, ctx: RenderingContext) -> bool:
        """Return ``True`` for Session targets with a registered config."""
        return (
            ctx.target_platform == self._PLATFORM
            and ctx.target_adapter in self._configs
            and _TEXT_RENDERER.can_render(event, ctx)
        )

    async def render(
        self,
        event: CanonicalEvent,
        ctx: RenderingContext,
    ) -> RenderingResult:
        """Render a canonical event into one Session text payload."""
        target_adapter = ctx.target_adapter
        try:
            adapter_config = self._configs[target_adapter]
        except KeyError:
            raise KeyError(
                f"No SessionConfig registered for target_adapter "
                f"{target_adapter!r}. Known adapters: "
                f"{sorted(self._configs.keys())}"
            ) from None

        text = extract_event_text(event)
        if not text.strip():
            raise ValueError("Session message text must not be empty")
        budget = min(adapter_config.max_text_bytes, TEXT_BYTES_LIMIT)
        if ctx.max_text_bytes is not None:
            budget = min(budget, ctx.max_text_bytes)
        is_fallback = ctx.delivery_strategy == "fallback_text"

        prefix_template = adapter_config.relay_prefix
        apply_prefix = prefix_template != "" and bool(text.strip())
        resolved_prefix_template = ""
        rendered_prefix = ""
        prefix_formatting_error: str | None = None
        prefix_vars_used: tuple[str, ...] = ()
        prefix_vars_missing: tuple[str, ...] = ()
        prefix_vars_unknown: tuple[str, ...] = ()

        if apply_prefix:
            src_attr_cfg = self._source_attribution.get(event.source_adapter)
            native_data: dict[str, object] = {}
            if event.metadata and event.metadata.native:
                native_data = dict(event.metadata.native.data)

            platform_hint = (
                getattr(src_attr_cfg, "platform", None) if src_attr_cfg else None
            )
            projected = project_source_fields(
                native_data,
                source_adapter=event.source_adapter,
                source_transport_id=event.source_transport_id,
                platform_hint=platform_hint,
            )

            attr = resolve_relay_attribution(
                event,
                source_origin_label=ctx.source_origin_label,
                configured_origin_label=getattr(src_attr_cfg, "origin_label", None),
                source_attribution=ctx.source_attribution,
                projected_fields=projected,
            )
            if prefix_template is None:
                prefix_result = _retag_session_origin(
                    format_default_relay_prefix(attr, target_platform=self._PLATFORM)
                )
            else:
                prefix_result = format_checked_relay_prefix(
                    prefix_template, attr, truncatable=TRUNCATABLE_RELAY_LABELS
                )
            resolved_prefix_template = prefix_result.template_used
            rendered_prefix = prefix_result.rendered_prefix
            prefix_formatting_error = prefix_result.formatting_error
            prefix_vars_used = prefix_result.variables_used
            prefix_vars_missing = prefix_result.missing_variables
            prefix_vars_unknown = prefix_result.unknown_variables
            if prefix_formatting_error:
                raise ValueError(f"Invalid relay_prefix: {prefix_formatting_error}")
            # Default attribution is optional. Preserve a valid body if its
            # generated prefix would otherwise consume the entire budget.
            first_body = text[: len(text) - len(text.lstrip()) + 1]
            if (
                prefix_template is None
                and len((rendered_prefix + first_body).encode("utf-8")) > budget
            ):
                rendered_prefix = ""
            text = rendered_prefix + text

        original_length = len(text)
        # The byte budget is the only body bound: any character cap below
        # the budget could only cut text the byte budget would have sent,
        # because a string of N code points encodes to at least N UTF-8
        # bytes. The character pass therefore shares the byte budget.
        text, truncated_chars = truncate_text(text, max_text_chars=budget)
        text, truncated_bytes, _, _ = truncate_text_bytes(text, budget)
        was_truncated = bool(truncated_chars) or bool(truncated_bytes)
        if not text[len(rendered_prefix) :].strip() or not text.startswith(
            rendered_prefix
        ):
            raise ValueError("Session text budget leaves no room for the message body")

        content: dict[str, object] = {"text": text}

        metadata: dict[str, object] = {
            "renderer": self.name,
            "original_length": original_length,
            "rendered_length": len(text),
            "max_text_bytes": budget,
            "truncated": was_truncated,
        }

        relation = event.relations[0] if event.relations else None
        fallback_applied: FallbackApplied | None = None
        if is_fallback:
            fallback_applied = "strategy_fallback_text"
            if relation is not None:
                metadata["strategy_relation_type"] = relation.relation_type
        elif relation is not None:
            fallback_applied = f"relation_{relation.relation_type}"

        if resolved_prefix_template:
            metadata["relay_prefix_template"] = resolved_prefix_template
            metadata["relay_prefix_rendered"] = rendered_prefix
            metadata["relay_prefix_variables_used"] = prefix_vars_used
            metadata["relay_prefix_missing_variables"] = prefix_vars_missing
            metadata["relay_prefix_unknown_variables"] = prefix_vars_unknown
            metadata["relay_prefix_formatting_error"] = prefix_formatting_error

        return RenderingResult(
            event_id=event.event_id,
            target_adapter=target_adapter,
            target_channel=ctx.target_channel,
            payload=content,
            metadata=metadata,
            truncated=was_truncated,
            fallback_applied=fallback_applied,
        )


def build_session_renderer(
    *,
    runtime_configs: Mapping[str, Any],
    all_runtime_configs: Mapping[str, Mapping[str, Any]],
    source_attribution: Mapping[str, Any],
) -> SessionRenderer | None:
    """Build the registered Session renderer for runtime assembly."""
    del all_runtime_configs
    configs: dict[str, SessionConfig] = {}
    for rtc in runtime_configs.values():
        if not getattr(rtc, "enabled", False):
            continue
        config = rtc.config
        if config is None:
            continue
        configs[rtc.adapter_id] = config
    if not configs:
        return None
    return SessionRenderer(
        configs=configs,
        source_attribution=dict(source_attribution),
    )
