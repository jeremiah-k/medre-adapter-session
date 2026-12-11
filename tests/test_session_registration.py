"""Entry-point discovery, SDK-free import discipline, and the fake."""

import subprocess
import sys

import pytest
from conftest import PEER
from medre.core.contracts import AdapterPermanentError
from medre.core.events import EventKind
from medre.core.rendering.renderer import RenderingResult

from medre.adapters.session.fake import FakeSessionAdapter
from medre.adapters.session.plugin import adapter_spec, sample_config

SDK_FREE_MODULES = (
    "medre.adapters.session.config",
    "medre.adapters.session.events",
    "medre.adapters.session.protocols",
    "medre.adapters.session.renderer",
    "medre.adapters.session.fake",
    "medre.adapters.session.plugin",
    "medre.adapters.session.session",
    "medre.adapters.session.stopped_declaration",
    "medre.adapters.session.community",
    "medre.adapters.session.adapter",
)


class TestRegistration:
    def test_entry_point_discovers_the_session_spec(self):
        code = (
            "from importlib.metadata import entry_points\n"
            "entries = entry_points(group='medre.adapters')\n"
            "entry = next(e for e in entries if e.name == 'session')\n"
            "spec = entry.load()()\n"
            "assert spec.transport == 'session'\n"
            "assert spec.api_version >= 1\n"
            "assert spec.distribution == 'session-python'\n"
            "assert spec.support_secret_fields == ('mnemonic', 'proxy')\n"
            "assert spec.support_endpoint_fields == ('display_name', 'peers', 'rooms')\n"
            "assert spec.destinations == ()\n"
            "assert spec.native_setup_instructions is not None\n"
            "assert 'MEDRE_ADAPTER__SESSION__MNEMONIC' in "
            "spec.native_setup_instructions.summary\n"
            "print('ok')\n"
        )
        result = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, result.stderr
        assert "ok" in result.stdout

    def test_sdk_free_imports_never_load_the_sdk(self):
        # The default lane runs without session-python installed; a
        # subprocess import of every shared module must succeed and leave
        # no SDK module behind. community and adapter belong to that
        # boundary, and the guard refuses the SDK's own dependency
        # modules (requests, nacl) alongside session_python itself.
        code = "import sys\n"
        for module in SDK_FREE_MODULES:
            code += f"import {module}\n"
        code += (
            "assert not [name for name in sys.modules "
            "if name.startswith('session_python')], "
            "'the SDK leaked into an SDK-free import'\n"
            "assert not [name for name in sys.modules "
            "if name.startswith('requests')], "
            "'requests leaked into an SDK-free import'\n"
            "assert not [name for name in sys.modules "
            "if name.startswith('nacl')], "
            "'nacl leaked into an SDK-free import'\n"
            "print('ok')\n"
        )
        result = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, result.stderr
        assert "ok" in result.stdout

    def test_spec_surface_is_complete(self):
        spec = adapter_spec()
        assert spec.config.name.endswith("SessionConfig")
        assert spec.fake_adapter is not None
        assert spec.renderer_factory is not None
        assert spec.sample_config is not None
        assert spec.stopped_state_declaration is not None
        assert spec.native_namespace_reader is not None
        assert spec.versioned_namespace_reader is not None
        assert spec.attribution_projector is not None

    def test_sample_config_is_sdk_free_and_valid_shaped(self):
        from medre.adapters.session.config import SAMPLE_PEER, parse_session_id

        sample = sample_config()
        assert sample.channel == SAMPLE_PEER
        assert sample.config["peers"] == [SAMPLE_PEER]
        parse_session_id(sample.channel)

    def test_declaration_reports_stateless_local_coverage(self):
        from medre.adapters.session.stopped_declaration import declaration

        stopped = declaration()
        coverage = stopped.coverage(object(), adapter_id="session-test")
        assert coverage.state_class == "stateless_local"
        assert coverage.files == ()
        rendered = str(coverage.notes)
        assert "checkpoint" in rendered
        exclusion = stopped.local_exclusion(object(), adapter_id="session-test")
        assert "concurrent pollers" in exclusion.note


class TestFake:
    async def test_fake_lifecycle_and_health(self, context):
        fake = FakeSessionAdapter("session-fake")
        assert fake.platform == "session"
        await fake.start(context)
        info = await fake.health_check()
        assert info.health == "healthy"
        assert info.capabilities.text is True
        assert info.capabilities.attachments is False
        assert info.capabilities.typing is False
        assert info.capabilities.replies == "unsupported"
        await fake.stop()
        assert (await fake.health_check()).health == "unknown"

    async def test_make_event_builds_a_canonical_text_event(self, context):
        fake = FakeSessionAdapter("session-fake")
        await fake.start(context)
        event = fake.make_event(text="smoke text", event_kind=EventKind.MESSAGE_TEXT)
        assert event.source_adapter == "session-fake"
        assert event.payload == {"text": "smoke text"}
        assert event.event_kind == EventKind.MESSAGE_TEXT
        with pytest.raises(ValueError):
            fake.make_event(text="x", event_kind=EventKind.MESSAGE_FILE)

    async def test_fake_delivers_and_refuses_when_stopped(self, context):
        fake = FakeSessionAdapter("session-fake")
        await fake.start(context)
        result = await fake.deliver(
            RenderingResult(
                event_id="evt",
                target_adapter="session-fake",
                target_channel=PEER,
                payload={"text": "hello"},
                metadata={},
            )
        )
        assert result.confirmation_level == "remote_service"
        assert result.native_channel_id == PEER
        assert fake.delivered
        await fake.stop()
        with pytest.raises(AdapterPermanentError):
            await fake.deliver(
                RenderingResult(
                    event_id="evt",
                    target_adapter="session-fake",
                    target_channel=PEER,
                    payload={"text": "hello"},
                    metadata={},
                )
            )
