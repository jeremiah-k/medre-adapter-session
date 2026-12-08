"""Provider-owned test data; no imports from MEDRE's private test suite."""

import asyncio
import logging
from datetime import UTC, datetime

import pytest
from medre.core.contracts.adapter import AdapterContext
from medre.core.rendering.renderer import RenderingContext

from medre.adapters.session.config import SessionConfig
from session_helpers.fake_client import PEER_ID

NOW = datetime(2026, 12, 8, tzinfo=UTC)

#: Deterministic offline test identities. These are shape-valid Session ID
#: spellings (05 prefix plus 64 hex characters) and are never used to contact
#: the Session network. The canonical peer lives in the fake client module so
#: scripted inbound messages carry the allowlisted sender by default.
PEER = PEER_ID
PEER_OTHER = "05" + "bb" * 32
PEER_UPPER = "05" + "AA" * 32
TEST_MNEMONIC = (
    "faxed fuzzy hutch vicar sipped irony ruler shelter sardonic acquire "
    "amidst aphid erbium"
)


def make_config(**overrides) -> SessionConfig:
    defaults: dict = {
        "adapter_id": "session-test",
        "peers": (PEER,),
        "mnemonic": TEST_MNEMONIC,
    }
    defaults.update(overrides)
    return SessionConfig(**defaults)


@pytest.fixture
def config():
    return make_config()


@pytest.fixture
def now():
    return NOW


@pytest.fixture
def context():
    events = []

    async def publish(event):
        events.append(event)

    return AdapterContext(
        "session-test",
        publish,
        logging.getLogger("session-test"),
        lambda: NOW,
        asyncio.Event(),
    )


@pytest.fixture
def render_context():
    """RenderingContext factory pinned to the Session test target."""

    def _make(**overrides):
        defaults = {
            "target_adapter": "session-test",
            "target_platform": "session",
            "delivery_strategy": "direct",
        }
        return RenderingContext(**{**defaults, **overrides})

    return _make
