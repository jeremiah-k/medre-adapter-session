"""Session declaration: stateless locally, with a network-side identity.

Layout contract read from this distribution: the adapter keeps no local
files; per-namespace ingress cursors live in core's checkpoint store, and
the account seed lives only in the instance's environment override, never
in capturable state. Truthful coverage means saying so, not inventing
files to capture. This module follows the seam contract in
``medre.maintenance.stopped_declare`` and is loaded lazily through the
spec's ``stopped_state_declaration`` symbol, never at registration.
"""

from __future__ import annotations

from medre.maintenance.stopped_declare import (
    LocalExclusion,
    ProviderCoverage,
    StoppedStateDeclaration,
    declared,
)

_NOTES = (
    "no local state exists to capture; ingress cursors persist in core's "
    "checkpoint store and the account seed reaches the adapter only "
    "through the instance's environment override, never through committed "
    "configuration, and is never selected by a state snapshot",
    "another host may run the same Session identity concurrently; the "
    "swarm delivers every retrieve to every poller and does not enforce "
    "an exclusive installation lock, so replay within one MEDRE store is "
    "deduped by swarm message hash, while independent hosts dedupe "
    "nothing between them and forward their own copies",
)


class SessionStoppedState:
    """Provider-owned declaration of one configured Session account."""

    provider = "session"

    def coverage(self, config: object, *, adapter_id: str) -> ProviderCoverage:
        """Declare the honest stateless representation with zero files."""
        return declared(
            provider=self.provider,
            adapter_id=adapter_id,
            files=(),
            state_class="stateless_local",
            notes=_NOTES,
        )

    def local_exclusion(self, config: object, *, adapter_id: str) -> LocalExclusion:
        """Report that nothing local can exclude another host's poller."""
        return LocalExclusion(
            self.provider,
            note=(
                "no local state and no local exclusivity primitive exist; "
                "concurrent pollers of one identity duplicate inbound "
                "retrieval and the swarm does not arbitrate between them"
            ),
        )


def declaration() -> StoppedStateDeclaration:
    """Return the provider-owned declaration for stopped-state planning."""
    return SessionStoppedState()
