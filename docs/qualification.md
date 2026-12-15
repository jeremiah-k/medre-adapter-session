# Session qualification and publication gates

Session is a text-only prototype, not a registered or published MEDRE
provider. Peer/swarm and signed Community/SOGS evidence are distinct.

1. Build the adapter wheel in a clean environment and run the released-core
   SDK-free lane in [development guidance](../CONTRIBUTING.md). Record the
   exact core/adapter revisions and installed wheel hash; no session-python
   should be importable in this lane. Use the Hardware Lab's existing
   Session qualifier and a new evidence directory.
2. Install the declared dependency closure including `session-python==1.0.5`;
   run `pip check` and the pinned `-m sdk` fake-swarm suite. Test lost replies,
   admission refusal, cancellation and restart. No test may contact live
   Session infrastructure or create an account.
3. Use the lab's pinned PySOGS profile for signed Community messages, room/key/
   account cursor binding, invalid signature, duplicate/non-finite JSON,
   bounded response and timeout handling, page settlement and retry policy.
   HTTP is allowed only for the literal loopback reference endpoint; actual
   remote Communities require HTTPS. Verify redirects are refused.
4. Make an explicit transport-security decision before live deployment.
   [Setup](setup.md) documents direct RPC certificate-verification limitations,
   plain HTTP endpoints and lack of onion-routing guarantees. A proxy does not
   fix these properties. Do not present this prototype as anonymity-equivalent
   to the official Session client. Community servers see room content.
5. In a separately owner-authorized campaign, use a dedicated test identity
   and authorized official-client peer or test Community. Keep the mnemonic
   and proxy credentials outside Git, logs and evidence; use synthetic secret
   values to verify diagnostics and support-bundle redaction. Prove each
   direction independently, record native receipt/cursor scope, restart,
   duplicate suppression, refusal/unknown outcomes and exact attempt feedback.
   A swarm or room-server acknowledgement is not recipient receipt. No tests
   or scripts in this repository perform the live network campaign.
6. Review final wheel, SDK and native-service evidence, declared security
   limitations, compatibility registration and release metadata separately.
   No publication, version bump or curated core pin is implied by this plan.

See [Communities](communities.md) for signed posts and evidence limits. The
hardware lab's SDK-free prototype and isolated SOGS lanes remain separate;
previous campaign pins are not proof of a newly merged tree.
