# Managed I2P DHT contained qualification

This is a disposable two-repository qualification, not a product integration.
The pinned router is `866094d5d2f5a2018acd2e48a230b1b9d794e41c`; TC is the
current PR source. The test patches the existing router's signed Secured app
fixture, contained gateway echo, and test assertions, with temporary path
dependencies to TC core/I2P. No source modifications are published in the
router, no Git dependency is added to the TC product or its lockfile, and
the production router path and sandbox/grants remain unchanged.

The canonical private AppHost/AppD/SDK manager uses negotiated minor 2,
SAM3.3 PRIMARY with DATAGRAM and RAW children sharing one Destination.
It sends the real TC GetPeers KRPC query using signed protocol17 from Q=301
to a synthetic contained remote query Q=401. The actual DatagramManager
authenticates the complete signed sender Destination and TC's
answer_signed_query returns a token in a raw response sent from remote Q
to local Q+1. The signed child listener must not receive that response.
The second row sends TC AnnouncePeer on protocol18 using the returned token
from Q, not the RAW listen port Q+1, to remote Q+1. At the receiver RAW
transport metadata has no authenticated sender; a token is validated by TC,
not an asserted transport peer identity. The second raw reply goes
remote Q→local Q+1 with exact tx and expected node ID. At the app boundary
raw sender metadata is absent (hash zero); no signed claim is inferred.
Negative witnesses reject foreign primary/child and protocol mismatch,
signed query with wrong query source port, tampered announce token,
oversized payload and host-endpoint requests. Existing persistent catalog
qualification checks two independent signed apps and repeat after restart;
only the controlled route is intercepted and no public peer is contacted.
The synthetic remote hash/ID are not a remote router identity claim.

The actual TC DhtDatagramIo trait has not yet been integrated: SDK minor2
returns authenticated sender hash rather than a full Destination; a bounded
private hash-verified naming adapter or an explicit hash-authority API
revision is needed before its existing signed receive can be used.
The runtime-neutral KRPC and answer functions are exercised through
the existing canonical typed gateway; the existing standalone SamClient
control-socket datagram commands, concurrent DhtResponder event pump, actual
managed storage, complete torrent runtime, real DHT peer interoperability
and live routing are not qualified by this fixture. The secured launcher
does not permit threads or raw host sockets; no such grants are added.
Actual x86-64 and AArch64 Linux qualification results must be recorded
separately; no macOS/Windows secured-app parity claim.

## Managed naming follow-up

The private SAM owner resolves a canonical 52-character lowercase Base32
hash name through its local session registry only (router `sam.rs`,
`execute_naming_lookup`, pinned source above). The fixture uses actual
`NAMING LOOKUP NAME=ME` to obtain the local public Destination, then asks
the same manager for its canonical hash name. A small bounded adapter in
the disposable evidence application uses TC's existing typed SAM reply
parser and Destination decoder, requires successful Naming result and
exact echoed canonical name, and verifies SHA-256 of returned bytes against
the expected hash. It rejects an actual nonlocal hash lookup with typed
KEY_NOT_FOUND, an unsolicited reply name, a relabelled mismatching
Destination, and an over-limit reply. The original two-app signed install
and restart qualification repeats both rows and original DHT exchanges.
The absent hash is synthetic, not an independently reachable peer.
See the [SAM v3 specification](https://www.i2p.net/en/docs/api/samv3/)
and [I2P naming](https://www.i2p.net/en/docs/overview/naming/).

**Remote signed sender prerequisite:** the current manager discards the
already authenticated full signed Destination when projecting the SDK
event and publishes only the hash. A local naming lookup cannot retrieve
a remote sender merely because its signed packet was verified. Prefer a
separately reviewed, version-negotiated signed-event extension projecting
the bounded, verified full Destination already owned by DatagramManager,
only to the same authenticated DATAGRAM child owner. Require hash equality,
protocol17/authenticated state and existing payload/owner bounds; raw18
events must never gain an authenticated Destination. Preserve legacy wire
minor and grants; absent or mismatched full Destination fails closed.
A bounded scoped naming cache is a more complicated alternative with
lifetime/authority concerns; no general lookup expansion is proposed.
Neither option is implemented here. The concurrent DhtResponder owns
Tokio worker tasks; a cancellable single-owner managed event pump and
durable state remain distinct prerequisites, not part of this fixture.
