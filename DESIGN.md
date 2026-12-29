# yoink design notes

## Two sharing scopes

yoink has (or is architected toward) two kinds of shared space, both backed by
the same bounded history:

| | **Devices** (personal) | **Rooms** (`/myroom`) |
|---|---|---|
| identity | your own machines | a name on this network |
| consent | LAN-trusted by default; optional strict pairing | open join — visiting the URL *is* creating/joining |
| OS clipboard | manual by default; `auto-share` captures, `mirror` captures + applies | never auto-captured; sharing into a room is always deliberate |
| lifetime | in-memory history, config persists device lists | in-memory history, joined room names persist |
| count | exactly one | any number, active concurrently |

The asymmetry is intentional. The personal scope is for devices on a network
you trust: it connects automatically by default, and you explicitly block
devices you do not want. On networks you do not control, `--require-pairing`
or `--untrusted` switches back to an explicit allowlist. A room is a
lightweight, named meeting point — zero ceremony to open one
(`http://localhost:7679/r/standup`), powerful because several can be active
at once, and never annoying because nothing enters a room unless someone
deliberately puts it there.

## How rooms map onto the architecture

The architecture was shaped so rooms are an extension, not a rework:

- **Docs**: `ClipDoc` is already self-contained. Rooms = a registry
  `scope -> Arc<ClipDoc>` where scope is `devices` or `room:{name}`. Docs are
  in-memory only; restart means clean history for every scope.
- **Sync**: the HELLO frame carries a `scope` field. One WebSocket
  connection per `(peer, scope)`; everything else — handshake, handing
  entries over, dial rule, backoff — is the same for every scope. The
  trust model applies only to the `devices` scope; a `room:{name}` HELLO is
  accepted iff we currently have that room open.
- **Discovery**: instances advertise joined room names in their mDNS TXT
  record (capped, sanitized). The UI aggregates peers' advertisements into
  "rooms on this network" so joining is one click, not just typed URLs.
  `--untrusted` suppresses our own room-name advertisements while still
  browsing peers' announcements.
- **Server/UI**: `/` stays the personal clipboard. `/r/{name}` serves a room
  view (same entry-feed UI, share box scoped to the room); unreserved bare
  paths like `/myroom` redirect to `/r/myroom` so typing a room URL just
  works. Room routes are access-guarded like everything except `/sync`:
  loopback only by default, other devices with the per-run secret link
  (cookie after first use) under `--remote-ui`, or anyone under
  `--remote-ui=open`.
- **App loop**: commands carry an optional scope; clipboard capture and
  auto-apply remain hard-wired to the `devices` scope and are gated by
  `ShareMode`.

## History presentation

A history is a set of immutable entries, kept in memory while the process
runs. Every device sorts the entries it has seen by the same total order —
first by `seq`, which a device sets to one more than the newest entry it
holds when it adds one — and keeps the newest up to the first entry that
reaches 200 entries or 4 MiB. What a device keeps therefore depends only on
which entries it has seen, not on the order or the route they arrived by, so
devices that exchanged their entries hold the same history, and an entry that
fell out never comes back. Devices only ever hand each other entries: there is
no way to delete one, and a single entry is at most 1 MiB. That is what makes
sync robust across disconnects during a session and keeps memory bounded
whatever a peer sends. A device also does not keep an entry whose `seq` is
more than a minute above its own clock in milliseconds: no history gets there
by counting its entries, and an entry up there would leave no room above it
for the ones added later. Its own entries never go above its clock, so what a
peer sent cannot make other devices refuse them. An entry has no id of its own
on the wire, so none can pose as another. The UI presents a flat **Shared** list for devices and rooms. There
is no "current clipboard" card anymore: in manual and auto-share modes,
entries are things you may copy deliberately; only `mirror` writes received
entries to the OS clipboard automatically.

## Threat model (v1)

The LAN is trusted by default: any device on it may sync, and anyone can join a
room. `--untrusted` opts into the safer preset: strict pairing, manual share
mode, and no mDNS advertisement of our joined room names.

A device's id is its public key. Every sync connection starts with a Noise `XX`
handshake that proves both ids, and is encrypted from then on, so nobody can
take the place of a paired device or listen in on a connection. Before a
connection, mDNS is only a hint: a dial that another device answers is closed.
The first pairing is trust on first use, and the UI shows the keys to compare.

Two things stay unproven. A device's name is whatever it calls itself, and an
entry says which device created it without a proof, so whoever may hand you
entries can put another device's id on one: your own devices in the personal
scope, and anyone in a room. That, and that a blocked device can make itself a
new key, makes blocking weaker than pairing.

Any device on the network can open connections, so only so many may be open at
once: 64 from one address and 192 in total, whatever they are for. Further ones
are closed right away. Two devices can therefore share at most 63 rooms next to
the personal clipboard. The limit goes by address because ids are free to make.
It keeps one busy device from locking out the others, but not one that takes
several addresses. This machine is not limited, so the others leave room for its
own web UI.

On the roadmap: optional room codes, so that a room can be closed to strangers.
