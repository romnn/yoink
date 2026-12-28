//! Peer-to-peer document sync over `WebSockets`.
//!
//! # Wire protocol (version 4)
//!
//! A connection starts with the three messages of a Noise `XX` handshake
//! (`Noise_XX_25519_ChaChaPoly_BLAKE2s`), the dialing side first. Each is a
//! binary WebSocket message: one byte with the protocol version, then the
//! Noise message. A peer whose first byte is another version is refused.
//!
//! The handshake proves to each side that the other holds the secret key its
//! device id is the public half of. The id of a peer is taken from there and
//! nowhere else, so copying the id another device announces over mDNS gets
//! nobody in.
//!
//! Everything after the handshake is encrypted with the keys it agreed on.
//! Every frame is a binary WebSocket message, split into Noise messages of up
//! to 65535 bytes, and its first byte is a tag:
//!
//! | tag    | name   | payload                                          |
//! |--------|--------|--------------------------------------------------|
//! | `0x01` | HELLO  | JSON `{"device_name","scope"}`                   |
//! | `0x02` | ACCEPT | none; the sender took the peer's HELLO           |
//! | `0x03` | ENTRY  | one [`ClipEntry`](yoink_core::ClipEntry) as JSON |
//!
//! `scope` is the string form of [`Scope`] (`"devices"` or `"room:{name}"`)
//! and selects the history the connection syncs. Each connection carries
//! exactly one scope, so a peer pair sharing the personal clipboard and two
//! rooms holds three independent connections. A HELLO whose scope fails to
//! parse is rejected.
//!
//! Devices hand each other single entries and nothing else. No frame removes
//! an entry or carries more than one, and no frame is larger than
//! [`MAX_FRAME_BYTES`], which the largest entry a device can create fits. What
//! a device keeps of the entries it is handed is decided by its
//! [`ClipDoc`] alone, the same way on every device, so the
//! order and the route entries arrive by do not matter and sending one twice
//! changes nothing. In the personal scope a device keeps, and passes on, only
//! entries that it or a device it trusts has created.
//!
//! HELLO exchange: the dialing side sends HELLO first, carrying the scope it
//! wants to sync; the accepting side answers with its own HELLO echoing that
//! scope. A side that receives a HELLO with a scope other than the one it
//! dialed, or from a peer it does not accept in that scope, closes the socket
//! — **no document data may be sent before the peer's HELLO has been
//! validated**.
//! Acceptance is scope-specific. By default the LAN is trusted: a `devices`
//! HELLO is accepted from any device not explicitly blocked. With
//! `--require-pairing` it flips to an allowlist — accepted only from an
//! explicitly paired device id (so personal sync happens iff *both* devices
//! paired each other). A `room:{name}` HELLO is accepted iff this instance
//! currently has that room joined; device trust deliberately does not govern
//! rooms — open join is the design. A valid
//! HELLO for a `(device id, scope)` pair that already has a connection
//! *takes over*: the existing connection is assumed to be a zombie (the
//! peer restarted or gave up on it) and is torn down in favor of the new
//! socket; connections to the same device in other scopes are untouched.
//! The existing connection stays open until the peer's ACCEPT arrives on
//! the new socket, because a peer that has not taken the new socket in yet
//! would take the close for a disconnect.
//! After validation each side sends ACCEPT, which the peer expects as
//! promptly as the HELLO. Once a side has the peer's
//! ACCEPT it sends every entry of its history as an ENTRY frame, and from then
//! on each entry that enters its history, except those this peer delivered. A
//! device therefore relays what it receives to its other peers, and an entry
//! that changes nothing on arrival, because the receiver has it or keeps only
//! newer ones, is not passed on, so a mesh settles. Both directions run at
//! once and neither waits for the other. Entries only ever follow an ACCEPT:
//! any other frame, an undecodable one or an entry over the size limit ends
//! the connection.
//!
//! A peer is reported as connected ([`SyncEvent::PeerConnected`], carrying
//! the connection's scope) only once its ACCEPT arrives: a
//! side that refuses us sends its HELLO *before* validating ours and then
//! closes without ever sending ACCEPT, so its HELLO alone proves
//! nothing.
//!
//! # Liveness
//!
//! Each side sends a WebSocket ping every [`KEEPALIVE_PING_INTERVAL`] and
//! hangs up after [`KEEPALIVE_IDLE_TIMEOUT`] without *any* inbound traffic
//! (data, ping or pong all count). This bounds how long a silently dead TCP
//! connection can shadow a peer and block its reconnect. A peer that is slow
//! to read only delays its own entries: each connection reads the history at
//! the pace its peer takes them.
//!
//! # Dial rule
//!
//! Both sides of a peer pair may discover each other, so to avoid duplicate
//! connections only the side with the lexicographically *smaller* device id
//! dials; the other side waits for the inbound connection. The exception is a
//! room this device is in but does not announce: the peer cannot know about
//! it and will not dial, so this device does, whatever the ids. Two devices
//! that both do not announce a room never find each other in it. Dialing is per
//! `(peer, scope)`: a peer is dialed in the `devices` scope when it is
//! trusted (not blocked by default, or paired under `--require-pairing`), and
//! in a room scope when the room is in our joined
//! set *and* the peer advertises that room over mDNS. Failed attempts —
//! TCP/WebSocket errors, handshake failures, and connections closed before
//! the peer's ACCEPT (i.e. the peer refused us) — retry with
//! exponential backoff (1s doubling to 30s) while the peer remains
//! discovered, eligible in that scope and disconnected; after an established
//! connection ends the dialer retries after 1s with the backoff reset.
//!
//! Distrusting a device (blocking it, or unpairing it under
//! `--require-pairing`) removes its entries from the personal history, and
//! hangs up and stops dialing only its `devices`-scope
//! connection; room connections to the same device survive, because trust
//! does not govern rooms. Leaving a room cancels the room's dial loops and
//! hangs up all its connections.

mod connection;
mod dialer;
mod frames;
mod inbound;
mod secure;
mod socket;

use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use inbound::InboundSlots;
use parking_lot::Mutex;
pub use secure::DeviceKey;
use socket::PeerSocket;
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use yoink_core::{DeviceInfo, DocSet, MAX_ENTRY_BYTES, Scope, sanitize_room_name};
use yoink_discovery::PeerInfo;

const EVENT_QUEUE: usize = 64;

/// Largest frame a peer may send.
///
/// It fits the JSON of the largest entry a device can create: JSON spends at most six bytes
/// on one byte of a string (`\u0000`), and the rest covers the tag, the field names and the
/// two numbers.
pub const MAX_FRAME_BYTES: usize = 6 * MAX_ENTRY_BYTES + 256;

/// The cap both ends put on a WebSocket message: the largest frame, encrypted.
pub const MAX_MESSAGE_BYTES: usize = secure::sealed_len(MAX_FRAME_BYTES);

/// How often a connection sends a WebSocket ping when otherwise idle.
pub const KEEPALIVE_PING_INTERVAL: Duration = Duration::from_secs(15);

/// How long a connection may go without any inbound traffic before it is
/// considered dead and hung up. Must comfortably exceed
/// [`KEEPALIVE_PING_INTERVAL`] so a healthy peer's pongs always arrive in
/// time.
pub const KEEPALIVE_IDLE_TIMEOUT: Duration = Duration::from_secs(45);

/// Connection lifecycle notifications the manager pushes to the app loop, one
/// per `(device id, scope)`. The app uses them to drive its connected-peers
/// view; the carried [`Scope`] distinguishes the personal clipboard from each
/// joined room so a peer present in several scopes shows up once per scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncEvent {
    /// A peer's connection in `scope` became live and proved it accepted us.
    ///
    /// Emitted once the peer's ACCEPT proves it accepted us.
    /// May be emitted for an already-connected peer without an intervening
    /// [`SyncEvent::PeerDisconnected`]: a new connection for the same
    /// `(device id, scope)` takes over the old one (see the crate docs on
    /// takeover).
    PeerConnected {
        /// Stable id of the peer device, which it has proven to own.
        device_id: String,
        /// Human-readable label from the peer's HELLO, so the app can name a
        /// peer that connected before (or without) being resolved via mDNS.
        device_name: String,
        /// Which shared space this connection syncs; lets the app attribute
        /// the peer to the personal clipboard or a specific joined room.
        scope: Scope,
    },
    /// A previously-announced connection in `scope` ended (peer hung up, was
    /// distrusted, or the room was left).
    PeerDisconnected {
        /// Stable id of the peer device whose connection ended.
        device_id: String,
        /// Which shared space the now-ended connection had been syncing.
        scope: Scope,
    },
}

/// Owns all peer connections (inbound and dialed), the personal-scope trust
/// state and the joined-room set.
///
/// Discovery, device-trust and room-membership changes are pushed in by the app
/// loop via [`SyncManager::peer_discovered`] / [`SyncManager::peer_lost`] /
/// [`SyncManager::set_trusted`] / [`SyncManager::join_room`] /
/// [`SyncManager::leave_room`]; the manager reacts by dialing, hanging up,
/// or accepting connections.
pub struct SyncManager {
    docs: Arc<DocSet>,
    device: DeviceInfo,
    /// Proves to peers that `device.id` is ours.
    key: DeviceKey,
    state: Mutex<State>,
    inbound: InboundSlots,
    events: mpsc::Sender<SyncEvent>,
    /// Lets `&self` methods hand a manager reference to spawned tasks
    /// without forcing `self: &Arc<Self>` on them.
    self_ref: Weak<Self>,
    /// Distinguishes successive connections/dialers for the same peer so a
    /// task tearing down only ever removes its *own* registry entry.
    generation: AtomicU64,
}

/// How the personal-clipboard (`Devices`) scope decides which peers may sync,
/// seeded from CLI flags and persisted config.
#[derive(Debug, Clone, Default)]
pub struct TrustSettings {
    /// Use the strict allowlist model (`--require-pairing`): peers must be
    /// explicitly paired. When false (default) the LAN is trusted and only
    /// blocked peers are refused.
    pub require_pairing: bool,
    /// Devices explicitly paired; consulted only under `require_pairing`.
    pub allowed: HashSet<String>,
    /// Devices explicitly blocked; consulted only in the default trust model.
    pub blocked: HashSet<String>,
}

/// The rooms a [`SyncManager`] starts out in, and whether peers get to know.
#[derive(Debug, Clone, Default)]
pub struct RoomSettings {
    /// Sanitized names of the rooms to join.
    pub joined: HashSet<String>,
    /// Whether to announce joined rooms on the network. Off under `--untrusted`.
    pub announce: bool,
}

/// Connections and dial loops are keyed per peer *and* scope: one device may
/// hold a devices connection and several room connections at once, each
/// syncing its own document.
pub(crate) type ConnKey = (String, Scope);

#[derive(Default)]
struct State {
    /// When true (`--require-pairing`) the personal scope is an allowlist
    /// gated by `allowed`; when false (default) the LAN is trusted and only
    /// `blocked` keeps a device out.
    require_pairing: bool,
    /// Devices explicitly paired, consulted only under `require_pairing`.
    allowed: HashSet<String>,
    /// Devices explicitly blocked, consulted only in the default trust model.
    blocked: HashSet<String>,
    /// Names of the rooms this instance currently has open. Governs which
    /// room HELLOs are accepted and which room scopes are dialed.
    joined: HashSet<String>,
    /// Whether joined rooms are announced at all.
    announce_rooms: bool,
    peers: HashMap<String, PeerInfo>,
    connections: HashMap<ConnKey, ConnectionHandle>,
    /// Lets a revocation wait until the sockets that `connections` let go of are gone.
    ///
    /// Each registered connection holds a receiver as long as it has its socket, so the sender
    /// of a peer and scope is closed once none is left.
    open_sockets: HashMap<ConnKey, watch::Sender<()>>,
    dialers: HashMap<ConnKey, DialerHandle>,
}

impl State {
    /// Whether `device_id` may sync the personal clipboard with us under the
    /// active trust model: allowlisted under `require_pairing`, otherwise
    /// trusted unless explicitly blocked.
    fn devices_trusted(&self, device_id: &str) -> bool {
        if self.require_pairing {
            self.allowed.contains(device_id)
        } else {
            !self.blocked.contains(device_id)
        }
    }

    /// Notes a socket in [`Self::open_sockets`] until the returned receiver is dropped.
    fn open_socket(&mut self, key: &ConnKey) -> watch::Receiver<()> {
        self.open_sockets.retain(|_, sockets| !sockets.is_closed());
        self.open_sockets
            .entry(key.clone())
            .or_default()
            .subscribe()
    }

    /// The joined rooms that peers can learn of from our announcement.
    fn announced_rooms(&self) -> Vec<&str> {
        if self.announce_rooms {
            yoink_discovery::rooms_that_fit(&self.joined)
        } else {
            Vec::new()
        }
    }
}

/// A live, handshake-complete connection.
struct ConnectionHandle {
    generation: u64,
    /// Dropping it makes the connection task tear the socket down immediately — even
    /// mid-send, so a peer wedged in TCP backpressure cannot keep the socket
    /// open.
    ///
    /// Nothing is ever sent, and it never leaves the registry.
    /// Whoever removes a handle under the state lock has therefore hung up every socket of
    /// that peer and scope, and no socket stays open that the registry does not know of.
    hangup: oneshot::Sender<Infallible>,
    /// Whether [`SyncEvent::PeerConnected`] has been emitted for this entry,
    /// so whoever removes it knows whether a `PeerDisconnected` is owed.
    /// Only read or written under the state lock.
    announced: bool,
    /// Whether the side with the smaller device id dialed it, which is the one to keep when both
    /// did.
    dialed_by_smaller_id: bool,
    /// The [`Self::hangup`] of the connection this one replaced.
    ///
    /// Kept until the peer's ACCEPT, which the peer sends only after it has registered this
    /// connection.
    /// If the old one closed earlier, the peer could take that for a disconnect.
    replaced: Option<oneshot::Sender<Infallible>>,
}

struct DialerHandle {
    generation: u64,
    /// Sending (or dropping the handle, which closes the channel) stops the
    /// dial loop before its next attempt. A live connection the dial task is
    /// currently pumping is deliberately unaffected — see `peer_lost`.
    cancel: watch::Sender<()>,
}

impl SyncManager {
    /// `key` is this device's identity, and `device_name` what peers call it.
    /// `trust` seeds the personal-scope trust model (allowlist vs. trust-the-
    /// LAN, plus the persisted paired/blocked sets) and `rooms` the
    /// room membership; every seeded room is joined exactly as if
    /// [`SyncManager::join_room`] had been called (its doc is created in
    /// `docs` when missing).
    pub fn new(
        docs: Arc<DocSet>,
        key: DeviceKey,
        device_name: String,
        trust: TrustSettings,
        rooms: &RoomSettings,
    ) -> (Arc<Self>, mpsc::Receiver<SyncEvent>) {
        let (events_tx, events_rx) = mpsc::channel(EVENT_QUEUE);
        let manager = Arc::new_cyclic(|weak| Self {
            docs,
            device: DeviceInfo {
                id: key.device_id(),
                name: device_name,
            },
            key,
            state: Mutex::new(State {
                require_pairing: trust.require_pairing,
                allowed: trust.allowed,
                blocked: trust.blocked,
                announce_rooms: rooms.announce,
                ..State::default()
            }),
            inbound: InboundSlots::default(),
            events: events_tx,
            self_ref: weak.clone(),
            generation: AtomicU64::new(0),
        });
        for room in &rooms.joined {
            manager.join_room(room);
        }
        (manager, events_rx)
    }

    /// Change whether `device_id` is trusted for the `devices` scope. Under
    /// the default trust model this unblocks (`trusted = true`) or blocks it;
    /// under `--require-pairing` it pairs or unpairs it. Becoming distrusted
    /// disconnects any live devices-scope connection, stops dialing and
    /// removes the device's entries from the personal history;
    /// becoming trusted dials if the peer is currently discovered (and the
    /// dial rule elects us). Room connections to the same device are
    /// unaffected either way — trust does not govern rooms.
    ///
    /// Once this completes for a distrusted device, no entry is sent to it or
    /// taken in from it in the `devices` scope any more.
    pub async fn set_trusted(&self, device_id: &str, trusted: bool) {
        let key: ConnKey = (device_id.to_string(), Scope::Devices);
        let sockets = {
            let mut state = self.state.lock();
            if state.require_pairing {
                if trusted {
                    state.allowed.insert(device_id.to_string());
                } else {
                    state.allowed.remove(device_id);
                }
            } else if trusted {
                state.blocked.remove(device_id);
            } else {
                state.blocked.insert(device_id.to_string());
            }
            if state.devices_trusted(device_id) {
                None
            } else {
                // Now distrusted: drop the live connection and stop dialing.
                self.docs.devices().remove_entries_of(device_id);
                state.dialers.remove(&key);
                self.disconnect(&mut state, &key);
                state.open_sockets.remove(&key)
            }
        };
        if let Some(sockets) = sockets {
            sockets.closed().await;
        }
        // A no-op unless the device is now trusted, discovered and ours to dial.
        self.maybe_spawn_dialer(device_id, &Scope::Devices);
    }

    /// Whether `device_id` is currently trusted for the `devices` scope under
    /// the active model (paired under `--require-pairing`, otherwise simply
    /// not blocked).
    #[must_use]
    pub fn is_trusted(&self, device_id: &str) -> bool {
        self.state.lock().devices_trusted(device_id)
    }

    /// Whether the strict allowlist model (`--require-pairing`) is active.
    #[must_use]
    pub fn require_pairing(&self) -> bool {
        self.state.lock().require_pairing
    }

    /// Whether `device_id` has been explicitly listed — paired under
    /// `--require-pairing`, blocked otherwise. Such devices stay in the UI
    /// registry even after their mDNS announcement disappears so the user can
    /// still unpair/unblock them.
    #[must_use]
    pub fn is_explicitly_listed(&self, device_id: &str) -> bool {
        let state = self.state.lock();
        if state.require_pairing {
            state.allowed.contains(device_id)
        } else {
            state.blocked.contains(device_id)
        }
    }

    /// Snapshot of the explicitly paired devices (allowlist model), for
    /// persisting to config.
    #[must_use]
    pub fn allowed(&self) -> HashSet<String> {
        self.state.lock().allowed.clone()
    }

    /// Snapshot of the explicitly blocked devices (default trust model), for
    /// persisting to config.
    #[must_use]
    pub fn blocked(&self) -> HashSet<String> {
        self.state.lock().blocked.clone()
    }

    /// Device ids with a live, handshake-complete connection in `scope`.
    pub fn connected(&self, scope: &Scope) -> HashSet<String> {
        self.state
            .lock()
            .connections
            .iter()
            .filter(|((_, connection_scope), handle)| connection_scope == scope && handle.announced)
            .map(|((device_id, _), _)| device_id.clone())
            .collect()
    }

    /// Open a room: create its doc when missing (joining doubles as
    /// creation) and dial every discovered
    /// peer that advertises the room. Idempotent — joining an already-joined
    /// room is a no-op. `name` must already be sanitized
    /// ([`sanitize_room_name`]); anything else is ignored with a warning,
    /// since an unsanitizable name can never round-trip the wire encoding.
    ///
    /// The room doc itself is *not* removed by [`SyncManager::leave_room`];
    /// the app owns doc lifecycle (currently dropping room docs on leave,
    /// because history is in-memory only).
    pub fn join_room(&self, name: &str) {
        if sanitize_room_name(name).as_deref() != Some(name) {
            tracing::warn!(room = name, "ignoring join for unsanitized room name");
            return;
        }
        let peers: Vec<PeerInfo> = {
            let mut state = self.state.lock();
            if !state.joined.insert(name.to_string()) {
                return;
            }
            // Joining doubles as creation: the room's connections look the doc up here.
            drop(self.docs.get_or_create(&Scope::room(name)));
            state.peers.values().cloned().collect()
        };
        // Every room, since this one may have taken another's space in the announcement.
        for peer in &peers {
            self.dial_in_rooms(peer);
        }
    }

    /// The rooms to announce on the network, sorted: the joined ones, as far as an
    /// announcement has space for them, or none if rooms are not announced.
    #[must_use]
    pub fn announced_rooms(&self) -> Vec<String> {
        let state = self.state.lock();
        let rooms = state.announced_rooms();
        if state.announce_rooms && rooms.len() < state.joined.len() {
            tracing::warn!(
                announced = rooms.len(),
                joined = state.joined.len(),
                "too many joined rooms to announce them all"
            );
        }
        rooms.into_iter().map(str::to_string).collect()
    }

    /// Close a room: cancel its dial loops and hang up all
    /// its connections (each announced one emits a
    /// [`SyncEvent::PeerDisconnected`] carrying the room scope). Subsequent
    /// inbound HELLOs for the room are refused until it is joined again.
    ///
    /// Once this completes, no entry of the room is sent or taken in any more.
    pub async fn leave_room(&self, name: &str) {
        let scope = Scope::room(name);
        let open_sockets: Vec<watch::Sender<()>> = {
            let mut state = self.state.lock();
            if !state.joined.remove(name) {
                return;
            }
            state
                .dialers
                .retain(|(_, dialer_scope), _| *dialer_scope != scope);
            let connection_keys: Vec<ConnKey> = state
                .connections
                .keys()
                .filter(|(_, connection_scope)| *connection_scope == scope)
                .cloned()
                .collect();
            for key in &connection_keys {
                self.disconnect(&mut state, key);
            }
            state
                .open_sockets
                .extract_if(|(_, socket_scope), _| *socket_scope == scope)
                .map(|(_, sockets)| sockets)
                .collect()
        };
        for sockets in open_sockets {
            sockets.closed().await;
        }
    }

    /// Discovery reported a peer (new or re-resolved with fresh addresses
    /// and room advertisements).
    pub fn peer_discovered(self: &Arc<Self>, peer: PeerInfo) {
        if peer.device_id == self.device.id {
            // Discovery filters our own announcement, but stay defensive: a
            // self-dial would tie up a connection slot until the handshake
            // rejects it.
            return;
        }
        let discovered = peer.clone();
        self.state.lock().peers.insert(peer.device_id.clone(), peer);
        self.maybe_spawn_dialer(&discovered.device_id, &Scope::Devices);
        self.dial_in_rooms(&discovered);
    }

    /// Dials `peer` in every room it announces, as far as that is on us.
    fn dial_in_rooms(&self, peer: &PeerInfo) {
        for room in &peer.rooms {
            self.maybe_spawn_dialer(&peer.device_id, &Scope::room(room));
        }
    }

    /// Discovery reported a peer gone; stops any dial loops for it in every
    /// scope.
    pub fn peer_lost(&self, device_id: &str) {
        let dialers: Vec<DialerHandle> = {
            let mut state = self.state.lock();
            state.peers.remove(device_id);
            let keys: Vec<ConnKey> = state
                .dialers
                .keys()
                .filter(|(dialer_id, _)| dialer_id == device_id)
                .cloned()
                .collect();
            keys.iter()
                .filter_map(|key| state.dialers.remove(key))
                .collect()
        };
        for dialer in dialers {
            let _ = dialer.cancel.send(());
        }
        // Established connections are deliberately left alone: mDNS
        // announcements flap while a working socket keeps syncing fine.
    }

    /// Serve an inbound peer connection: the axum `/sync` route hands its
    /// upgrade request here. The connection's scope is whatever the peer's
    /// HELLO asks for.
    ///
    /// Refused right away when `address`, which the request comes from, or all
    /// of them together have too many connections open. A device that dials
    /// tries again later.
    ///
    /// The WebSocket is capped at [`MAX_MESSAGE_BYTES`], since nothing a peer
    /// sends is trusted before its HELLO is validated.
    pub fn accept(
        self: &Arc<Self>,
        upgrade: axum::extract::ws::WebSocketUpgrade,
        address: IpAddr,
    ) -> Response {
        let Some(slot) = self.inbound.claim(address) else {
            tracing::debug!(%address, "too many connections; refusing another");
            // Otherwise the refused socket would stay open for another request.
            let close = [(header::CONNECTION, "close")];
            return (StatusCode::SERVICE_UNAVAILABLE, close).into_response();
        };
        let manager = Arc::clone(self);
        upgrade
            .max_message_size(MAX_MESSAGE_BYTES)
            .max_frame_size(MAX_MESSAGE_BYTES)
            .on_upgrade(move |socket| async move {
                // Held until the socket is closed.
                let _slot = slot;
                manager
                    .run_connection(PeerSocket::inbound(socket), None)
                    .await;
            })
    }

    fn next_generation(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::Relaxed)
    }

    fn emit(&self, event: SyncEvent) {
        // try_send so a stalled consumer cannot wedge connection tasks; the
        // queue is deep enough that loss means the app loop is gone anyway.
        if let Err(err) = self.events.try_send(event) {
            tracing::warn!(%err, "dropping sync event");
        }
    }

    /// Removes the connection of `key` from the registry, which hangs it up along with the one
    /// it replaced, and emits the disconnect iff the peer had been announced.
    ///
    /// The handle is dropped here, under the state lock that `state` was borrowed from.
    /// A handle taken out of the lock would keep sockets open that no revocation can find.
    fn disconnect(&self, state: &mut State, key: &ConnKey) {
        let Some(handle) = state.connections.remove(key) else {
            return;
        };
        let (device_id, scope) = key;
        if handle.announced {
            tracing::info!(peer = %device_id, %scope, "peer disconnected");
            self.emit(SyncEvent::PeerDisconnected {
                device_id: device_id.clone(),
                scope: scope.clone(),
            });
        } else {
            // Never announced: a refused/failed handshake, not a real
            // session — logging it as a disconnect reads like flapping.
            tracing::debug!(peer = %device_id, %scope, "connection closed before announcement");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::{ConnectionOutcome, Dialed};
    use crate::socket;
    use tokio::task::JoinHandle;

    fn manager(key: [u8; 32], rooms: &RoomSettings) -> Arc<SyncManager> {
        let (manager, _events) = SyncManager::new(
            Arc::new(DocSet::new()),
            DeviceKey::from_bytes(key),
            "device".into(),
            TrustSettings::default(),
            rooms,
        );
        manager
    }

    /// Connects two devices, and returns the task of each end.
    async fn connect(
        dialing: &Arc<SyncManager>,
        accepting: &Arc<SyncManager>,
    ) -> Option<[JoinHandle<ConnectionOutcome>; 2]> {
        let (dialed, accepted) = socket::tests::pair().await?;
        let target = Dialed {
            peer_id: accepting.device.id.clone(),
            scope: Scope::Devices,
            dialer: 0,
        };
        let (dialing, accepting) = (Arc::clone(dialing), Arc::clone(accepting));
        Some([
            tokio::spawn(async move { dialing.run_connection(dialed, Some(target)).await }),
            tokio::spawn(async move { accepting.run_connection(accepted, None).await }),
        ])
    }

    /// Two devices can dial each other at once, and have to agree on the connection to keep.
    #[tokio::test]
    async fn a_connection_dialed_by_the_smaller_id_is_not_replaced_by_the_other() {
        let mut managers = [[1; 32], [2; 32]].map(|key| manager(key, &RoomSettings::default()));
        managers.sort_by(|a, b| a.device.id.cmp(&b.device.id));
        let [smaller, larger] = managers;
        let connected = || {
            [&smaller, &larger]
                .iter()
                .all(|device| !device.connected(&Scope::Devices).is_empty())
        };

        // A machine that stalls can make the devices give up on each other, so this may take
        // more than one try.
        let [mut dialed, mut accepted] = loop {
            let ends = connect(&smaller, &larger).await.unwrap();
            while !connected() && !ends.iter().any(JoinHandle::is_finished) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            if connected() {
                break ends;
            }
        };

        let [late_dialed, late_accepted] = connect(&larger, &smaller).await.unwrap();
        tokio::select! {
            late = async { tokio::join!(late_dialed, late_accepted) } => {
                let (Ok(late_dialed), Ok(late_accepted)) = late else {
                    panic!("a connection task panicked");
                };
                assert_eq!(late_dialed, ConnectionOutcome::Failed);
                assert_eq!(late_accepted, ConnectionOutcome::Failed);
            }
            _ = &mut dialed => panic!("the smaller id's connection was replaced"),
            _ = &mut accepted => panic!("the smaller id's connection was replaced"),
        }
        assert!(connected());
    }

    /// When a replacement ends early, the registry lets go of the connection before it too,
    /// whose socket can still be open for a moment.
    #[tokio::test]
    async fn a_revocation_waits_for_a_socket_without_a_registered_connection() {
        let rooms = RoomSettings {
            joined: HashSet::from(["attic".to_string()]),
            announce: true,
        };
        let manager = manager([1; 32], &rooms);
        for scope in [Scope::Devices, Scope::room("attic")] {
            let mut revocation = std::pin::pin!(async {
                match &scope {
                    Scope::Devices => manager.set_trusted("peer", false).await,
                    Scope::Room(name) => manager.leave_room(name).await,
                }
            });
            {
                let key = ("peer".to_string(), scope.clone());
                let _socket = manager.state.lock().open_socket(&key);
                assert!(futures_util::poll!(&mut revocation).is_pending());
            }
            // The socket is gone now.
            revocation.await;
        }
    }
}
