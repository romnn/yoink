//! Per-connection protocol driver shared by inbound and dialed sockets:
//! handshake, registration, then handing entries back and forth until the socket closes, goes
//! silent past the keepalive deadline, or the manager hangs up.

use crate::frames::{self, Frame, Hello};
use crate::secure::{SecureSink, SecureSocket, SecureStream};
use crate::socket::{Incoming, PeerSocket};
use crate::{ConnKey, ConnectionHandle, Keepalive, SyncEvent, SyncManager};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;
use yoink_core::{ClipDoc, ClipEntry, Scope, TooLarge};

/// How long a peer has to prove who it is and send its HELLO, and then to accept ours.
const INTRODUCTION_TIMEOUT: Duration = Duration::from_secs(5);
/// Closing a wedged TCP connection can itself block (the close frame is just
/// another write), so teardown gives up on politeness after this long and
/// lets the socket drop.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(3);
/// How a connection ended, from the dialer's perspective.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConnectionOutcome {
    /// The peer proved it accepted us (sent ACCEPT) and
    /// `PeerConnected` was emitted; redialing may start fresh.
    Established,
    /// Ended before the peer sent ACCEPT: connect/handshake
    /// failure, local rejection, or the peer refusing us and closing. The
    /// dialer must treat this as a failed attempt and keep backing off.
    Failed,
}

/// Who is on the other end of a connection and what they want to sync.
struct Peer {
    /// Proven by the handshake.
    device_id: String,
    /// Only a label: whatever the peer calls itself.
    device_name: String,
    scope: Scope,
}

/// What a dial loop set out to reach.
pub(crate) struct Dialed {
    pub(crate) peer_id: String,
    pub(crate) scope: Scope,
    /// The generation of the dial loop, so registration knows not to cancel it as redundant.
    pub(crate) dialer: u64,
}

/// A peer that has proven who it is, on the socket it did so.
struct Introduced {
    socket: SecureSocket,
    peer: Peer,
}

/// Identity and resources of a validated, registered connection, bundled for
/// the frame loop.
struct Registered<'a> {
    peer: &'a Peer,
    doc: &'a ClipDoc,
    generation: u64,
    keepalive: Keepalive,
}

impl SyncManager {
    /// Exchange HELLOs and return the peer's, or `None` if that fails.
    ///
    /// The dialing side leads with its HELLO so the accepting side learns the
    /// requested scope; the accepting side answers by echoing the scope back.
    /// Either way our HELLO goes out before the peer's is validated: HELLO
    /// carries no document data, and a refused dialer relies on seeing
    /// HELLO-then-close (rather than silence) from us.
    async fn exchange_hellos(
        &self,
        socket: &mut SecureSocket,
        dialed: Option<&Dialed>,
    ) -> Option<Hello> {
        if let Some(dialed) = dialed {
            let hello = self.hello_frame(dialed.scope.clone());
            socket.sink.send(&hello).await.ok()?;
            recv_hello(&mut socket.stream).await
        } else {
            let peer = recv_hello(&mut socket.stream).await?;
            let hello = self.hello_frame(peer.scope.clone());
            socket.sink.send(&hello).await.ok()?;
            Some(peer)
        }
    }

    /// Whether the device that proved to be `peer_id` is one to say anything to:
    /// not ourselves, and on a dialed socket the device we dialed.
    ///
    /// Another one answers a dial when it took over the address or announces an
    /// id it does not own.
    fn is_expected(&self, peer_id: &str, dialed: Option<&Dialed>) -> bool {
        if peer_id == self.device.id {
            tracing::debug!("connected to ourselves; closing");
            return false;
        }
        if let Some(dialed) = dialed
            && dialed.peer_id != peer_id
        {
            tracing::warn!(dialed = %dialed.peer_id, answered = %peer_id, "another device answered; refusing");
            return false;
        }
        true
    }

    /// Find out who is on the other end of `socket` and what they want to sync:
    /// the handshake proves their id, and the HELLOs name the scope. `None` if
    /// that fails or the peer is not one to sync with; the socket is closed
    /// then.
    async fn introduce(&self, socket: PeerSocket, dialed: Option<&Dialed>) -> Option<Introduced> {
        let mut socket = SecureSocket::establish(socket, &self.key)
            .await
            .inspect_err(|err| tracing::warn!(%err, "no secure connection to a peer"))
            .ok()?;
        if !self.is_expected(&socket.peer_id, dialed) {
            close_socket(socket).await;
            return None;
        }
        let Some(hello) = self.exchange_hellos(&mut socket, dialed).await else {
            close_socket(socket).await;
            return None;
        };
        let peer = Peer {
            device_id: socket.peer_id.clone(),
            device_name: hello.device_name,
            scope: hello.scope,
        };
        if let Some(dialed) = dialed
            && dialed.scope != peer.scope
        {
            tracing::warn!(
                peer = %peer.device_id,
                dialed = %dialed.scope,
                answered = %peer.scope,
                "peer answered with a different scope; refusing"
            );
            close_socket(socket).await;
            return None;
        }
        Some(Introduced { socket, peer })
    }

    /// Runs a connection from its first byte to its end.
    ///
    /// `dialed` is `None` for an inbound socket, whose peer and scope are learned
    /// from it.
    pub(crate) async fn run_connection(
        self: &Arc<Self>,
        socket: PeerSocket,
        dialed: Option<Dialed>,
    ) -> ConnectionOutcome {
        let introduction = self.introduce(socket, dialed.as_ref());
        let introduced = tokio::time::timeout(INTRODUCTION_TIMEOUT, introduction).await;
        let Some(Introduced { mut socket, peer }) = introduced.ok().flatten() else {
            return ConnectionOutcome::Failed;
        };
        // From here on `peer.scope` is the connection's scope: it is what an
        // inbound peer asked for, and a dialed socket just verified the echo.

        // The doc is fetched outside the state lock; whether the scope is
        // still accepted is checked inside it, so a concurrent join/leave
        // resolves to either "refused" or "registered and swept by
        // leave_room" — never a live connection for an unjoined room.
        let doc = self.docs.get(&peer.scope);
        let key: ConnKey = (peer.device_id.clone(), peer.scope.clone());
        // Both ends come to the same answer, whichever of them dialed.
        let dialed_by_smaller_id = dialed.is_some() == (self.device.id < peer.device_id);
        let owning_dialer = dialed.map(|dialed| dialed.dialer);
        let (hangup_tx, hangup_rx) = watch::channel(false);
        let generation = self.next_generation();
        // Validation + registration must be atomic, and the guard must be
        // fully out of scope before the close().await paths below.
        let (verdict, displaced, keepalive) = {
            let mut state = self.state.lock();
            let keepalive = state.keepalive;
            let accepted = match &peer.scope {
                // Rooms are open spaces: membership, not device trust, gates
                // them. The personal scope trusts the LAN by default (only
                // blocked devices are refused) unless `--require-pairing`.
                Scope::Devices => state.devices_trusted(&peer.device_id),
                Scope::Room(name) => state.joined.contains(name),
            };
            if !accepted {
                let reason = match &peer.scope {
                    Scope::Devices if state.require_pairing => "refusing unpaired device",
                    Scope::Devices => "refusing blocked device",
                    Scope::Room(_) => "refusing a room we have not joined",
                };
                (Err(reason), None, keepalive)
            } else if !dialed_by_smaller_id
                && state
                    .connections
                    .get(&key)
                    .is_some_and(|old| old.dialed_by_smaller_id)
            {
                // Both sides dialed at once, which they do while they disagree on whether this
                // device or the peer announces a room.
                // Each keeping the newer connection could close both.
                (Err("already connected"), None, keepalive)
            } else if let Some(doc) = doc {
                // Takeover: a fresh HELLO for an already-connected
                // (device, scope) pair means the existing connection is
                // probably a zombie (the peer restarted or timed out on its
                // side) — prefer the new socket. The old entry's `announced`
                // state carries over so the app's view (peer is connected)
                // stays consistent even if this connection dies before
                // announcing itself.
                let displaced = state.connections.remove(&key);
                let announced = displaced.as_ref().is_some_and(|old| old.announced);
                state.connections.insert(
                    key.clone(),
                    ConnectionHandle {
                        generation,
                        hangup: hangup_tx,
                        announced,
                        dialed_by_smaller_id,
                    },
                );
                // An inbound connection can win a race against our own dialer
                // for the same peer and scope; that dialer is now redundant.
                // A dialed connection must leave its own dial loop alone — it
                // is the one driving us and handles its own retry/backoff.
                if state
                    .dialers
                    .get(&key)
                    .is_some_and(|dialer| Some(dialer.generation) != owning_dialer)
                {
                    state.dialers.remove(&key);
                }
                (Ok(doc), displaced, keepalive)
            } else {
                // A joined room is guaranteed a doc by join_room, so a miss
                // means the app tore the doc down mid-leave. Refuse rather
                // than sync into nothing.
                tracing::warn!(peer = %peer.device_id, scope = %peer.scope, "no document for scope; refusing");
                (Err("no document for scope"), None, keepalive)
            }
        };
        let doc = match verdict {
            Ok(doc) => doc,
            Err(reason) => {
                tracing::info!(peer = %peer.device_id, scope = %peer.scope, reason, "closing socket after handshake");
                close_socket(socket).await;
                return ConnectionOutcome::Failed;
            }
        };

        // PeerConnected is deliberately NOT emitted yet: a peer that refuses
        // us sends its HELLO before validating ours, so only its ACCEPT
        // proves it accepted us (see `pump`).
        let mut announced = false;
        if socket.sink.send(&frames::accept()).await.is_ok() {
            let registered = Registered {
                peer: &peer,
                doc: &doc,
                generation,
                keepalive,
            };
            announced = self
                .pump(&registered, &mut socket, hangup_rx, displaced)
                .await;
        }

        close_socket(socket).await;
        self.finish_connection(&key, generation);
        if announced {
            ConnectionOutcome::Established
        } else {
            ConnectionOutcome::Failed
        }
    }

    fn hello_frame(&self, scope: Scope) -> Vec<u8> {
        frames::hello(&Hello {
            device_name: self.device.name.clone(),
            scope,
        })
    }

    /// Runs an accepted connection to its end.
    /// Returns whether the peer was announced (`PeerConnected` emitted), which happens once
    /// its ACCEPT arrives.
    ///
    /// Entries then flow in both directions at once.
    /// Neither direction waits for the other, so two devices that each have a full history
    /// for the other cannot block one another with unread data.
    ///
    /// `displaced` is the connection this one replaces.
    /// It stays open until the peer's ACCEPT, which the peer sends only once this connection has
    /// replaced the old one there too.
    /// Closed any earlier, the peer could take the end of the old one for a disconnect.
    async fn pump(
        &self,
        conn: &Registered<'_>,
        socket: &mut SecureSocket,
        mut hangup: watch::Receiver<bool>,
        displaced: Option<ConnectionHandle>,
    ) -> bool {
        // The peer sends ACCEPT as soon as it has validated our HELLO, so it is due as
        // promptly as a HELLO.
        let accepted = tokio::select! {
            () = hangup_signalled(&mut hangup) => false,
            accepted = tokio::time::timeout(INTRODUCTION_TIMEOUT, await_accept(conn, &mut socket.stream)) => {
                accepted.unwrap_or(false)
            }
        };
        if !accepted {
            return false;
        }
        if !self.try_announce(conn.peer, conn.generation) {
            // Whoever took this connection out of the registry also hangs it up.
            // A replacement does so only when the peer has switched over as well.
            hangup_signalled(&mut hangup).await;
            return false;
        }
        if let Some(old) = displaced {
            tracing::info!(peer = %conn.peer.device_id, scope = %conn.peer.scope, "new connection took over; dropping the old one");
            // The old task's generation no longer matches the registry entry, so its teardown
            // neither removes our entry nor emits a spurious `PeerDisconnected`.
            let _ = old.hangup.send(true);
        }
        tokio::select! {
            () = hangup_signalled(&mut hangup) => {}
            () = self.receive_entries(conn, &mut socket.stream) => {}
            () = send_entries(conn, &mut socket.sink) => {}
        }
        true
    }

    /// Takes the peer's entries in until the connection ends or the peer breaks the protocol.
    async fn receive_entries(&self, conn: &Registered<'_>, stream: &mut SecureStream) {
        while let Some(frame) = next_frame(conn, stream).await {
            let Frame::Entry(entry) = frame else {
                tracing::warn!(peer = %conn.peer.device_id, frame = frame.name(), "expected ENTRY; dropping connection");
                return;
            };
            if let Err(err) = self.take_in(conn, entry) {
                tracing::warn!(peer = %conn.peer.device_id, %err, "bad entry; dropping connection");
                return;
            }
        }
    }

    /// Merges an entry of the peer into the history of the connection's scope.
    ///
    /// A peer passes on whatever the devices *it* trusts have added.
    /// In the personal scope, an entry of a device that is not trusted here stays out, so it is
    /// neither shown nor passed on, and takes no space from other entries.
    fn take_in(&self, conn: &Registered<'_>, entry: ClipEntry) -> Result<(), TooLarge> {
        // Held until the entry is in, so that `set_trusted` finds and removes it.
        let state = self.state.lock();
        let trusted = !conn.peer.scope.is_devices()
            || entry.device_id == self.device.id
            || state.devices_trusted(&entry.device_id);
        if !trusted {
            conn.doc.pass_over(entry.seq);
            return Ok(());
        }
        conn.doc.merge(entry, conn.generation)
    }

    /// Emit `PeerConnected` for this connection iff it is still the registered
    /// one; returns false when the entry is gone or replaced (a de-allow,
    /// room leave or takeover won the race), in which case the caller must
    /// wait to be hung up. Emitting under the state lock keeps the event ordered against
    /// removal sites, which read `announced` to decide whether a
    /// `PeerDisconnected` is owed (`emit` never blocks, so holding the lock is
    /// safe).
    fn try_announce(&self, peer: &Peer, generation: u64) -> bool {
        let key: ConnKey = (peer.device_id.clone(), peer.scope.clone());
        let mut state = self.state.lock();
        match state.connections.get_mut(&key) {
            Some(handle) if handle.generation == generation => {
                handle.announced = true;
                tracing::info!(peer = %peer.device_id, name = %peer.device_name, scope = %peer.scope, "peer connected");
                self.emit(SyncEvent::PeerConnected {
                    device_id: peer.device_id.clone(),
                    device_name: peer.device_name.clone(),
                    scope: peer.scope.clone(),
                });
                true
            }
            _ => false,
        }
    }

    fn finish_connection(self: &Arc<Self>, key: &ConnKey, generation: u64) {
        let removed = {
            let mut state = self.state.lock();
            match state.connections.get(key) {
                Some(handle) if handle.generation == generation => state.connections.remove(key),
                // Someone else (set_trusted, leave_room or a takeover)
                // already removed this connection and dealt with the
                // disconnect event.
                _ => None,
            }
        };
        if let Some(handle) = removed {
            if handle.announced {
                tracing::info!(peer = %key.0, scope = %key.1, "peer disconnected");
                self.emit(SyncEvent::PeerDisconnected {
                    device_id: key.0.clone(),
                    scope: key.1.clone(),
                });
            } else {
                // Never announced: a refused/failed handshake, not a real
                // session — logging it as a disconnect reads like flapping.
                tracing::debug!(peer = %key.0, scope = %key.1, "connection closed before announcement");
            }
        }
        // Reconnect if the peer is still discovered and eligible in this
        // scope (and the dial rule elects us). A no-op while our own dial
        // loop is registered — it drives its own retries.
        self.maybe_spawn_dialer_after(&key.0, &key.1, crate::dialer::REDIAL_DELAY);
    }
}

/// Next frame from the peer, or `None` when the connection ended, sent something
/// undecodable, or stayed silent past the keepalive deadline.
/// Pings and pongs carry no frame but restart that deadline.
async fn next_frame(conn: &Registered<'_>, stream: &mut SecureStream) -> Option<Frame> {
    loop {
        let deadline = Instant::now() + conn.keepalive.idle_timeout;
        let Ok(incoming) = tokio::time::timeout_at(deadline, stream.recv()).await else {
            tracing::info!(peer = %conn.peer.device_id, scope = %conn.peer.scope, "connection silent past keepalive deadline; hanging up");
            return None;
        };
        match incoming? {
            Incoming::Activity => {}
            Incoming::Frame(payload) => {
                return Frame::decode(&payload)
                    .inspect_err(|err| {
                        tracing::warn!(peer = %conn.peer.device_id, %err, "undecodable frame; dropping connection");
                    })
                    .ok();
            }
        }
    }
}

/// Whether the peer's first frame after its HELLO is ACCEPT, which says it took our HELLO.
async fn await_accept(conn: &Registered<'_>, stream: &mut SecureStream) -> bool {
    match next_frame(conn, stream).await {
        Some(Frame::Accept) => true,
        Some(other) => {
            tracing::warn!(peer = %conn.peer.device_id, frame = other.name(), "expected ACCEPT after HELLO; dropping connection");
            false
        }
        None => false,
    }
}

/// Hands the peer every entry of the history it did not deliver itself, then each one that
/// arrives later, and pings while there is nothing to send.
///
/// The history is read one entry at a time, as fast as the peer takes them.
/// A slow peer therefore holds nothing back from the others and only ever gets entries the
/// history still keeps.
async fn send_entries(conn: &Registered<'_>, sink: &mut SecureSink) {
    // Subscribed before the first read, so no entry can arrive unnoticed in between.
    let mut arrivals = conn.doc.subscribe();
    let mut ping_timer = tokio::time::interval_at(
        Instant::now() + conn.keepalive.ping_interval,
        conn.keepalive.ping_interval,
    );
    ping_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut cursor = 0;
    loop {
        while let Some(entry) = conn.doc.next_for_peer(&mut cursor, conn.generation) {
            if sink.send(&frames::entry(&entry)).await.is_err() {
                return;
            }
        }
        tokio::select! {
            // Never fails, as the connection itself holds on to the history.
            Ok(()) = arrivals.changed() => {}
            _ = ping_timer.tick() => {
                if sink.send_ping().await.is_err() {
                    return;
                }
            }
        }
    }
}

/// Completes when the manager signals hangup — explicitly (`send(true)`) or
/// by dropping the connection handle, which closes the channel.
async fn hangup_signalled(hangup: &mut watch::Receiver<bool>) {
    // wait_for checks the current value first and errors when the channel
    // closes, so a signal sent before we got here is never missed.
    let _ = hangup.wait_for(|&fired| fired).await;
}

async fn close_socket(socket: SecureSocket) {
    if tokio::time::timeout(CLOSE_TIMEOUT, socket.sink.close())
        .await
        .is_err()
    {
        tracing::debug!("socket close timed out; dropping it hard");
    }
}

/// The peer's HELLO, or `None` when it sent something else or nothing usable.
async fn recv_hello(stream: &mut SecureStream) -> Option<Hello> {
    loop {
        match stream.recv().await? {
            Incoming::Frame(payload) => {
                return match Frame::decode(&payload) {
                    Ok(Frame::Hello(hello)) => Some(hello),
                    Ok(other) => {
                        tracing::warn!(frame = other.name(), "expected HELLO as first frame");
                        None
                    }
                    Err(err) => {
                        tracing::warn!(%err, "undecodable frame during handshake");
                        None
                    }
                };
            }
            Incoming::Activity => {}
        }
    }
}
