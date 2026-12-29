//! Per-connection protocol driver shared by inbound and dialed sockets:
//! handshake, registration, then handing entries back and forth until the socket closes, goes
//! silent past the keepalive deadline, or the manager hangs up.

use crate::frames::{self, Frame, Hello};
use crate::secure::{SecureSink, SecureSocket, SecureStream};
use crate::socket::{Incoming, PeerSocket};
use crate::{
    ConnKey, ConnectionHandle, KEEPALIVE_IDLE_TIMEOUT, KEEPALIVE_PING_INTERVAL, SyncEvent,
    SyncManager,
};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, watch};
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
    /// The peer proved it accepted us (sent ACCEPT); redialing may start fresh.
    Established,
    /// Ended before the peer sent ACCEPT: connect/handshake
    /// failure, local rejection, or the peer refusing us and closing. The
    /// dialer must treat this as a failed attempt and keep backing off.
    Failed,
}

/// Who is on the other end of a connection and what they want to sync.
pub(crate) struct Peer {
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

/// What the registry hands to a connection it takes in.
pub(crate) struct Registration {
    doc: Arc<ClipDoc>,
    generation: u64,
    /// Ends when the registry lets go of the connection.
    hangup: oneshot::Receiver<Infallible>,
    /// Held as long as the connection has its socket, see `State::open_sockets`.
    open_socket: watch::Receiver<()>,
}

/// Identity and resources of a validated, registered connection, bundled for
/// the frame loop.
struct Registered<'a> {
    peer: &'a Peer,
    doc: &'a ClipDoc,
    generation: u64,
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
        let Some(Introduced { socket, peer }) = introduced.ok().flatten() else {
            return ConnectionOutcome::Failed;
        };
        // From here on `peer.scope` is the connection's scope: it is what an
        // inbound peer asked for, and a dialed socket just verified the echo.
        let Registration {
            doc,
            generation,
            hangup,
            open_socket: _open_socket,
        } = match self.register(&peer, dialed.as_ref()) {
            Ok(registration) => registration,
            Err(reason) => {
                tracing::info!(peer = %peer.device_id, scope = %peer.scope, reason, "closing socket after handshake");
                close_socket(socket).await;
                return ConnectionOutcome::Failed;
            }
        };

        // PeerConnected is deliberately NOT emitted yet: a peer that refuses
        // us sends its HELLO before validating ours, so only its ACCEPT
        // proves it accepted us (see `pump`).
        let registered = Registered {
            peer: &peer,
            doc: &doc,
            generation,
        };
        let accepted = self.pump(&registered, socket, hangup).await;
        self.finish_connection(&(peer.device_id.clone(), peer.scope.clone()), generation);
        if accepted {
            ConnectionOutcome::Established
        } else {
            ConnectionOutcome::Failed
        }
    }

    /// Takes in a connection to `peer`, or returns why not.
    ///
    /// `dialed` is `None` for an inbound connection.
    pub(crate) fn register(
        &self,
        peer: &Peer,
        dialed: Option<&Dialed>,
    ) -> Result<Registration, &'static str> {
        // The doc is fetched outside the state lock; whether the scope is
        // still accepted is checked inside it, so a concurrent join/leave
        // resolves to either "refused" or "registered and swept by
        // leave_room" — never a live connection for an unjoined room.
        let doc = self.docs.get(&peer.scope);
        let key: ConnKey = (peer.device_id.clone(), peer.scope.clone());
        // Both ends come to the same answer, whichever of them dialed.
        let dialed_by_smaller_id = dialed.is_some() == (self.device.id < peer.device_id);
        let owning_dialer = dialed.map(|dialed| dialed.dialer);
        let (hangup_tx, hangup_rx) = oneshot::channel();
        let generation = self.next_generation();
        // Validation + registration must be atomic.
        let mut state = self.state.lock();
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
            Err(reason)
        } else if !dialed_by_smaller_id
            && state
                .connections
                .get(&key)
                .is_some_and(|old| old.dialed_by_smaller_id)
        {
            // Both sides dialed at once, which they do while they disagree on whether this
            // device or the peer announces a room.
            // Each keeping the newer connection could close both.
            Err("already connected")
        } else if let Some(doc) = doc {
            // Takeover: a fresh HELLO for an already-connected
            // (device, scope) pair means the existing connection is
            // probably a zombie (the peer restarted or timed out on its
            // side) — prefer the new socket. The old entry's `announced`
            // state carries over so the app's view (peer is connected)
            // stays consistent even if this connection dies before
            // announcing itself.
            // The new entry keeps the old socket open, and lets go of the one before it.
            let displaced = state.connections.remove(&key);
            let announced = displaced.as_ref().is_some_and(|old| old.announced);
            if displaced.is_some() {
                tracing::info!(peer = %peer.device_id, scope = %peer.scope, "new connection takes over");
            }
            state.connections.insert(
                key.clone(),
                ConnectionHandle {
                    generation,
                    hangup: hangup_tx,
                    announced,
                    dialed_by_smaller_id,
                    replaced: displaced.map(|old| old.hangup),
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
            Ok(Registration {
                doc,
                generation,
                hangup: hangup_rx,
                open_socket: state.open_socket(&key),
            })
        } else {
            // A joined room is guaranteed a doc by join_room, so a miss
            // means the app tore the doc down mid-leave. Refuse rather
            // than sync into nothing.
            tracing::warn!(peer = %peer.device_id, scope = %peer.scope, "no document for scope; refusing");
            Err("no document for scope")
        }
    }

    fn hello_frame(&self, scope: Scope) -> Vec<u8> {
        frames::hello(&Hello {
            device_name: self.device.name.clone(),
            scope,
        })
    }

    /// Runs a registered connection until it ends or the registry drops its `hangup`, and gives
    /// up its socket.
    ///
    /// Returns whether the peer accepted us, which its ACCEPT says.
    /// Entries then flow in both directions at once.
    /// Neither direction waits for the other, so two devices that each have a full history
    /// for the other cannot block one another with unread data.
    ///
    /// A connection that was replaced in the meantime works like any other until it is hung
    /// up, because the peer may still count on it, see [`ConnectionHandle::replaced`].
    async fn pump(
        &self,
        conn: &Registered<'_>,
        mut socket: SecureSocket,
        mut hangup: oneshot::Receiver<Infallible>,
    ) -> bool {
        let mut accepted = false;
        let exchange = async {
            // The peer sends ACCEPT as soon as it has validated our HELLO, so it is due as
            // promptly as a HELLO.
            let accepts = exchange_accepts(conn, &mut socket);
            accepted = tokio::time::timeout(INTRODUCTION_TIMEOUT, accepts)
                .await
                .unwrap_or(false);
            if accepted {
                self.announce(conn.peer, conn.generation);
                tokio::select! {
                    () = self.receive_entries(conn, &mut socket.stream) => {}
                    () = send_entries(conn, &mut socket.sink) => {}
                }
            }
            close_socket(socket).await;
        };
        tokio::select! {
            // A hangup drops the socket as it is.
            // Closing it properly would first send the rest of an interrupted entry.
            biased;
            _ = &mut hangup => {}
            () = exchange => {}
        }
        accepted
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

    /// Emits `PeerConnected` for this connection iff it is still the registered one, and hangs
    /// up the one it replaced, which the peer no longer counts on.
    ///
    /// Nothing happens when the entry is gone or replaced (a de-allow, room leave or takeover
    /// won the race).
    /// Emitting under the state lock keeps the event ordered against removal sites, which read
    /// `announced` to decide whether a `PeerDisconnected` is owed (`emit` never blocks, so
    /// holding the lock is safe).
    fn announce(&self, peer: &Peer, generation: u64) {
        let key: ConnKey = (peer.device_id.clone(), peer.scope.clone());
        let mut state = self.state.lock();
        let Some(handle) = state
            .connections
            .get_mut(&key)
            .filter(|handle| handle.generation == generation)
        else {
            return;
        };
        handle.announced = true;
        handle.replaced = None;
        tracing::info!(peer = %peer.device_id, name = %peer.device_name, scope = %peer.scope, "peer connected");
        self.emit(SyncEvent::PeerConnected {
            device_id: peer.device_id.clone(),
            device_name: peer.device_name.clone(),
            scope: peer.scope.clone(),
        });
    }

    fn finish_connection(self: &Arc<Self>, key: &ConnKey, generation: u64) {
        {
            let mut state = self.state.lock();
            // Otherwise someone else (set_trusted, leave_room or a takeover)
            // already removed this connection and dealt with the
            // disconnect event.
            if state
                .connections
                .get(key)
                .is_some_and(|handle| handle.generation == generation)
            {
                self.disconnect(&mut state, key);
            }
        }
        // Reconnect if the peer is still discovered and eligible in this
        // scope (and the dial rule elects us). A no-op while our own dial
        // loop is registered — it drives its own retries.
        let (peer_id, scope) = key;
        self.maybe_spawn_dialer_after(peer_id, scope, crate::dialer::REDIAL_DELAY);
    }
}

/// Next frame from the peer, or `None` when the connection ended, sent something
/// undecodable, or stayed silent past the keepalive deadline.
/// Pings and pongs carry no frame but restart that deadline.
async fn next_frame(conn: &Registered<'_>, stream: &mut SecureStream) -> Option<Frame> {
    loop {
        let deadline = Instant::now() + KEEPALIVE_IDLE_TIMEOUT;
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

/// Accepts the peer, and returns whether it accepts us: whether its first frame after its HELLO
/// is ACCEPT.
async fn exchange_accepts(conn: &Registered<'_>, socket: &mut SecureSocket) -> bool {
    if socket.sink.send(&frames::accept()).await.is_err() {
        return false;
    }
    match next_frame(conn, &mut socket.stream).await {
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
        Instant::now() + KEEPALIVE_PING_INTERVAL,
        KEEPALIVE_PING_INTERVAL,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::manager;
    use crate::{RoomSettings, SyncManager};
    use tokio::sync::oneshot::error::TryRecvError;

    /// Two devices can dial each other at once, and have to agree on the connection to keep.
    #[test]
    fn a_connection_dialed_by_the_larger_id_does_not_replace_the_other() {
        // Ids are hexadecimal, so these are smaller and larger than any.
        for peer_id in ["", "x"] {
            let manager: Arc<SyncManager> = manager(&RoomSettings::default());
            let peer = Peer {
                device_id: peer_id.to_owned(),
                device_name: "peer".to_owned(),
                scope: Scope::Devices,
            };
            let dialed = Dialed {
                peer_id: peer_id.to_owned(),
                scope: Scope::Devices,
                dialer: 0,
            };
            let (by_smaller, by_larger) = if manager.device.id.as_str() < peer_id {
                (Some(&dialed), None)
            } else {
                (None, Some(&dialed))
            };

            assert!(manager.register(&peer, by_larger).is_ok());
            let mut kept = manager.register(&peer, by_smaller).ok().unwrap();
            let refusal = manager.register(&peer, by_larger).err();
            assert_eq!(refusal, Some("already connected"));
            assert_eq!(kept.hangup.try_recv(), Err(TryRecvError::Empty));
            // The device that dialed it may have restarted, so its next one does.
            assert!(manager.register(&peer, by_smaller).is_ok());
        }
    }
}
