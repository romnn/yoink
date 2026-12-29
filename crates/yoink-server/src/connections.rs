//! Limits how many connections other machines can have open to this one.
//!
//! The limit applies where connections are accepted, so it holds whatever they ask for, and also
//! when they ask for nothing.

use crate::access::is_loopback;
use axum::Router;
use axum::serve::{Listener, ListenerExt as _};
use parking_lot::Mutex;
use socket2::{SockRef, TcpKeepalive};
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

/// Most connections from one address.
///
/// A device opens one for the personal scope and one for each room it shares with this one, and
/// for a moment a second one for each when it reconnects.
const MAX_PER_ADDRESS: usize = 64;

/// Most connections from all addresses together.
///
/// macOS lets a process have 256 files open by default, and yoink needs some for other things.
const MAX_TOTAL: usize = 192;

/// How long a connection is quiet before the system checks whether the other machine is there.
const KEEPALIVE: Duration = Duration::from_mins(1);

/// How long the system waits for an answer before it checks again.
///
/// Set because Windows would otherwise be told not to wait at all.
const KEEPALIVE_RETRY: Duration = Duration::from_secs(10);

/// How many connections other machines have open.
///
/// Clones count together.
#[derive(Debug, Clone, Default)]
pub struct ConnectionLimits(Arc<Mutex<HashMap<IpAddr, usize>>>);

impl ConnectionLimits {
    /// Serves `app` on `listener`, as far as the limits allow.
    pub(crate) async fn serve<L>(self, listener: L, app: Router) -> io::Result<()>
    where
        L: Listener<Io = TcpStream, Addr = SocketAddr>,
    {
        let listener = LimitedListener {
            listener,
            limits: self,
        };
        // Connect info is what lets the access guard tell local browsers apart
        // from LAN peers, so it must be wired in here and not be optional.
        axum::serve(
            listener.tap_io(Connection::notice_a_dead_peer),
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
    }

    /// A slot for a connection from `address`, or `None` when that address or all of them
    /// together have as many as they may.
    fn claim(&self, address: IpAddr) -> Option<Slot> {
        // A dual-stack socket reports an IPv4 client as an IPv6 address.
        let address = address.to_canonical();
        let mut open = self.0.lock();
        let total: usize = open.values().sum();
        let from_address = open.get(&address).copied().unwrap_or(0);
        if total >= MAX_TOTAL || from_address >= MAX_PER_ADDRESS {
            return None;
        }
        open.insert(address, from_address + 1);
        Some(Slot {
            limits: self.clone(),
            address,
        })
    }
}

/// The right to one connection, given back when dropped.
struct Slot {
    limits: ConnectionLimits,
    address: IpAddr,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut open = self.limits.0.lock();
        if let Some(count) = open.get_mut(&self.address) {
            *count -= 1;
            if *count == 0 {
                open.remove(&self.address);
            }
        }
    }
}

/// A listener that closes connections beyond the limits right away.
struct LimitedListener<L> {
    listener: L,
    limits: ConnectionLimits,
}

impl<L: Listener<Io = TcpStream, Addr = SocketAddr>> Listener for LimitedListener<L> {
    type Io = Connection;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (stream, address) = self.listener.accept().await;
            // This machine is not limited, so that no other can lock it out of its own web UI.
            let slot = if is_loopback(&address) {
                None
            } else if let Some(slot) = self.limits.claim(address.ip()) {
                Some(slot)
            } else {
                tracing::debug!(%address, "too many connections; refusing another");
                continue;
            };
            return (
                Connection {
                    stream,
                    _slot: slot,
                },
                address,
            );
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

/// A connection together with its slot, which it keeps until its socket is closed.
struct Connection {
    stream: TcpStream,
    _slot: Option<Slot>,
}

impl Connection {
    /// Makes the system close the connection when the other machine is gone without a word.
    ///
    /// A phone that leaves the network would otherwise keep its slots for good.
    fn notice_a_dead_peer(&mut self) {
        let keepalive = TcpKeepalive::new()
            .with_time(KEEPALIVE)
            .with_interval(KEEPALIVE_RETRY);
        if let Err(err) = SockRef::from(&self.stream).set_tcp_keepalive(&keepalive) {
            tracing::debug!(%err, "failed to turn on TCP keepalive");
        }
    }
}

impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::ConnectInfo;
    use axum::extract::ws::{WebSocket, WebSocketUpgrade};
    use axum::routing::get;
    use std::net::Ipv4Addr;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;

    /// How long to wait for something that has to happen, however busy the machine is.
    const TIMEOUT: Duration = Duration::from_mins(1);

    fn address(host: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(192, 168, 1, host))
    }

    #[test]
    fn an_address_that_uses_up_its_slots_leaves_the_others_theirs() {
        let limits = ConnectionLimits::default();
        let mut held: Vec<_> = (0..MAX_PER_ADDRESS)
            .map(|_| limits.claim(address(1)).unwrap())
            .collect();
        assert!(limits.claim(address(1)).is_none());
        assert!(limits.claim(address(2)).is_some());

        held.pop();
        assert!(limits.claim(address(1)).is_some());
    }

    /// Slots for as many addresses as there may be connections.
    fn all_slots(limits: &ConnectionLimits) -> Vec<Slot> {
        (0..=u8::MAX)
            .take(MAX_TOTAL)
            .map(|host| limits.claim(address(host)).unwrap())
            .collect()
    }

    #[test]
    fn all_addresses_together_are_limited() {
        let limits = ConnectionLimits::default();
        {
            let _held = all_slots(&limits);
            assert!(limits.claim(address(u8::MAX)).is_none());
        }
        assert!(limits.0.lock().is_empty());
    }

    #[test]
    fn an_ipv4_address_is_the_same_on_a_dual_stack_socket() {
        let limits = ConnectionLimits::default();
        let _held: Vec<_> = (0..MAX_PER_ADDRESS)
            .map(|_| limits.claim(address(1)).unwrap())
            .collect();
        let mapped = Ipv4Addr::new(192, 168, 1, 1).to_ipv6_mapped();
        assert!(limits.claim(IpAddr::V6(mapped)).is_none());
    }

    /// Makes connections from this machine look like they come from another.
    struct FromAnotherMachine(TcpListener);

    impl Listener for FromAnotherMachine {
        type Io = TcpStream;
        type Addr = SocketAddr;

        async fn accept(&mut self) -> (Self::Io, Self::Addr) {
            let (stream, client) = Listener::accept(&mut self.0).await;
            (stream, SocketAddr::new(address(1), client.port()))
        }

        fn local_addr(&self) -> io::Result<Self::Addr> {
            self.0.local_addr()
        }
    }

    /// Answers `/` with the client's address in a header, and keeps a WebSocket open at `/ws`.
    fn serve<L: Listener<Io = TcpStream, Addr = SocketAddr>>(
        listener: L,
        limits: ConnectionLimits,
    ) {
        async fn stay_open(mut socket: WebSocket) {
            while let Some(Ok(_)) = socket.recv().await {}
        }
        let app = Router::new()
            .route(
                "/",
                get(|ConnectInfo(client): ConnectInfo<SocketAddr>| async move {
                    [("client", client.ip().to_string())]
                }),
            )
            .route(
                "/ws",
                get(|upgrade: WebSocketUpgrade| async { upgrade.on_upgrade(stay_open) }),
            );
        tokio::spawn(limits.serve(listener, app));
    }

    /// Sends a request for `path`, and returns the head of the answer.
    async fn request(stream: &mut TcpStream, path: &str) -> io::Result<String> {
        let request = [
            &format!("GET {path} HTTP/1.1"),
            "Host: localhost",
            "Connection: Upgrade",
            "Upgrade: websocket",
            "Sec-WebSocket-Version: 13",
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==",
            "\r\n",
        ]
        .join("\r\n");
        let answer = async {
            stream.write_all(request.as_bytes()).await?;
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(stream.read_u8().await?);
            }
            String::from_utf8(head).map_err(io::Error::other)
        };
        tokio::time::timeout(TIMEOUT, answer).await?
    }

    /// Waits until as many connections are open as `count`.
    async fn wait_for_open(limits: &ConnectionLimits, count: usize) {
        let start = tokio::time::Instant::now();
        while limits.0.lock().values().sum::<usize>() != count {
            assert!(start.elapsed() < TIMEOUT, "never {count} open");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Every connection counts: one that was upgraded, and one that never says anything.
    #[tokio::test]
    async fn connections_of_another_machine_are_limited_whatever_they_do() {
        let limits = ConnectionLimits::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = listener.local_addr().unwrap();
        serve(FromAnotherMachine(listener), limits.clone());
        let _held: Vec<_> = (2..MAX_PER_ADDRESS)
            .map(|_| limits.claim(address(1)).unwrap())
            .collect();

        let mut upgraded = TcpStream::connect(server).await.unwrap();
        let answer = request(&mut upgraded, "/ws").await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 101"), "{answer}");
        let mut silent = TcpStream::connect(server).await.unwrap();
        wait_for_open(&limits, MAX_PER_ADDRESS).await;

        // The next one is closed without having asked for anything.
        let mut refused = TcpStream::connect(server).await.unwrap();
        let end = tokio::time::timeout(TIMEOUT, refused.read(&mut [0]))
            .await
            .expect("closed rather than left waiting");
        assert!(matches!(end, Ok(0) | Err(_)), "{end:?}");

        // The silent one still works, so it was not closed to make room.
        let answer = request(&mut silent, "/").await.unwrap();
        assert!(answer.contains("client: 192.168.1.1\r\n"), "{answer}");

        {
            let _closed = silent;
        }
        wait_for_open(&limits, MAX_PER_ADDRESS - 1).await;
        let mut next = TcpStream::connect(server).await.unwrap();
        assert!(request(&mut next, "/").await.is_ok());
    }

    #[tokio::test]
    async fn this_machine_gets_in_when_others_have_used_up_every_connection() {
        let limits = ConnectionLimits::default();
        let _held = all_slots(&limits);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = listener.local_addr().unwrap();
        serve(listener, limits);

        let mut stream = TcpStream::connect(server).await.unwrap();
        let answer = request(&mut stream, "/").await.unwrap();
        assert!(answer.contains("client: 127.0.0.1\r\n"), "{answer}");
    }
}
