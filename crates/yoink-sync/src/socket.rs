//! Unifies inbound (axum) and outbound (tokio-tungstenite) `WebSockets` behind
//! one binary-frame interface so the connection logic is role-agnostic.

use axum::body::Bytes;
use axum::extract::ws;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

type OutboundStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// The connection is unusable; the caller should drop it.
#[derive(Debug)]
pub(crate) struct SocketClosed;

/// What [`PeerStream::recv`] produced.
pub(crate) enum Incoming {
    /// A binary protocol frame.
    Frame(Bytes),
    /// Non-protocol traffic (ping, pong, stray text). Carries no payload, but
    /// proves the peer endpoint is alive — the keepalive logic counts it as
    /// inbound activity.
    Activity,
}

/// A peer connection as its two directions, so that one can be driven while the other waits
/// on the peer.
pub(crate) struct PeerSocket {
    pub(crate) sink: PeerSink,
    pub(crate) stream: PeerStream,
}

pub(crate) enum PeerSink {
    Inbound(SplitSink<ws::WebSocket, ws::Message>),
    Outbound(SplitSink<OutboundStream, WsMessage>),
}

pub(crate) enum PeerStream {
    Inbound(SplitStream<ws::WebSocket>),
    Outbound(SplitStream<OutboundStream>),
}

impl PeerSocket {
    pub(crate) fn inbound(socket: ws::WebSocket) -> Self {
        let (sink, stream) = socket.split();
        Self {
            sink: PeerSink::Inbound(sink),
            stream: PeerStream::Inbound(stream),
        }
    }

    pub(crate) fn outbound(socket: OutboundStream) -> Self {
        let (sink, stream) = socket.split();
        Self {
            sink: PeerSink::Outbound(sink),
            stream: PeerStream::Outbound(stream),
        }
    }
}

impl PeerSink {
    pub(crate) async fn send(&mut self, frame: Vec<u8>) -> Result<(), SocketClosed> {
        let result = match self {
            PeerSink::Inbound(sink) => sink
                .send(ws::Message::Binary(frame.into()))
                .await
                .map_err(|err| err.to_string()),
            PeerSink::Outbound(sink) => sink
                .send(WsMessage::Binary(frame.into()))
                .await
                .map_err(|err| err.to_string()),
        };
        result
            .inspect_err(|err| tracing::debug!(%err, "websocket send failed"))
            .map_err(|_| SocketClosed)
    }

    /// Keepalive probe. The peer's websocket layer answers with a pong, which
    /// [`PeerStream::recv`] reports as [`Incoming::Activity`].
    pub(crate) async fn send_ping(&mut self) -> Result<(), SocketClosed> {
        let result = match self {
            PeerSink::Inbound(sink) => sink
                .send(ws::Message::Ping(Vec::new().into()))
                .await
                .map_err(|err| err.to_string()),
            PeerSink::Outbound(sink) => sink
                .send(WsMessage::Ping(Vec::new().into()))
                .await
                .map_err(|err| err.to_string()),
        };
        result
            .inspect_err(|err| tracing::debug!(%err, "websocket ping failed"))
            .map_err(|_| SocketClosed)
    }

    /// Best-effort close notification; failures are irrelevant at this point.
    pub(crate) async fn close(mut self) {
        let result = match &mut self {
            PeerSink::Inbound(sink) => sink
                .send(ws::Message::Close(None))
                .await
                .map_err(|err| err.to_string()),
            PeerSink::Outbound(sink) => sink
                .send(WsMessage::Close(None))
                .await
                .map_err(|err| err.to_string()),
        };
        if let Err(err) = result {
            tracing::debug!(%err, "websocket close failed");
        }
    }
}

impl PeerStream {
    /// Next inbound websocket traffic. Pings are answered by the websocket
    /// layers themselves; they and pongs are surfaced as
    /// [`Incoming::Activity`] so the caller can track liveness. `None` means
    /// the connection ended (close frame, stream end, or read error) or the
    /// peer sent text, which no device does.
    pub(crate) async fn recv(&mut self) -> Option<Incoming> {
        match self {
            PeerStream::Inbound(stream) => match stream.next().await? {
                Ok(ws::Message::Binary(payload)) => Some(Incoming::Frame(payload)),
                Ok(ws::Message::Close(_) | ws::Message::Text(_)) => None,
                Ok(_) => Some(Incoming::Activity),
                Err(err) => {
                    tracing::debug!(%err, "websocket read failed");
                    None
                }
            },
            PeerStream::Outbound(stream) => match stream.next().await? {
                Ok(WsMessage::Binary(payload)) => Some(Incoming::Frame(payload)),
                Ok(WsMessage::Close(_) | WsMessage::Text(_)) => None,
                Ok(_) => Some(Incoming::Activity),
                Err(err) => {
                    tracing::debug!(%err, "websocket read failed");
                    None
                }
            },
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use axum::routing::get;
    use tokio::sync::mpsc;

    /// The two ends of a connection: the one that dialed, and the one that accepted.
    pub(crate) async fn pair() -> Option<(PeerSocket, PeerSocket)> {
        let (accepted_tx, mut accepted_rx) = mpsc::channel(1);
        let accept = move |upgrade: ws::WebSocketUpgrade| async move {
            upgrade.on_upgrade(async move |socket| {
                let _ = accepted_tx.send(socket).await;
            })
        };
        let app = axum::Router::new().route("/", get(accept));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.ok()?;
        let url = format!("ws://{}/", listener.local_addr().ok()?);
        tokio::spawn(async move { axum::serve(listener, app).await });

        let (dialed, _response) = tokio_tungstenite::connect_async(url).await.ok()?;
        let accepted = accepted_rx.recv().await?;
        Some((PeerSocket::outbound(dialed), PeerSocket::inbound(accepted)))
    }

    /// A ping and the answer to it both show that the other end is alive, whichever dialed.
    #[tokio::test]
    async fn pings_and_their_answers_are_activity_on_both_ends() {
        let (mut dialed, mut accepted) = pair().await.unwrap();
        for _ in 0..2 {
            dialed.sink.send_ping().await.unwrap();
            let ping = accepted.stream.recv().await;
            assert!(matches!(ping, Some(Incoming::Activity)));
            // The answer goes out while the other end keeps reading.
            tokio::select! {
                answer = dialed.stream.recv() => assert!(matches!(answer, Some(Incoming::Activity))),
                _ = accepted.stream.recv() => panic!("nothing else was sent"),
            }
            std::mem::swap(&mut dialed, &mut accepted);
        }
    }
}
