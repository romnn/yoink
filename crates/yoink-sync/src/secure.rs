//! Proves who is on the other end of a connection and encrypts what goes over it.
//!
//! A device's id is the public half of its [`DeviceKey`].
//! Every connection starts with a [Noise] `XX` handshake, in which each side proves that it
//! holds the secret half, so a peer's id is never something it merely claims.
//! After that every frame travels encrypted.
//!
//! [Noise]: https://noiseprotocol.org/noise.html

use crate::socket::{Incoming, PeerSink, PeerSocket, PeerStream, SocketClosed};
use axum::body::Bytes;
use curve25519_dalek::MontgomeryPoint;
use snow::StatelessTransportState;
use std::fmt;
use std::sync::Arc;
use thiserror::Error;
use yoink_core::PROTOCOL_VERSION;

const NOISE_PROTOCOL: &str = "Noise_XX_25519_ChaChaPoly_BLAKE2s";

/// Longest message Noise allows.
const MAX_SEALED_CHUNK: usize = 65535;

/// What encryption adds to each chunk to make tampering evident.
const TAG_BYTES: usize = 16;

/// Most bytes of a frame that fit into one Noise message.
const MAX_CHUNK: usize = MAX_SEALED_CHUNK - TAG_BYTES;

/// Room for the longest handshake message: two public keys and two tags.
const MAX_HANDSHAKE_MESSAGE: usize = 128;

/// Size of a frame of `len` bytes once encrypted.
pub(crate) const fn sealed_len(len: usize) -> usize {
    len + (len / MAX_CHUNK + 1) * TAG_BYTES
}

/// The secret that makes a device recognizable to others.
///
/// Its [`fmt::Debug`] output is redacted so the secret cannot leak through logs.
#[derive(Clone, PartialEq, Eq)]
pub struct DeviceKey([u8; 32]);

impl DeviceKey {
    /// Generates a key from the operating system's secure random source.
    ///
    /// # Errors
    ///
    /// Returns the [`getrandom::Error`] when the operating system's random source fails.
    pub fn generate() -> Result<Self, getrandom::Error> {
        let mut secret = [0; 32];
        getrandom::fill(&mut secret)?;
        Ok(Self(secret))
    }

    /// Restores a key from the bytes [`DeviceKey::as_bytes`] returned.
    #[must_use]
    pub fn from_bytes(secret: [u8; 32]) -> Self {
        Self(secret)
    }

    /// The secret itself, for storing it.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// The id other devices know this one by: its public key in hex.
    #[must_use]
    pub fn device_id(&self) -> String {
        device_id(MontgomeryPoint::mul_base_clamped(self.0).as_bytes())
    }
}

impl fmt::Debug for DeviceKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DeviceKey(<redacted>)")
    }
}

/// Whether every secret leads to the same result with `public_key`.
///
/// Whoever claims such a key passes for its owner without a secret.
fn is_low_order(public_key: &[u8; 32]) -> bool {
    MontgomeryPoint(*public_key).mul_clamped([0; 32]) == MontgomeryPoint([0; 32])
}

fn device_id(public_key: &[u8]) -> String {
    public_key
        .iter()
        .flat_map(|byte| [byte >> 4, byte & 0xf])
        .filter_map(|digit| char::from_digit(digit.into(), 16))
        .collect()
}

/// Why no secure connection came about.
#[derive(Debug, Error)]
pub(crate) enum HandshakeError {
    #[error("the peer closed the connection")]
    Closed,
    #[error("the peer runs a version of yoink that cannot sync with this one; update both")]
    OtherVersion,
    #[error("the peer did not identify itself")]
    Anonymous,
    #[error("the peer uses a public key that nobody can own")]
    LowOrderKey,
    #[error("the handshake failed: {0}")]
    Noise(#[from] snow::Error),
}

impl From<SocketClosed> for HandshakeError {
    fn from(SocketClosed: SocketClosed) -> Self {
        Self::Closed
    }
}

/// A frame did not decrypt to what the peer sent.
#[derive(Debug, Error)]
enum OpenError {
    #[error("the end of the frame is missing")]
    Truncated,
    #[error("decryption failed: {0}")]
    Noise(#[from] snow::Error),
}

/// A socket whose peer has proven its device id, as its two directions.
pub(crate) struct SecureSocket {
    pub(crate) sink: SecureSink,
    pub(crate) stream: SecureStream,
    /// The device id the peer has proven to own.
    pub(crate) peer_id: String,
}

/// Encrypts what goes to the peer.
pub(crate) struct SecureSink {
    sink: PeerSink,
    messages: Messages,
}

/// Decrypts what comes from the peer.
pub(crate) struct SecureStream {
    stream: PeerStream,
    messages: Messages,
}

/// The Noise messages of one direction, which both ends count.
struct Messages {
    cipher: Arc<StatelessTransportState>,
    next: u64,
}

impl SecureSocket {
    /// Runs the handshake on a fresh socket; the side that dialed starts it.
    pub(crate) async fn establish(
        mut socket: PeerSocket,
        key: &DeviceKey,
    ) -> Result<Self, HandshakeError> {
        // Both ends mix this into the handshake, which fails if somebody on the way changed the
        // version of either.
        let prologue = [b"yoink".as_slice(), &[PROTOCOL_VERSION]].concat();
        let builder = snow::Builder::new(NOISE_PROTOCOL.parse()?)
            .prologue(&prologue)?
            .local_private_key(key.as_bytes())?;
        let mut noise = match &socket.sink {
            PeerSink::Outbound(_) => builder.build_initiator()?,
            PeerSink::Inbound(_) => builder.build_responder()?,
        };
        while !noise.is_handshake_finished() {
            // Each handshake message follows a byte with the protocol version, so that a device
            // with another version is recognized as such.
            if noise.is_my_turn() {
                let mut message = [0; MAX_HANDSHAKE_MESSAGE];
                let len = noise.write_message(&[], &mut message)?;
                let framed = std::iter::once(PROTOCOL_VERSION)
                    .chain(message.into_iter().take(len))
                    .collect();
                socket.sink.send(framed).await?;
            } else {
                let framed = loop {
                    match socket.stream.recv().await.ok_or(HandshakeError::Closed)? {
                        Incoming::Frame(framed) => break framed,
                        Incoming::Activity => {}
                    }
                };
                match framed.split_first() {
                    Some((&PROTOCOL_VERSION, message)) => noise.read_message(message, &mut [])?,
                    _ => return Err(HandshakeError::OtherVersion),
                };
            }
        }
        let public_key = noise
            .get_remote_static()
            .and_then(|key| key.try_into().ok())
            .ok_or(HandshakeError::Anonymous)?;
        if is_low_order(public_key) {
            return Err(HandshakeError::LowOrderKey);
        }
        let peer_id = device_id(public_key);
        let cipher = Arc::new(noise.into_stateless_transport_mode()?);
        Ok(Self {
            sink: SecureSink {
                sink: socket.sink,
                messages: Messages::new(Arc::clone(&cipher)),
            },
            stream: SecureStream {
                stream: socket.stream,
                messages: Messages::new(cipher),
            },
            peer_id,
        })
    }
}

impl SecureSink {
    pub(crate) async fn send(&mut self, frame: &[u8]) -> Result<(), SocketClosed> {
        let sealed = self.messages.seal(frame).map_err(|err| {
            tracing::warn!(%err, "failed to encrypt a frame");
            SocketClosed
        })?;
        self.sink.send(sealed).await
    }

    /// See [`PeerSink::send_ping`].
    pub(crate) async fn send_ping(&mut self) -> Result<(), SocketClosed> {
        self.sink.send_ping().await
    }

    /// See [`PeerSink::close`].
    pub(crate) async fn close(self) {
        self.sink.close().await;
    }
}

impl SecureStream {
    /// See [`PeerStream::recv`]. A frame that was tampered with ends the connection.
    pub(crate) async fn recv(&mut self) -> Option<Incoming> {
        match self.stream.recv().await? {
            Incoming::Frame(sealed) => self
                .messages
                .open(&sealed)
                .inspect_err(|err| tracing::warn!(%err, "dropping connection"))
                .ok()
                .map(|frame| Incoming::Frame(Bytes::from(frame))),
            Incoming::Activity => Some(Incoming::Activity),
        }
    }
}

impl Messages {
    fn new(cipher: Arc<StatelessTransportState>) -> Self {
        Self { cipher, next: 0 }
    }

    /// Encrypts a frame as a run of Noise messages, all but the last of full length.
    ///
    /// The last one is always shorter, if need be empty, so a frame cut off between two
    /// messages is recognized.
    fn seal(&mut self, frame: &[u8]) -> Result<Vec<u8>, snow::Error> {
        let empty_end = frame.len().is_multiple_of(MAX_CHUNK).then_some(&[][..]);
        let mut sealed = vec![0; sealed_len(frame.len())];
        for (chunk, out) in frame
            .chunks(MAX_CHUNK)
            .chain(empty_end)
            .zip(sealed.chunks_mut(MAX_SEALED_CHUNK))
        {
            self.cipher.write_message(self.next, chunk, out)?;
            self.next += 1;
        }
        Ok(sealed)
    }

    /// Decrypts what [`Messages::seal`] produced on the other end.
    fn open(&mut self, sealed: &[u8]) -> Result<Vec<u8>, OpenError> {
        if sealed.len().is_multiple_of(MAX_SEALED_CHUNK) {
            return Err(OpenError::Truncated);
        }
        let mut frame = Vec::with_capacity(sealed.len());
        let mut chunk = vec![0; sealed.len().min(MAX_SEALED_CHUNK)];
        for message in sealed.chunks(MAX_SEALED_CHUNK) {
            let len = self.cipher.read_message(self.next, message, &mut chunk)?;
            self.next += 1;
            frame.extend(chunk.iter().take(len));
        }
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One end's outgoing messages and the other end's incoming ones, after the handshake.
    fn direction() -> (Messages, Messages) {
        let mut ends = [true, false].map(|initiator| {
            let key = DeviceKey::generate().unwrap();
            let builder = snow::Builder::new(NOISE_PROTOCOL.parse().unwrap())
                .local_private_key(key.as_bytes())
                .unwrap();
            if initiator {
                builder.build_initiator().unwrap()
            } else {
                builder.build_responder().unwrap()
            }
        });
        for turn in 0..3 {
            let mut message = [0; MAX_HANDSHAKE_MESSAGE];
            let len = ends[turn % 2].write_message(&[], &mut message).unwrap();
            ends[(turn + 1) % 2]
                .read_message(&message[..len], &mut [])
                .unwrap();
        }
        let [a, b] =
            ends.map(|end| Messages::new(Arc::new(end.into_stateless_transport_mode().unwrap())));
        (a, b)
    }

    #[test]
    fn frames_of_any_size_survive_encryption() {
        let (mut a, mut b) = direction();
        for len in [0, 1, MAX_CHUNK - 1, MAX_CHUNK, MAX_CHUNK + 1, 3 * MAX_CHUNK] {
            let frame = vec![7; len];
            let sealed = a.seal(&frame).unwrap();
            assert_eq!(sealed.len(), sealed_len(len));
            assert_eq!(b.open(&sealed).unwrap(), frame, "{len} bytes");
        }
    }

    /// The chunks of a frame are encrypted one by one, so a missing one must be noticed.
    #[test]
    fn a_frame_cut_off_between_chunks_is_refused() {
        let (mut a, mut b) = direction();
        let sealed = a.seal(&vec![7; MAX_CHUNK + 1]).unwrap();
        assert!(matches!(
            b.open(&sealed[..MAX_SEALED_CHUNK]),
            Err(OpenError::Truncated)
        ));
    }

    /// The three points of low order that are smaller than the field, and an ordinary key.
    #[test]
    fn a_key_that_nobody_can_own_is_recognized() {
        let order_eight = [
            0xe0, 0xeb, 0x7a, 0x7c, 0x3b, 0x41, 0xb8, 0xae, 0x16, 0x56, 0xe3, 0xfa, 0xf1, 0x9f,
            0xc4, 0x6a, 0xda, 0x09, 0x8d, 0xeb, 0x9c, 0x32, 0xb1, 0xfd, 0x86, 0x62, 0x05, 0x16,
            0x5f, 0x49, 0xb8, 0x00,
        ];
        let mut one = [0; 32];
        one[0] = 1;
        for public_key in [[0; 32], one, order_eight] {
            assert!(is_low_order(&public_key), "{}", device_id(&public_key));
        }
        let key = DeviceKey::generate().unwrap();
        let public_key = MontgomeryPoint::mul_base_clamped(key.0).to_bytes();
        assert!(!is_low_order(&public_key));
    }

    #[test]
    fn a_device_id_is_the_public_key_in_hex() {
        // The key pair of Alice in RFC 7748, section 6.1.
        let key = DeviceKey::from_bytes([
            0x77, 0x07, 0x6d, 0x0a, 0x73, 0x18, 0xa5, 0x7d, 0x3c, 0x16, 0xc1, 0x72, 0x51, 0xb2,
            0x66, 0x45, 0xdf, 0x4c, 0x2f, 0x87, 0xeb, 0xc0, 0x99, 0x2a, 0xb1, 0x77, 0xfb, 0xa5,
            0x1d, 0xb9, 0x2c, 0x2a,
        ]);
        assert_eq!(
            key.device_id(),
            "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a"
        );
    }
}
