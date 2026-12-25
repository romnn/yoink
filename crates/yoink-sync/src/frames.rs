//! Binary frame codec for the sync wire protocol (see the crate docs for the
//! normative tag table).

use serde::{Deserialize, Serialize};
use thiserror::Error;
use yoink_core::{ClipEntry, Scope};

const TAG_HELLO: u8 = 0x01;
const TAG_ACCEPT: u8 = 0x02;
const TAG_ENTRY: u8 = 0x03;

/// Largest HELLO payload, ample for a room's name and a device's id and name, which are kept for
/// as long as the device is known.
const MAX_HELLO_BYTES: usize = 4 * 1024;

/// Handshake payload exchanged as the first frame on every connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Hello {
    pub device_id: String,
    pub device_name: String,
    pub proto: u32,
    /// Which shared space this connection syncs (protocol v2). Scope's
    /// strict string parsing rejects malformed values at decode time. The
    /// field defaults to `Devices` when absent so a v1 HELLO (which predates
    /// it) still decodes and gets refused by the version check with a clear
    /// log line, instead of surfacing as malformed JSON.
    #[serde(default = "scope_devices")]
    pub scope: Scope,
}

fn scope_devices() -> Scope {
    Scope::Devices
}

/// A frame as received.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Frame {
    Hello(Hello),
    Accept,
    Entry(ClipEntry),
}

#[derive(Debug, Error)]
pub(crate) enum FrameError {
    #[error("empty frame")]
    Empty,
    #[error("unknown frame tag {0:#04x}")]
    UnknownTag(u8),
    #[error("HELLO payload larger than {MAX_HELLO_BYTES} bytes")]
    LongHello,
    #[error("malformed HELLO payload")]
    BadHello(#[source] serde_json::Error),
    #[error("ACCEPT frame with a payload")]
    BadAccept,
    #[error("malformed ENTRY payload")]
    BadEntry(#[source] serde_json::Error),
}

impl Frame {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Frame::Hello(_) => "HELLO",
            Frame::Accept => "ACCEPT",
            Frame::Entry(_) => "ENTRY",
        }
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, FrameError> {
        let (&tag, payload) = bytes.split_first().ok_or(FrameError::Empty)?;
        match tag {
            TAG_HELLO if payload.len() > MAX_HELLO_BYTES => Err(FrameError::LongHello),
            TAG_HELLO => serde_json::from_slice(payload)
                .map(Frame::Hello)
                .map_err(FrameError::BadHello),
            TAG_ACCEPT if payload.is_empty() => Ok(Frame::Accept),
            TAG_ACCEPT => Err(FrameError::BadAccept),
            TAG_ENTRY => serde_json::from_slice(payload)
                .map(Frame::Entry)
                .map_err(FrameError::BadEntry),
            other => Err(FrameError::UnknownTag(other)),
        }
    }
}

pub(crate) fn hello(hello: &Hello) -> Vec<u8> {
    tagged_json(TAG_HELLO, hello)
}

pub(crate) fn accept() -> Vec<u8> {
    vec![TAG_ACCEPT]
}

pub(crate) fn entry(entry: &ClipEntry) -> Vec<u8> {
    tagged_json(TAG_ENTRY, entry)
}

fn tagged_json(tag: u8, value: &impl Serialize) -> Vec<u8> {
    let mut frame = vec![tag];
    // Structs of strings and integers cannot fail to serialize, and writing to a `Vec` cannot
    // fail either.
    // Should it happen anyway, the peer refuses the truncated frame and hangs up.
    if let Err(err) = serde_json::to_writer(&mut frame, value) {
        tracing::error!(%err, tag, "failed to encode a frame");
    }
    frame
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MAX_FRAME_BYTES;
    use yoink_core::{DeviceInfo, MAX_ENTRY_BYTES, PROTOCOL_VERSION};

    fn device() -> DeviceInfo {
        DeviceInfo {
            id: "dev-1".into(),
            name: "laptop".into(),
        }
    }

    #[test]
    fn hello_roundtrip() {
        for scope in [Scope::Devices, Scope::room("attic")] {
            let sent = Hello {
                device_id: "dev-1".into(),
                device_name: "laptop".into(),
                proto: PROTOCOL_VERSION,
                scope,
            };
            let bytes = hello(&sent);
            assert_eq!(bytes[0], TAG_HELLO);
            assert_eq!(Frame::decode(&bytes).unwrap(), Frame::Hello(sent));
        }
    }

    #[test]
    fn hello_without_scope_defaults_to_devices() {
        // A v1 HELLO never carried a scope; it must decode (as Devices) so
        // the version check can refuse it explicitly.
        let mut bytes = vec![TAG_HELLO];
        bytes.extend_from_slice(br#"{"device_id":"x","device_name":"y","proto":1}"#);
        match Frame::decode(&bytes).unwrap() {
            Frame::Hello(hello) => {
                assert_eq!(hello.scope, Scope::Devices);
                assert_eq!(hello.proto, 1);
            }
            other => panic!("expected HELLO, got {}", other.name()),
        }
    }

    #[test]
    fn hello_with_invalid_scope_is_rejected() {
        for scope in ["room:Bad Name", "room:", "attic", ""] {
            let mut bytes = vec![TAG_HELLO];
            let json = format!(
                r#"{{"device_id":"x","device_name":"y","proto":2,"scope":{}}}"#,
                serde_json::to_string(scope).unwrap()
            );
            bytes.extend_from_slice(json.as_bytes());
            assert!(
                matches!(Frame::decode(&bytes), Err(FrameError::BadHello(_))),
                "scope {scope:?} must not decode"
            );
        }
    }

    #[test]
    fn entry_roundtrip() {
        let sent = ClipEntry::new(&device(), "héllo \u{1} \"quoted\"".into(), 7).unwrap();
        let bytes = entry(&sent);
        assert_eq!(bytes[0], TAG_ENTRY);
        assert_eq!(Frame::decode(&bytes).unwrap(), Frame::Entry(sent));
    }

    /// The largest entry a device can hold fits a frame, also when every character of its
    /// strings is one that JSON encodes worst and both numbers are as long as they get.
    /// A peer may have made it that way, and devices relay what they hold.
    #[test]
    fn worst_entry_fits_a_frame() {
        let label = "\u{1}".repeat(100);
        let worst = ClipEntry {
            seq: u64::MAX,
            created_at_ms: u64::MAX,
            device_id: label.clone(),
            device_name: label,
            text: "\u{1}".repeat(MAX_ENTRY_BYTES - 200),
        };
        assert_eq!(worst.size(), MAX_ENTRY_BYTES);

        let bytes = entry(&worst);
        assert!(bytes.len() <= MAX_FRAME_BYTES, "{} bytes", bytes.len());
        assert_eq!(Frame::decode(&bytes).unwrap(), Frame::Entry(worst));
    }

    #[test]
    fn accept_roundtrip() {
        assert_eq!(Frame::decode(&accept()).unwrap(), Frame::Accept);
        assert!(matches!(
            Frame::decode(&[TAG_ACCEPT, 1]),
            Err(FrameError::BadAccept)
        ));
    }

    #[test]
    fn empty_frame_is_rejected() {
        assert!(matches!(Frame::decode(&[]), Err(FrameError::Empty)));
    }

    #[test]
    fn unknown_tag_is_rejected() {
        assert!(matches!(
            Frame::decode(&[0x7f, 1, 2]),
            Err(FrameError::UnknownTag(0x7f))
        ));
    }

    /// A peer's name is kept while the device is known, so it cannot be as long as a frame.
    #[test]
    fn long_hello_is_rejected() {
        let long = Hello {
            device_id: "dev-1".into(),
            device_name: "x".repeat(MAX_HELLO_BYTES),
            proto: PROTOCOL_VERSION,
            scope: Scope::Devices,
        };
        assert!(matches!(
            Frame::decode(&hello(&long)),
            Err(FrameError::LongHello)
        ));
    }

    #[test]
    fn malformed_json_is_rejected() {
        let mut bytes = vec![TAG_HELLO];
        bytes.extend_from_slice(b"not json");
        assert!(matches!(
            Frame::decode(&bytes),
            Err(FrameError::BadHello(_))
        ));

        // Valid JSON with missing fields must also fail.
        let mut bytes = vec![TAG_HELLO];
        bytes.extend_from_slice(br#"{"device_id":"x"}"#);
        assert!(matches!(
            Frame::decode(&bytes),
            Err(FrameError::BadHello(_))
        ));

        for payload in [
            &b"not json"[..],
            br#"{"id":"x"}"#,
            br#"{"seq":-1,"id":"x","created_at_ms":0,"device_id":"d","device_name":"n","text":"t"}"#,
            br#"{"seq":1,"id":"x","created_at_ms":0,"device_id":"d","device_name":"n","text":7}"#,
            b"\xff\xfe",
        ] {
            let mut bytes = vec![TAG_ENTRY];
            bytes.extend_from_slice(payload);
            assert!(
                matches!(Frame::decode(&bytes), Err(FrameError::BadEntry(_))),
                "{payload:?} must not decode"
            );
        }
    }
}
