//! End-to-end tests: two full stacks (`DocSet` + `SyncManager` + a minimal axum
//! server exposing `/sync`) on loopback ephemeral ports, discovery simulated
//! by calling `peer_discovered` directly. A hand-rolled websocket client
//! speaks the wire protocol directly where a misbehaving peer is needed.

use futures_util::{SinkExt, StreamExt};
use std::collections::{BTreeMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use yoink_core::{
    ClipDoc, ClipEntry, DeviceInfo, DocSet, MAX_ENTRY_BYTES, MAX_HISTORY, MAX_HISTORY_BYTES,
    PROTOCOL_VERSION, Scope,
};
use yoink_discovery::PeerInfo;
use yoink_sync::{DeviceKey, MAX_FRAME_BYTES, RoomSettings, SyncEvent, SyncManager, TrustSettings};

/// How long to wait for something that has to happen, however busy the machine is.
const TIMEOUT: Duration = Duration::from_secs(30);

/// An idle timeout for tests that wait it out.
///
/// It is as long as a peer has to introduce itself, so that a busy machine does not take a
/// working connection for a silent one.
const IDLE_TIMEOUT: Duration = Duration::from_secs(5);

const TAG_HELLO: u8 = 0x01;
const TAG_ACCEPT: u8 = 0x02;
const TAG_ENTRY: u8 = 0x03;

/// Most bytes of a frame that fit into one Noise message, and what encryption adds to it.
const NOISE_CHUNK: usize = 65535 - NOISE_TAG;
const NOISE_TAG: usize = 16;

/// A key for each device the tests name, sorted so that the ids compare like the names,
/// because the smaller id decides which side dials.
static KEYS: LazyLock<BTreeMap<&str, DeviceKey>> = LazyLock::new(|| {
    let names = ["aaa", "bbb", "ccc", "zzz"];
    let mut keys: Vec<DeviceKey> = names
        .iter()
        .filter_map(|_| DeviceKey::generate().ok())
        .collect();
    keys.sort_by_key(DeviceKey::device_id);
    names.into_iter().zip(keys).collect()
});

/// The device id of the device the tests call `name`.
fn id(name: &str) -> String {
    KEYS.get(name).map(DeviceKey::device_id).unwrap_or_default()
}

struct Stack {
    docs: Arc<DocSet>,
    /// The devices (personal) doc, which most tests touch.
    doc: Arc<ClipDoc>,
    /// Room names this stack advertises over (simulated) mDNS.
    rooms: Vec<String>,
    device: DeviceInfo,
    manager: Arc<SyncManager>,
    events: mpsc::Receiver<SyncEvent>,
    addr: SocketAddr,
}

/// Spin up a full loopback stack. Fallible (the ephemeral-port bind can fail
/// if the host is exhausted) so the calling test panics in test context — see
/// the crate-wide convention of keeping `unwrap`/`expect` out of test helpers.
async fn stack(name: &str, allowed: &[&str]) -> Result<Stack, std::io::Error> {
    stack_with_rooms(name, allowed, &[]).await
}

/// Allowlist-based stack: runs in the strict pairing model so `allowed` gates
/// connections exactly as the mutual-allow tests expect.
async fn stack_with_rooms(
    name: &str,
    allowed: &[&str],
    rooms: &[&str],
) -> Result<Stack, std::io::Error> {
    let trust = TrustSettings {
        require_pairing: true,
        allowed: allowed.iter().map(|name| id(name)).collect(),
        blocked: HashSet::new(),
    };
    stack_with_trust(name, trust, rooms).await
}

/// A stack in the default trust model: every discovered device is trusted
/// unless explicitly blocked, so peers connect without any pairing.
async fn trusting_stack(name: &str) -> Result<Stack, std::io::Error> {
    stack_with_trust(name, TrustSettings::default(), &[]).await
}

async fn stack_with_trust(
    name: &str,
    trust: TrustSettings,
    rooms: &[&str],
) -> Result<Stack, std::io::Error> {
    let rooms = RoomSettings {
        joined: rooms.iter().map(ToString::to_string).collect(),
        announce: true,
    };
    stack_with(name, trust, &rooms).await
}

async fn stack_with(
    name: &str,
    trust: TrustSettings,
    rooms: &RoomSettings,
) -> Result<Stack, std::io::Error> {
    let key = KEYS
        .get(name)
        .cloned()
        .ok_or_else(|| std::io::Error::other("the test names a device without a key"))?;
    let docs = Arc::new(DocSet::new());
    let device = DeviceInfo {
        id: id(name),
        name: format!("device-{name}"),
    };
    let (manager, events) = SyncManager::new(docs.clone(), key, device.name.clone(), trust, rooms);

    let app = axum::Router::new()
        .route("/sync", axum::routing::any(sync_route))
        .with_state(manager.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let app = app.into_make_service_with_connect_info::<SocketAddr>();
        let _ = axum::serve(listener, app).await;
    });

    Ok(Stack {
        doc: docs.devices(),
        docs,
        rooms: manager.announced_rooms(),
        device,
        manager,
        events,
        addr,
    })
}

async fn sync_route(
    axum::extract::State(manager): axum::extract::State<Arc<SyncManager>>,
    axum::extract::ConnectInfo(client): axum::extract::ConnectInfo<SocketAddr>,
    ws: axum::extract::ws::WebSocketUpgrade,
) -> axum::response::Response {
    manager.accept(ws, client.ip())
}

fn peer_info(stack: &Stack) -> PeerInfo {
    PeerInfo {
        device_id: stack.device.id.clone(),
        name: stack.device.name.clone(),
        addrs: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
        port: stack.addr.port(),
        rooms: stack.rooms.clone(),
    }
}

fn connected_event(name: &str, device_name: &str, scope: Scope) -> SyncEvent {
    SyncEvent::PeerConnected {
        device_id: id(name),
        device_name: device_name.into(),
        scope,
    }
}

fn disconnected_event(name: &str, scope: Scope) -> SyncEvent {
    SyncEvent::PeerDisconnected {
        device_id: id(name),
        scope,
    }
}

/// Poll `cond` until it holds, panicking after [`TIMEOUT`].
async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Receive events until `expected` shows up. The inner block reports `false`
/// if the channel closes first, so this fails in test context (an `assert!`,
/// not a bare `panic!`) on both timeout and closure.
async fn expect_event(events: &mut mpsc::Receiver<SyncEvent>, expected: SyncEvent) {
    let mut seen = Vec::new();
    let arrived = tokio::time::timeout(TIMEOUT, async {
        loop {
            match events.recv().await {
                Some(event) if event == expected => return true,
                Some(event) => seen.push(event),
                None => return false,
            }
        }
    })
    .await;
    assert!(
        matches!(arrived, Ok(true)),
        "did not observe {expected:?} (timeout or channel closed); saw {seen:?}"
    );
}

/// Receive events until all of `expected` have shown up, in any order —
/// needed when connections in several scopes race each other. Reports `false`
/// on channel closure so the assertion (not a bare `panic!`) fires in test
/// context.
async fn expect_events(events: &mut mpsc::Receiver<SyncEvent>, mut expected: Vec<SyncEvent>) {
    let arrived = tokio::time::timeout(TIMEOUT, async {
        while !expected.is_empty() {
            match events.recv().await {
                Some(event) => {
                    if let Some(found) = expected.iter().position(|e| *e == event) {
                        expected.remove(found);
                    }
                }
                None => return false,
            }
        }
        true
    })
    .await;
    assert!(
        matches!(arrived, Ok(true)),
        "did not observe all events (timeout or channel closed); still waiting for {expected:?}"
    );
}

fn connect_mutually(a: &Stack, b: &Stack) {
    a.manager.peer_discovered(peer_info(b));
    b.manager.peer_discovered(peer_info(a));
}

type RawSocket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// A client that speaks the wire protocol by hand, past the handshake.
struct RawClient {
    socket: RawSocket,
    cipher: snow::TransportState,
}

/// Connect to a stack's `/sync` endpoint as a bare websocket client that takes messages of
/// any size. `None` if the dial fails, so the calling test fails in test context.
async fn raw_socket(addr: SocketAddr) -> Option<RawSocket> {
    let config = WebSocketConfig::default()
        .max_message_size(None)
        .max_frame_size(None);
    let url = format!("ws://{addr}/sync");
    let (socket, _response) =
        tokio_tungstenite::connect_async_with_config(url, Some(config), false)
            .await
            .ok()?;
    Some(socket)
}

/// Connect as the device the tests call `name` and prove it with its key. `None` if the
/// handshake fails.
async fn raw_connect(addr: SocketAddr, name: &str) -> Option<RawClient> {
    raw_connect_as_version(addr, name, PROTOCOL_VERSION).await
}

/// [`raw_connect`] with a handshake that is about `version`, whatever the messages say.
async fn raw_connect_as_version(addr: SocketAddr, name: &str, version: u8) -> Option<RawClient> {
    let mut socket = raw_socket(addr).await?;
    let prologue = [b"yoink".as_slice(), &[version]].concat();
    let mut noise = snow::Builder::new("Noise_XX_25519_ChaChaPoly_BLAKE2s".parse().ok()?)
        .prologue(&prologue)
        .ok()?
        .local_private_key(KEYS.get(name)?.as_bytes())
        .ok()?
        .build_initiator()
        .ok()?;
    let mut buffer = [0; 128];
    while !noise.is_handshake_finished() {
        if noise.is_my_turn() {
            let len = noise.write_message(&[], &mut buffer).ok()?;
            let message = [&[PROTOCOL_VERSION], buffer.get(..len)?].concat();
            socket.send(WsMessage::Binary(message.into())).await.ok()?;
        } else {
            let message = socket_recv(&mut socket).await?;
            let noise_message = message.strip_prefix(&[PROTOCOL_VERSION])?;
            noise.read_message(noise_message, &mut []).ok()?;
        }
    }
    Some(RawClient {
        socket,
        cipher: noise.into_transport_mode().ok()?,
    })
}

fn tagged(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![tag];
    frame.extend_from_slice(payload);
    frame
}

fn hello_frame(device_name: &str, scope: &str) -> Vec<u8> {
    let json = serde_json::json!({
        "device_name": device_name,
        "scope": scope,
    });
    // Serializing a `serde_json::Value` cannot fail; the default mirrors the
    // production encoder's infallible fallback.
    tagged(TAG_HELLO, &serde_json::to_vec(&json).unwrap_or_default())
}

async fn raw_send(client: &mut RawClient, frame: Vec<u8>) {
    // Every Noise message but the last is full, and the last one never is.
    let mut sealed = Vec::new();
    let empty_end = frame.len().is_multiple_of(NOISE_CHUNK).then_some(&[][..]);
    for chunk in frame.chunks(NOISE_CHUNK).chain(empty_end) {
        let mut message = vec![0; chunk.len() + NOISE_TAG];
        if client.cipher.write_message(chunk, &mut message).is_ok() {
            sealed.extend(message);
        }
    }
    // A send failure means the connection is gone; the test surfaces it in
    // test context via the next `raw_recv` returning `None`, so swallowing the
    // error here keeps the helper from panicking outside a test function.
    let _ = client.socket.send(WsMessage::Binary(sealed.into())).await;
}

/// Next binary message, skipping control traffic; `None` once the server closed
/// or nothing arrives within [`TIMEOUT`] (the calling test then fails in test
/// context rather than this helper panicking).
async fn socket_recv(socket: &mut RawSocket) -> Option<Vec<u8>> {
    loop {
        let message = tokio::time::timeout(TIMEOUT, socket.next()).await.ok()??;
        match message {
            Ok(WsMessage::Binary(payload)) => return Some(payload.to_vec()),
            Ok(WsMessage::Close(_)) | Err(_) => return None,
            Ok(_) => {}
        }
    }
}

/// Next frame, decrypted; `None` as for [`socket_recv`].
async fn raw_recv(client: &mut RawClient) -> Option<Vec<u8>> {
    let sealed = socket_recv(&mut client.socket).await?;
    raw_open(client, &sealed)
}

fn raw_open(client: &mut RawClient, sealed: &[u8]) -> Option<Vec<u8>> {
    let mut frame = Vec::new();
    for message in sealed.chunks(NOISE_CHUNK + NOISE_TAG) {
        let mut chunk = vec![0; message.len()];
        let len = client.cipher.read_message(message, &mut chunk).ok()?;
        frame.extend_from_slice(chunk.get(..len)?);
    }
    Some(frame)
}

/// Drive a raw client through the HELLO exchange in `scope`, up to the server's ACCEPT, which
/// says that the server has registered the connection.
/// `None` if the server deviates from the protocol, so the calling test fails
/// in test context rather than this helper panicking.
async fn raw_introduce(client: &mut RawClient, device_name: &str, scope: &str) -> Option<()> {
    raw_send(client, hello_frame(device_name, scope)).await;
    let hello = raw_recv(client).await?;
    let (&hello_tag, _) = hello.split_first()?;
    if hello_tag != TAG_HELLO {
        return None;
    }
    (raw_recv(client).await? == [TAG_ACCEPT]).then_some(())
}

/// Drive a raw client through the whole introduction: [`raw_introduce`], and accept the server
/// in turn.
async fn raw_handshake(client: &mut RawClient, device_name: &str, scope: &str) -> Option<()> {
    raw_introduce(client, device_name, scope).await?;
    raw_send(client, vec![TAG_ACCEPT]).await;
    Some(())
}

/// An entry as the device the tests call `name` would have created it at place `seq`.
fn peer_entry(name: &str, seq: u64, text: impl Into<String>) -> ClipEntry {
    let device = DeviceInfo {
        id: id(name),
        name: format!("device-{name}"),
    };
    // Built by hand so that tests can also make entries no device would create.
    ClipEntry {
        seq,
        created_at_ms: yoink_core::now_ms(),
        device_id: device.id,
        device_name: device.name,
        text: text.into(),
    }
}

fn entry_frame(entry: &ClipEntry) -> Vec<u8> {
    // A struct of strings and integers cannot fail to serialize.
    tagged(TAG_ENTRY, &serde_json::to_vec(entry).unwrap_or_default())
}

/// The next frame as an entry; `None` if the server closed, stayed silent or sent
/// something else.
async fn raw_recv_entry(client: &mut RawClient) -> Option<ClipEntry> {
    let frame = raw_recv(client).await?;
    let (&tag, payload) = frame.split_first()?;
    if tag != TAG_ENTRY {
        return None;
    }
    serde_json::from_slice(payload).ok()
}

/// Whether the server closes the connection within [`TIMEOUT`], whatever it sends first.
async fn raw_closed(client: &mut RawClient) -> bool {
    let closed = async {
        while let Some(Ok(message)) = client.socket.next().await {
            if matches!(message, WsMessage::Close(_)) {
                return;
            }
        }
    };
    tokio::time::timeout(TIMEOUT, closed).await.is_ok()
}

/// `entry` with its text grown until the entry is as large as one may be.
fn grown_to_the_limit(mut entry: ClipEntry) -> ClipEntry {
    entry
        .text
        .push_str(&"x".repeat(MAX_ENTRY_BYTES - entry.size()));
    entry
}

fn texts(doc: &ClipDoc) -> Vec<String> {
    doc.entries()
        .iter()
        .map(|entry| entry.text.clone())
        .collect()
}

fn bytes(doc: &ClipDoc) -> usize {
    doc.entries().iter().map(|entry| entry.size()).sum()
}

fn has(doc: &ClipDoc, text: &str) -> bool {
    doc.entries().iter().any(|entry| entry.text == text)
}

#[test]
fn keepalive_constants_are_sane() {
    // The idle timeout must give a healthy peer multiple ping/pong rounds
    // before we declare it dead.
    assert!(yoink_sync::KEEPALIVE_PING_INTERVAL * 2 <= yoink_sync::KEEPALIVE_IDLE_TIMEOUT);
}

#[tokio::test(flavor = "multi_thread")]
async fn mutual_allow_connects_once_and_syncs_both_ways() {
    let mut a = stack("aaa", &["bbb"]).await.expect("test stack");
    let mut b = stack("bbb", &["aaa"]).await.expect("test stack");
    connect_mutually(&a, &b);

    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", Scope::Devices),
    )
    .await;
    expect_event(
        &mut b.events,
        connected_event("aaa", "device-aaa", Scope::Devices),
    )
    .await;

    // The dial rule (only "aaa" dials) must leave exactly one connection on
    // each side even though both discovered each other.
    wait_for("exactly one connection per side", || {
        a.manager.connected(&Scope::Devices) == HashSet::from([id("bbb")])
            && b.manager.connected(&Scope::Devices) == HashSet::from([id("aaa")])
    })
    .await;

    a.doc.add_entry(&a.device, "from a".into()).unwrap();
    wait_for("entry from a to reach b", || {
        b.doc.entries().iter().any(|e| e.text == "from a")
    })
    .await;

    b.doc.add_entry(&b.device, "from b".into()).unwrap();
    wait_for("entry from b to reach a", || {
        a.doc.entries().iter().any(|e| e.text == "from b")
    })
    .await;

    assert_eq!(a.manager.connected(&Scope::Devices).len(), 1);
    assert_eq!(b.manager.connected(&Scope::Devices).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_sided_allow_is_refused() {
    let mut a = stack("aaa", &["bbb"]).await.expect("test stack");
    let mut b = stack("bbb", &[]).await.expect("test stack");
    connect_mutually(&a, &b);

    a.doc.add_entry(&a.device, "secret".into()).unwrap();

    // Give A's dialer ample time for several (refused) attempts.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    assert!(b.manager.connected(&Scope::Devices).is_empty());
    assert!(
        b.doc.entries().is_empty(),
        "B refused A, so no document data may have crossed"
    );
    while let Ok(event) = b.events.try_recv() {
        assert!(
            !matches!(event, SyncEvent::PeerConnected { .. }),
            "B must never report an unpaired peer as connected: {event:?}"
        );
    }
    // B sends its HELLO before validating ours and only then closes, so A's
    // handshake "succeeds" — but B never sends ACCEPT, so A must
    // not announce the peer (no connected/disconnected flapping).
    if let Ok(event) = a.events.try_recv() {
        panic!("A must not emit any event for a peer that refused it: {event:?}");
    }
}

/// mDNS shows a paired device's id to the whole network, so claiming it must not be enough.
#[tokio::test(flavor = "multi_thread")]
async fn claiming_the_id_of_a_paired_device_is_refused() {
    let mut a = stack("aaa", &["bbb"]).await.expect("test stack");
    a.doc.add_entry(&a.device, "secret".into()).unwrap();

    // The impostor has a key of its own, and names the paired device in its HELLO.
    let mut impostor = raw_connect(a.addr, "zzz").await.expect("handshake");
    let hello = serde_json::json!({
        "device_id": id("bbb"),
        "device_name": "device-bbb",
        "scope": "devices",
    });
    raw_send(
        &mut impostor,
        tagged(TAG_HELLO, hello.to_string().as_bytes()),
    )
    .await;
    let reply = raw_recv(&mut impostor).await.expect("server HELLO");
    assert_eq!(reply[0], TAG_HELLO);
    assert!(
        raw_recv(&mut impostor).await.is_none(),
        "the connection must close without ACCEPT or entries"
    );
    if let Ok(event) = a.events.try_recv() {
        panic!("an impostor must not be reported as connected: {event:?}");
    }
}

/// An impostor can also announce the id of another device and wait to be dialed. It gets nothing,
/// even where it could sync under its own id.
#[tokio::test(flavor = "multi_thread")]
async fn a_dial_is_for_the_announced_device_alone() {
    for a in [
        stack("aaa", &["bbb"]).await.expect("test stack"),
        trusting_stack("aaa").await.expect("test stack"),
    ] {
        let impostor = trusting_stack("zzz").await.expect("test stack");
        a.doc.add_entry(&a.device, "secret".into()).unwrap();

        a.manager.peer_discovered(PeerInfo {
            device_id: id("bbb"),
            ..peer_info(&impostor)
        });
        // Ample time for several attempts.
        tokio::time::sleep(Duration::from_millis(1500)).await;

        assert!(a.manager.connected(&Scope::Devices).is_empty());
        assert_eq!(texts(&impostor.doc), [] as [&str; 0]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn entries_cross_the_network_encrypted() {
    let a = stack("aaa", &["zzz"]).await.expect("test stack");
    let mut client = raw_connect(a.addr, "zzz").await.expect("handshake");
    raw_handshake(&mut client, "raw", "devices")
        .await
        .expect("HELLO exchange");

    let text = "plain to see";
    let contains = |bytes: &[u8]| {
        bytes
            .windows(text.len())
            .any(|window| window == text.as_bytes())
    };
    a.doc.add_entry(&a.device, text.into()).unwrap();
    let sealed = socket_recv(&mut client.socket).await.expect("ENTRY frame");
    assert!(!contains(&sealed));

    // The same bytes do hold the entry once decrypted.
    let frame = raw_open(&mut client, &sealed).expect("a frame of this connection");
    assert!(contains(&frame));
}

#[tokio::test(flavor = "multi_thread")]
async fn default_trust_model_connects_without_pairing() {
    // Neither side explicitly lists the other; under the default trust model
    // they must still connect and sync the personal clipboard automatically.
    let mut a = trusting_stack("aaa").await.expect("test stack");
    let b = trusting_stack("bbb").await.expect("test stack");
    connect_mutually(&a, &b);

    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", Scope::Devices),
    )
    .await;

    b.doc
        .add_entry(&b.device, "no pairing needed".into())
        .unwrap();
    wait_for("entry reaches a without any pairing", || {
        a.doc
            .entries()
            .iter()
            .any(|e| e.text == "no pairing needed")
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn default_trust_model_block_refuses_then_unblock_reconnects() {
    let mut a = trusting_stack("aaa").await.expect("test stack");
    let trust = TrustSettings {
        blocked: [id("aaa")].into(),
        ..TrustSettings::default()
    };
    let mut b = stack_with_trust("bbb", trust, &[])
        .await
        .expect("test stack");
    connect_mutually(&a, &b);

    a.doc.add_entry(&a.device, "blocked secret".into()).unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;

    assert!(!b.manager.is_trusted(&id("aaa")));
    assert_eq!(b.manager.blocked(), HashSet::from([id("aaa")]));
    assert!(b.manager.connected(&Scope::Devices).is_empty());
    assert!(
        b.doc.entries().is_empty(),
        "blocked peer must not sync document data"
    );
    while let Ok(event) = b.events.try_recv() {
        assert!(
            !matches!(event, SyncEvent::PeerConnected { .. }),
            "B must never report a blocked peer as connected: {event:?}"
        );
    }

    b.manager.set_trusted(&id("aaa"), true).await;
    assert!(b.manager.is_trusted(&id("aaa")));
    assert!(b.manager.blocked().is_empty());
    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", Scope::Devices),
    )
    .await;

    a.doc.add_entry(&a.device, "after unblock".into()).unwrap();
    wait_for("entry reaches b after unblock", || {
        b.doc.entries().iter().any(|e| e.text == "after unblock")
    })
    .await;
}

/// A third device that trusts a blocked one passes its entries on, and they stay out until it is
/// unblocked, and leave again when it is blocked again.
#[tokio::test(flavor = "multi_thread")]
async fn entries_of_a_blocked_device_stay_out_when_another_passes_them_on() {
    let trust = TrustSettings {
        blocked: [id("ccc")].into(),
        ..TrustSettings::default()
    };
    let a = stack_with_trust("aaa", trust, &[])
        .await
        .expect("test stack");
    let b = trusting_stack("bbb").await.expect("test stack");
    let c = trusting_stack("ccc").await.expect("test stack");
    connect_mutually(&a, &b);
    connect_mutually(&b, &c);
    connect_mutually(&a, &c);

    c.doc.add_entry(&c.device, "from c".into()).unwrap();
    wait_for("the entry to reach b", || has(&b.doc, "from c")).await;
    // Entries reach a in the order b passes them on, so this one comes after the one of c.
    b.doc.add_entry(&b.device, "from b".into()).unwrap();
    wait_for("the next entry to reach a", || has(&a.doc, "from b")).await;
    assert_eq!(texts(&a.doc), ["from b"]);

    // What a adds is the newest entry on b too, which has one that a never kept.
    a.doc.add_entry(&a.device, "from a".into()).unwrap();
    wait_for("the entry of a to reach b", || has(&b.doc, "from a")).await;
    assert_eq!(texts(&b.doc), ["from c", "from b", "from a"]);

    a.manager.set_trusted(&id("ccc"), true).await;
    wait_for("c to hand over what it had shared", || {
        has(&a.doc, "from c")
    })
    .await;
    assert_eq!(texts(&a.doc), ["from c", "from b", "from a"]);

    a.manager.set_trusted(&id("ccc"), false).await;
    assert_eq!(texts(&a.doc), ["from b", "from a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn unpair_hangs_up_and_both_sides_observe_disconnect() {
    let mut a = stack("aaa", &["bbb"]).await.expect("test stack");
    let mut b = stack("bbb", &["aaa"]).await.expect("test stack");
    connect_mutually(&a, &b);

    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", Scope::Devices),
    )
    .await;
    expect_event(
        &mut b.events,
        connected_event("aaa", "device-aaa", Scope::Devices),
    )
    .await;

    // B unpairs A; A only finds out through the socket closing.
    b.manager.set_trusted(&id("aaa"), false).await;

    expect_event(&mut b.events, disconnected_event("aaa", Scope::Devices)).await;
    expect_event(&mut a.events, disconnected_event("bbb", Scope::Devices)).await;
    wait_for("both sides drop the connection", || {
        a.manager.connected(&Scope::Devices).is_empty()
            && b.manager.connected(&Scope::Devices).is_empty()
    })
    .await;
    assert!(!b.manager.is_trusted(&id("aaa")));
    assert!(b.manager.allowed().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn dialer_reconnects_after_peer_returns() {
    let mut a = stack("aaa", &["bbb"]).await.expect("test stack");
    let b = stack("bbb", &["aaa"]).await.expect("test stack");
    connect_mutually(&a, &b);

    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", Scope::Devices),
    )
    .await;

    b.manager.set_trusted(&id("aaa"), false).await;
    expect_event(&mut a.events, disconnected_event("bbb", Scope::Devices)).await;

    // Once B pairs A again, A's backoff dialer must re-establish the
    // connection without any new discovery event.
    b.manager.set_trusted(&id("aaa"), true).await;
    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", Scope::Devices),
    )
    .await;

    b.doc
        .add_entry(&b.device, "after reconnect".into())
        .unwrap();
    wait_for("entry to reach a after reconnect", || {
        a.doc.entries().iter().any(|e| e.text == "after reconnect")
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn duplicate_hello_takes_over_and_sync_still_works() {
    let mut a = stack("aaa", &["zzz"]).await.expect("test stack");

    // First connection for "zzz" completes handshake + initial sync.
    let mut client1 = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_handshake(&mut client1, "raw-1", "devices")
        .await
        .expect("handshake");
    expect_event(
        &mut a.events,
        connected_event("zzz", "raw-1", Scope::Devices),
    )
    .await;

    // Second connection for the same device id must take over: the old
    // socket is hung up and the new one syncs.
    let mut client2 = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_handshake(&mut client2, "raw-2", "devices")
        .await
        .expect("handshake");

    assert!(
        raw_recv(&mut client1).await.is_none(),
        "the displaced connection must be closed by the server"
    );
    assert_eq!(
        a.manager.connected(&Scope::Devices),
        HashSet::from([id("zzz")]),
        "takeover must never leave the peer unregistered"
    );

    // The takeover may re-announce the peer without an intervening
    // disconnect; what must never happen is a PeerDisconnected for "zzz"
    // while the new connection is live.
    raw_send(
        &mut client2,
        entry_frame(&peer_entry("zzz", 1, "via takeover")),
    )
    .await;

    wait_for("takeover entry to reach the server doc", || {
        a.doc.entries().iter().any(|e| e.text == "via takeover")
    })
    .await;
    expect_event(
        &mut a.events,
        connected_event("zzz", "raw-2", Scope::Devices),
    )
    .await;
    while let Ok(event) = a.events.try_recv() {
        assert!(
            !matches!(event, SyncEvent::PeerDisconnected { .. }),
            "takeover must not flap the peer to disconnected: {event:?}"
        );
    }

    // Entries keep flowing outward through the surviving connection, and the
    // one this peer delivered is not handed back to it.
    a.doc.add_entry(&a.device, "to client".into()).unwrap();
    let entry = raw_recv_entry(&mut client2).await.expect("ENTRY frame");
    assert_eq!(entry.text, "to client");
}

#[tokio::test(flavor = "multi_thread")]
async fn keepalive_pings_keep_an_idle_connection_alive() {
    let mut a = stack("aaa", &["bbb"]).await.expect("test stack");
    let mut b = stack("bbb", &["aaa"]).await.expect("test stack");
    // Aggressive intervals so several ping rounds fit into a short test; the
    // connection only survives the idle timeout if pings/pongs actually flow
    // and count as activity.
    a.manager
        .set_keepalive(Duration::from_millis(200), IDLE_TIMEOUT);
    b.manager
        .set_keepalive(Duration::from_millis(200), IDLE_TIMEOUT);
    connect_mutually(&a, &b);

    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", Scope::Devices),
    )
    .await;
    expect_event(
        &mut b.events,
        connected_event("aaa", "device-aaa", Scope::Devices),
    )
    .await;

    // No document traffic at all for longer than the idle timeout.
    tokio::time::sleep(IDLE_TIMEOUT + Duration::from_secs(2)).await;

    assert_eq!(
        a.manager.connected(&Scope::Devices),
        HashSet::from([id("bbb")])
    );
    assert_eq!(
        b.manager.connected(&Scope::Devices),
        HashSet::from([id("aaa")])
    );
    if let Ok(event) = a.events.try_recv() {
        panic!("idle but healthy connection must not flap: {event:?}");
    }
    if let Ok(event) = b.events.try_recv() {
        panic!("idle but healthy connection must not flap: {event:?}");
    }

    a.doc.add_entry(&a.device, "still alive".into()).unwrap();
    wait_for("entry to reach b after idle period", || {
        b.doc.entries().iter().any(|e| e.text == "still alive")
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_peer_is_hung_up_after_idle_timeout() {
    let mut a = stack("aaa", &["zzz"]).await.expect("test stack");
    a.manager
        .set_keepalive(Duration::from_millis(100), IDLE_TIMEOUT);

    let mut client = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_handshake(&mut client, "raw-silent", "devices")
        .await
        .expect("handshake");
    expect_event(
        &mut a.events,
        connected_event("zzz", "raw-silent", Scope::Devices),
    )
    .await;

    // Stop reading and writing entirely while keeping the TCP connection
    // open: the client's websocket layer only answers pings when it is
    // polled, so the server sees a black hole and must hang up on its own.
    expect_event(&mut a.events, disconnected_event("zzz", Scope::Devices)).await;
    wait_for("server to drop the zombie connection", || {
        a.manager.connected(&Scope::Devices).is_empty()
    })
    .await;
    // The client socket stays open until the test returns; dropping it
    // earlier would let the server see a clean close instead of silence.
}

/// A peer that went to sleep takes nothing in, and the entries waiting for it do not keep it
/// connected past the idle deadline.
#[tokio::test(flavor = "multi_thread")]
async fn silent_peer_is_hung_up_while_entries_wait_for_it() {
    let mut a = stack("aaa", &["zzz"]).await.expect("test stack");
    a.manager
        .set_keepalive(Duration::from_millis(100), IDLE_TIMEOUT);

    let mut client = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_handshake(&mut client, "raw-asleep", "devices")
        .await
        .expect("handshake");
    expect_event(
        &mut a.events,
        connected_event("zzz", "raw-asleep", Scope::Devices),
    )
    .await;

    // The client reads none of these 16 MiB, more than the network buffers hold.
    // The pauses let each entry be sent before newer ones push it out of the history.
    for _ in 0..16 {
        let text = "x".repeat(ClipEntry::max_text_bytes(&a.device));
        a.doc.add_entry(&a.device, text).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    expect_event(&mut a.events, disconnected_event("zzz", Scope::Devices)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn room_syncs_between_strangers_without_touching_devices() {
    // Neither stack allows the other: the room must connect anyway, because
    // the allowlist does not govern rooms.
    let mut a = stack_with_rooms("aaa", &[], &["attic"])
        .await
        .expect("test stack");
    let mut b = stack_with_rooms("bbb", &[], &["attic"])
        .await
        .expect("test stack");
    let room = Scope::room("attic");
    connect_mutually(&a, &b);

    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", room.clone()),
    )
    .await;
    expect_event(
        &mut b.events,
        connected_event("aaa", "device-aaa", room.clone()),
    )
    .await;
    assert_eq!(a.manager.connected(&room), HashSet::from([id("bbb")]));

    let a_room = a.docs.get(&room).expect("join created the room doc");
    let b_room = b.docs.get(&room).expect("join created the room doc");
    a_room.add_entry(&a.device, "from a".into()).unwrap();
    wait_for("room entry from a to reach b", || {
        b_room.entries().iter().any(|e| e.text == "from a")
    })
    .await;
    b_room.add_entry(&b.device, "from b".into()).unwrap();
    wait_for("room entry from b to reach a", || {
        a_room.entries().iter().any(|e| e.text == "from b")
    })
    .await;

    // The personal scope stays untouched: no connection, no entries.
    assert!(a.manager.connected(&Scope::Devices).is_empty());
    assert!(b.manager.connected(&Scope::Devices).is_empty());
    assert_eq!(texts(&a.doc), Vec::<String>::new());
    assert_eq!(texts(&b.doc), Vec::<String>::new());
}

/// A device that keeps its rooms to itself sees who else is in one, but nobody sees it, so it
/// has to dial whichever id is smaller.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_does_not_announce_its_room_connects_whatever_the_ids() {
    let room = Scope::room("attic");
    for (hidden, announcing) in [("aaa", "zzz"), ("zzz", "aaa")] {
        let rooms = RoomSettings {
            joined: ["attic".to_string()].into(),
            announce: false,
        };
        let trust = TrustSettings {
            require_pairing: true,
            ..TrustSettings::default()
        };
        let a = stack_with(hidden, trust, &rooms).await.expect("test stack");
        let b = stack_with_rooms(announcing, &[], &["attic"])
            .await
            .expect("test stack");
        connect_mutually(&a, &b);

        let b_room = b.docs.get(&room).unwrap();
        b_room.add_entry(&b.device, "hi".into()).unwrap();
        wait_for("the room entry to reach the hidden device", || {
            a.docs.get(&room).unwrap().entries().len() == 1
        })
        .await;
    }
}

/// While a device still believes that another announces a room, both dial each other there. They
/// end up with one connection rather than each closing the one the other keeps.
#[tokio::test(flavor = "multi_thread")]
async fn devices_that_dial_each_other_keep_one_connection() {
    let room = Scope::room("attic");
    let hidden = RoomSettings {
        joined: ["attic".to_string()].into(),
        announce: false,
    };
    let mut a = stack_with_rooms("aaa", &[], &["attic"])
        .await
        .expect("test stack");
    let mut z = stack_with("zzz", TrustSettings::default(), &hidden)
        .await
        .expect("test stack");
    a.manager.peer_discovered(PeerInfo {
        rooms: vec!["attic".to_string()],
        ..peer_info(&z)
    });
    z.manager.peer_discovered(peer_info(&a));

    wait_for("both sides to connect", || {
        a.manager.connected(&room) == HashSet::from([id("zzz")])
            && z.manager.connected(&room) == HashSet::from([id("aaa")])
    })
    .await;
    // Ample time for several rounds of closing and dialing again.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    for (stack, peer) in [(&mut a, "zzz"), (&mut z, "aaa")] {
        assert_eq!(stack.manager.connected(&room), HashSet::from([id(peer)]));
        while let Ok(event) = stack.events.try_recv() {
            assert!(
                !matches!(event, SyncEvent::PeerDisconnected { ref scope, .. } if *scope == room),
                "{event:?}"
            );
        }
    }
}

/// Joining a room can push another one out of the announcement, and from then on it is on this
/// device to dial there.
#[tokio::test(flavor = "multi_thread")]
async fn a_room_pushed_out_of_the_announcement_still_connects() {
    let long = |initial: char| initial.to_string().repeat(48);
    let last = long('z');
    let a = stack_with_rooms("aaa", &[], &[&last])
        .await
        .expect("test stack");
    let z = stack_with_rooms("zzz", &[], &[&last])
        .await
        .expect("test stack");
    // Only z sees the other, so nobody dials as long as z announces the room.
    z.manager.peer_discovered(peer_info(&a));

    for initial in ['b', 'c', 'd', 'e'] {
        z.manager.join_room(&long(initial));
    }
    assert!(!z.manager.announced_rooms().contains(&last));
    wait_for("z to dial a in the room it no longer announces", || {
        !a.manager.connected(&Scope::room(&last)).is_empty()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unjoined_room_hello_is_refused_even_for_allowed_device() {
    // "zzz" is on the devices allowlist, which must NOT grant room access.
    let mut a = stack("aaa", &["zzz"]).await.expect("test stack");

    let mut client = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_send(&mut client, hello_frame("raw-room", "room:attic")).await;
    // The server sends its HELLO before validating ours, then closes without
    // accepting.
    let hello = raw_recv(&mut client).await.expect("server HELLO");
    assert_eq!(hello[0], TAG_HELLO);
    assert!(
        raw_recv(&mut client).await.is_none(),
        "an un-joined room HELLO must be closed without ACCEPT"
    );

    assert_eq!(
        a.docs.scopes(),
        vec![Scope::Devices],
        "a refused room HELLO must not create a room doc"
    );
    assert!(a.manager.connected(&Scope::room("attic")).is_empty());
    if let Ok(event) = a.events.try_recv() {
        panic!("no events may be emitted for a refused room connection: {event:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn leave_room_hangs_up_and_stops_room_sync() {
    let mut a = stack_with_rooms("aaa", &[], &["attic"])
        .await
        .expect("test stack");
    let mut b = stack_with_rooms("bbb", &[], &["attic"])
        .await
        .expect("test stack");
    let room = Scope::room("attic");
    connect_mutually(&a, &b);

    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", room.clone()),
    )
    .await;
    expect_event(
        &mut b.events,
        connected_event("aaa", "device-aaa", room.clone()),
    )
    .await;

    let a_room = a.docs.get(&room).unwrap();
    let b_room = b.docs.get(&room).unwrap();

    b.manager.leave_room("attic").await;
    expect_event(&mut b.events, disconnected_event("aaa", room.clone())).await;
    expect_event(&mut a.events, disconnected_event("bbb", room.clone())).await;
    wait_for("both sides drop the room connection", || {
        a.manager.connected(&room).is_empty() && b.manager.connected(&room).is_empty()
    })
    .await;

    // A keeps the room open and adds an entry. A's dialer keeps retrying and
    // B's doc object still exists (the app removes it separately), but B has
    // left, so nothing may arrive.
    a_room.add_entry(&a.device, "after leave".into()).unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        b_room.entries().is_empty(),
        "an entry crossed into a room that was left"
    );
    if let Ok(event) = b.events.try_recv() {
        panic!("no further events expected on the leaving side: {event:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn devices_and_room_connections_coexist_without_cross_bleed() {
    let mut a = stack_with_rooms("aaa", &["bbb"], &["attic"])
        .await
        .expect("test stack");
    let mut b = stack_with_rooms("bbb", &["aaa"], &["attic"])
        .await
        .expect("test stack");
    let room = Scope::room("attic");
    connect_mutually(&a, &b);

    // The devices and room connections race each other, so the two
    // PeerConnected events can arrive in either order.
    expect_events(
        &mut a.events,
        vec![
            connected_event("bbb", "device-bbb", Scope::Devices),
            connected_event("bbb", "device-bbb", room.clone()),
        ],
    )
    .await;
    expect_events(
        &mut b.events,
        vec![
            connected_event("aaa", "device-aaa", Scope::Devices),
            connected_event("aaa", "device-aaa", room.clone()),
        ],
    )
    .await;
    assert_eq!(
        a.manager.connected(&Scope::Devices),
        HashSet::from([id("bbb")])
    );
    assert_eq!(a.manager.connected(&room), HashSet::from([id("bbb")]));

    let a_room = a.docs.get(&room).unwrap();
    let b_room = b.docs.get(&room).unwrap();

    a.doc.add_entry(&a.device, "personal".into()).unwrap();
    wait_for("devices entry to reach b's devices doc", || {
        b.doc.entries().iter().any(|e| e.text == "personal")
    })
    .await;

    a_room.add_entry(&a.device, "shared".into()).unwrap();
    wait_for("room entry to reach b's room doc", || {
        b_room.entries().iter().any(|e| e.text == "shared")
    })
    .await;

    // Each update must land only in its own scope's doc.
    assert!(
        b_room.entries().iter().all(|e| e.text != "personal"),
        "a devices entry bled into the room doc"
    );
    assert!(
        b.doc.entries().iter().all(|e| e.text != "shared"),
        "a room entry bled into the devices doc"
    );
    assert!(a_room.entries().iter().all(|e| e.text != "personal"));
    assert!(a.doc.entries().iter().all(|e| e.text != "shared"));
}

/// The peer may still count on the old connection until it accepts the new one, so the old one
/// has to keep working up to then.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_connection_works_until_the_peer_accepts_the_new_one() {
    let mut a = stack("aaa", &["zzz"]).await.expect("test stack");
    let mut old = raw_connect(a.addr, "zzz").await.expect("connect");
    raw_handshake(&mut old, "old", "devices")
        .await
        .expect("handshake");
    // The server has the ACCEPT of the old connection before the new one replaces it.
    expect_event(&mut a.events, connected_event("zzz", "old", Scope::Devices)).await;
    let mut new = raw_connect(a.addr, "zzz").await.expect("connect");
    raw_introduce(&mut new, "new", "devices")
        .await
        .expect("introduction");

    // The server has registered the new connection, and still uses the old one.
    a.doc.add_entry(&a.device, "in between".into()).unwrap();
    let entry = raw_recv_entry(&mut old).await.expect("ENTRY frame");
    assert_eq!(entry.text, "in between");

    raw_send(&mut new, vec![TAG_ACCEPT]).await;
    assert!(raw_closed(&mut old).await);
}

/// A connection can be replaced before the peer's ACCEPT on it arrives.
///
/// The peer counts on it all the same, so it works like one that was replaced later.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_replaced_before_it_was_accepted_works_too() {
    let mut a = stack("aaa", &["zzz"]).await.expect("test stack");
    let mut old = raw_connect(a.addr, "zzz").await.expect("connect");
    raw_introduce(&mut old, "old", "devices")
        .await
        .expect("introduction");
    let mut new = raw_connect(a.addr, "zzz").await.expect("connect");
    raw_introduce(&mut new, "new", "devices")
        .await
        .expect("introduction");

    // The server has registered the new connection, and only now learns that the peer
    // accepted the old one.
    raw_send(&mut old, vec![TAG_ACCEPT]).await;
    a.doc.add_entry(&a.device, "in between".into()).unwrap();
    let entry = raw_recv_entry(&mut old).await.expect("ENTRY frame");
    assert_eq!(entry.text, "in between");

    raw_send(&mut new, vec![TAG_ACCEPT]).await;
    assert!(raw_closed(&mut old).await);
    // The peer is announced once, for the new connection, and never reported as gone.
    let first_event = tokio::time::timeout(TIMEOUT, a.events.recv()).await;
    assert_eq!(
        first_event,
        Ok(Some(connected_event("zzz", "new", Scope::Devices)))
    );
}

/// Until the peer accepts the new connection there are two, and both end with the trust.
#[tokio::test(flavor = "multi_thread")]
async fn unpairing_hangs_up_a_replaced_connection_too() {
    let mut a = stack("aaa", &["zzz"]).await.expect("test stack");
    let mut old = raw_connect(a.addr, "zzz").await.expect("connect");
    raw_handshake(&mut old, "old", "devices")
        .await
        .expect("handshake");
    // The server has the ACCEPT of the old connection before the new one replaces it.
    expect_event(&mut a.events, connected_event("zzz", "old", Scope::Devices)).await;
    let mut new = raw_connect(a.addr, "zzz").await.expect("connect");
    raw_introduce(&mut new, "new", "devices")
        .await
        .expect("introduction");

    a.manager.set_trusted(&id("zzz"), false).await;
    assert!(raw_closed(&mut old).await);
    assert!(raw_closed(&mut new).await);
}

/// A peer that keeps opening connections without accepting the newest cannot pile them up.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_latest_replaced_connection_stays_open() {
    let a = stack("aaa", &["zzz"]).await.expect("test stack");
    a.doc.add_entry(&a.device, "history".into()).unwrap();
    let mut clients = Vec::new();
    for name in ["first", "second", "third"] {
        let mut client = raw_connect(a.addr, "zzz").await.expect("connect");
        raw_introduce(&mut client, name, "devices")
            .await
            .expect("introduction");
        // Accepted too late: the next connection has replaced it by then.
        // The entry shows that the server has the ACCEPT, so it does not give up on it either.
        if let Some(previous) = clients.last_mut() {
            raw_send(previous, vec![TAG_ACCEPT]).await;
            raw_recv_entry(previous).await.expect("ENTRY frame");
        }
        clients.push(client);
    }
    let [first, second, third] = clients.as_mut_slice() else {
        panic!("three clients");
    };

    // The third connection replaced the second, which lets go of the first.
    assert!(raw_closed(first).await);
    // That was not the end of all three: the third one still waits to be accepted, and the
    // second one stays open until then.
    raw_send(third, vec![TAG_ACCEPT]).await;
    raw_recv_entry(third).await.expect("ENTRY frame");
    assert!(raw_closed(second).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn takeover_is_keyed_per_device_and_scope() {
    let mut a = stack_with_rooms("aaa", &["zzz"], &["attic"])
        .await
        .expect("test stack");
    let room = Scope::room("attic");
    let a_room = a.docs.get(&room).unwrap();

    // Devices-scope connection for "zzz".
    let mut devices_client = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_handshake(&mut devices_client, "raw-devices", "devices")
        .await
        .expect("handshake");
    expect_event(
        &mut a.events,
        connected_event("zzz", "raw-devices", Scope::Devices),
    )
    .await;

    // A room-scope connection for the same device id must coexist with the
    // devices one, not displace it.
    let mut room_client1 = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_handshake(&mut room_client1, "raw-room-1", "room:attic")
        .await
        .expect("handshake");
    expect_event(
        &mut a.events,
        connected_event("zzz", "raw-room-1", room.clone()),
    )
    .await;
    assert_eq!(
        a.manager.connected(&Scope::Devices),
        HashSet::from([id("zzz")])
    );
    assert_eq!(a.manager.connected(&room), HashSet::from([id("zzz")]));

    // A second room connection for the same device takes over the room
    // connection only.
    let mut room_client2 = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_handshake(&mut room_client2, "raw-room-2", "room:attic")
        .await
        .expect("handshake");
    assert!(
        raw_recv(&mut room_client1).await.is_none(),
        "the displaced room connection must be closed by the server"
    );

    // The devices connection survived the room takeover: entries still flow.
    a.doc.add_entry(&a.device, "devices entry".into()).unwrap();
    let entry = raw_recv_entry(&mut devices_client)
        .await
        .expect("ENTRY on the devices connection");
    assert_eq!(entry.text, "devices entry");

    // ...and room entries land on the surviving room connection.
    a_room.add_entry(&a.device, "room entry".into()).unwrap();
    let entry = raw_recv_entry(&mut room_client2)
        .await
        .expect("ENTRY on the room connection");
    assert_eq!(entry.text, "room entry");

    assert_eq!(
        a.manager.connected(&Scope::Devices),
        HashSet::from([id("zzz")])
    );
    assert_eq!(a.manager.connected(&room), HashSet::from([id("zzz")]));
    while let Ok(event) = a.events.try_recv() {
        assert!(
            !matches!(event, SyncEvent::PeerDisconnected { .. }),
            "a per-scope takeover must not flap any scope to disconnected: {event:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn joining_after_discovery_dials_known_peers() {
    let mut a = stack("aaa", &[]).await.expect("test stack");
    let mut b = stack("bbb", &[]).await.expect("test stack");
    let room = Scope::room("attic");

    // Discovery happens before either side joins; both already advertise the
    // room (as their mDNS TXT records would).
    let mut info_a = peer_info(&a);
    info_a.rooms = vec!["attic".to_string()];
    let mut info_b = peer_info(&b);
    info_b.rooms = vec!["attic".to_string()];
    a.manager.peer_discovered(info_b);
    b.manager.peer_discovered(info_a);

    // Without a join on our side nothing may connect, advertised or not.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(a.manager.connected(&room).is_empty());
    assert!(b.manager.connected(&room).is_empty());

    b.manager.join_room("attic");
    a.manager.join_room("attic");
    // Idempotent: a second join must not spawn a second dialer/connection.
    a.manager.join_room("attic");

    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", room.clone()),
    )
    .await;
    expect_event(
        &mut b.events,
        connected_event("aaa", "device-aaa", room.clone()),
    )
    .await;
    wait_for("exactly one room connection per side", || {
        a.manager.connected(&room) == HashSet::from([id("bbb")])
            && b.manager.connected(&room) == HashSet::from([id("aaa")])
    })
    .await;
}

/// A history as large as one gets reaches a peer, and so does a small copy after it.
#[tokio::test(flavor = "multi_thread")]
async fn large_history_reaches_a_peer_and_later_copies_follow() {
    let a = trusting_stack("aaa").await.expect("test stack");
    let b = trusting_stack("bbb").await.expect("test stack");
    for i in 0..12 {
        let text = format!("{i}:{}", "x".repeat(900 * 1024));
        a.doc.add_entry(&a.device, text).unwrap();
    }
    a.doc
        .add_entry(&a.device, "newest of the large history".into())
        .unwrap();
    assert!(
        bytes(&a.doc) >= MAX_HISTORY_BYTES,
        "the test needs a large history"
    );
    connect_mutually(&a, &b);

    wait_for("the large history to reach b", || {
        a.doc.entries() == b.doc.entries()
    })
    .await;
    assert!(has(&b.doc, "newest of the large history"));

    a.doc
        .add_entry(&a.device, "small copy afterwards".into())
        .unwrap();
    wait_for("a later small copy to reach b", || {
        has(&b.doc, "small copy afterwards")
    })
    .await;
}

/// Two devices that each hold a full history for the other exchange them at once, and end
/// up with the same one.
#[tokio::test(flavor = "multi_thread")]
async fn full_histories_cross_in_both_directions() {
    let a = trusting_stack("aaa").await.expect("test stack");
    let b = trusting_stack("bbb").await.expect("test stack");
    for i in 0..8 {
        for stack in [&a, &b] {
            let text = format!("{}{i}:{}", stack.device.id, "x".repeat(900 * 1024));
            stack.doc.add_entry(&stack.device, text).unwrap();
        }
    }
    a.doc.add_entry(&a.device, "newest of a".into()).unwrap();
    b.doc.add_entry(&b.device, "newest of b".into()).unwrap();
    connect_mutually(&a, &b);

    wait_for("both devices to keep the same history", || {
        a.doc.entries() == b.doc.entries() && has(&a.doc, "newest of b")
    })
    .await;
    assert!(has(&b.doc, "newest of a"));
    assert!(bytes(&a.doc) < MAX_HISTORY_BYTES + MAX_ENTRY_BYTES);
}

/// Three paired devices in a line, where the outer two cannot reach each other and each filled
/// its history before they met, end up with the same history through the middle one.
#[tokio::test(flavor = "multi_thread")]
async fn line_of_devices_converges_through_the_middle() {
    let a = stack("aaa", &["bbb", "ccc"]).await.expect("test stack");
    let b = stack("bbb", &["aaa", "ccc"]).await.expect("test stack");
    let c = stack("ccc", &["aaa", "bbb"]).await.expect("test stack");
    for i in 0..150 {
        a.doc.add_entry(&a.device, format!("a{i}")).unwrap();
        c.doc.add_entry(&c.device, format!("c{i}")).unwrap();
    }
    connect_mutually(&a, &b);
    connect_mutually(&b, &c);

    wait_for("all three devices to keep the same history", || {
        let entries = b.doc.entries();
        entries.len() == MAX_HISTORY && a.doc.entries() == entries && c.doc.entries() == entries
    })
    .await;
    assert!(has(&a.doc, "c149") && has(&c.doc, "a149"));
    assert!(
        a.manager.connected(&Scope::Devices) == HashSet::from([id("bbb")]),
        "a only ever talks to b"
    );

    c.doc.add_entry(&c.device, "after they met".into()).unwrap();
    wait_for("a later copy of c to reach a", || {
        has(&a.doc, "after they met")
    })
    .await;
    assert_eq!(a.doc.entries(), c.doc.entries());
}

/// However much a peer sends, the history it leaves behind stays within its bounds.
#[tokio::test(flavor = "multi_thread")]
async fn peer_cannot_grow_the_history_past_its_bounds() {
    let a = trusting_stack("aaa").await.expect("test stack");
    let mut client = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_handshake(&mut client, "raw", "devices")
        .await
        .expect("handshake");

    // Ten times the size a history keeps, then twice the number of entries.
    for seq in 1..=40 {
        let entry = grown_to_the_limit(peer_entry("zzz", seq, format!("large {seq}:")));
        raw_send(&mut client, entry_frame(&entry)).await;
    }
    for seq in 41..=440 {
        raw_send(
            &mut client,
            entry_frame(&peer_entry("zzz", seq, format!("small {seq}"))),
        )
        .await;
    }

    wait_for("the last entry of the peer to arrive", || {
        has(&a.doc, "small 440")
    })
    .await;
    assert_eq!(a.doc.entries().len(), MAX_HISTORY);
    assert!(bytes(&a.doc) < MAX_HISTORY_BYTES + MAX_ENTRY_BYTES);
}

/// What no device sends once it is connected, each with a description.
fn bad_frames() -> Vec<(&'static str, Vec<u8>)> {
    let too_large = {
        let mut entry = grown_to_the_limit(peer_entry("zzz", 9, "too large"));
        entry.text.push('x');
        entry
    };
    let too_large_elsewhere = {
        let mut entry = peer_entry("zzz", 9, "too large");
        entry.device_name = "x".repeat(MAX_ENTRY_BYTES);
        entry
    };
    vec![
        ("unknown tag", vec![0x7f, 1, 2]),
        ("empty frame", Vec::new()),
        ("second HELLO", hello_frame("raw", "devices")),
        ("ACCEPT with a payload", vec![TAG_ACCEPT, 0]),
        (
            "ENTRY that is no JSON",
            tagged(TAG_ENTRY, b"\xff\xfe not json"),
        ),
        (
            "ENTRY with a field missing",
            tagged(TAG_ENTRY, br#"{"seq":1,"id":"x","text":"t"}"#),
        ),
        ("ENTRY over the size limit", entry_frame(&too_large)),
        (
            "ENTRY over the size limit in another field",
            entry_frame(&too_large_elsewhere),
        ),
        (
            "frame over the frame limit",
            vec![TAG_ENTRY; MAX_FRAME_BYTES + 1],
        ),
    ]
}

/// Frames no device sends end the connection they came on and change nothing: the history
/// stays as it was, and a connection to another device keeps working.
#[tokio::test(flavor = "multi_thread")]
async fn bad_frames_end_only_the_connection_that_sent_them() {
    let mut a = trusting_stack("aaa").await.expect("test stack");
    let mut b = trusting_stack("bbb").await.expect("test stack");
    connect_mutually(&a, &b);
    expect_event(
        &mut a.events,
        connected_event("bbb", "device-bbb", Scope::Devices),
    )
    .await;
    expect_event(
        &mut b.events,
        connected_event("aaa", "device-aaa", Scope::Devices),
    )
    .await;
    a.doc.add_entry(&a.device, "kept".into()).unwrap();
    wait_for("the first copy to reach b", || has(&b.doc, "kept")).await;

    for (what, frame) in bad_frames() {
        let mut client = raw_connect(a.addr, "zzz")
            .await
            .expect("connect to test stack");
        raw_handshake(&mut client, "raw", "devices")
            .await
            .expect("handshake");
        raw_send(&mut client, frame).await;
        assert!(
            raw_closed(&mut client).await,
            "{what} must end the connection"
        );
    }

    // An entry before the peer was accepted in turn.
    let mut client = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_send(&mut client, hello_frame("raw", "devices")).await;
    raw_send(&mut client, entry_frame(&peer_entry("zzz", 9, "early"))).await;
    assert!(
        raw_closed(&mut client).await,
        "an ENTRY before ACCEPT must end the connection"
    );

    // Entries far ahead of any history are taken without complaint, but not kept.
    let mut client = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_handshake(&mut client, "raw", "devices")
        .await
        .expect("handshake");
    for i in 0..MAX_HISTORY {
        let entry = peer_entry("zzz", u64::MAX, format!("far ahead {i}"));
        raw_send(&mut client, entry_frame(&entry)).await;
    }
    raw_send(&mut client, entry_frame(&peer_entry("zzz", 2, "from zzz"))).await;
    wait_for("the last entry of the peer to arrive", || {
        has(&a.doc, "from zzz")
    })
    .await;

    assert_eq!(texts(&a.doc), ["kept", "from zzz"]);
    // What b adds comes after the entries it has.
    wait_for("the entry of the peer to reach b", || {
        has(&b.doc, "from zzz")
    })
    .await;
    b.doc.add_entry(&b.device, "from b".into()).unwrap();
    wait_for("a copy of b to reach a", || has(&a.doc, "from b")).await;
    a.doc.add_entry(&a.device, "from a".into()).unwrap();
    wait_for("a copy of a to reach b", || has(&b.doc, "from a")).await;
    assert_eq!(texts(&b.doc), ["kept", "from zzz", "from b", "from a"]);
    assert_eq!(a.doc.entries(), b.doc.entries());
    while let Ok(event) = a.events.try_recv() {
        assert_ne!(
            event,
            disconnected_event("bbb", Scope::Devices),
            "the connection to b must survive"
        );
    }
}

/// A copy is handed to a connected peer as one frame of its own size, however large the
/// history is.
#[tokio::test(flavor = "multi_thread")]
async fn small_copy_is_handed_over_alone() {
    let a = trusting_stack("aaa").await.expect("test stack");
    for i in 0..8 {
        let text = format!("{i}:{}", "x".repeat(900 * 1024));
        a.doc.add_entry(&a.device, text).unwrap();
    }
    let mut client = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_handshake(&mut client, "raw", "devices")
        .await
        .expect("handshake");
    for expected in a.doc.entries() {
        let entry = raw_recv_entry(&mut client).await.expect("ENTRY frame");
        assert_eq!(entry, *expected);
    }

    a.doc.add_entry(&a.device, "small copy".into()).unwrap();
    let frame = raw_recv(&mut client).await.expect("ENTRY frame");
    assert!(frame.len() < 512, "{} bytes for a small copy", frame.len());
    assert_eq!(frame[0], TAG_ENTRY);
    let entry: ClipEntry = serde_json::from_slice(&frame[1..]).unwrap();
    assert_eq!(entry.text, "small copy");

    let more = tokio::time::timeout(Duration::from_millis(500), raw_recv(&mut client)).await;
    assert!(more.is_err(), "nothing else may follow: {more:?}");
}

/// A device that speaks another protocol version is refused before it learns anything but
/// that this one is there. Up to version 3, a connection started with a HELLO in the clear.
#[tokio::test(flavor = "multi_thread")]
async fn other_protocol_versions_are_refused() {
    let mut a = trusting_stack("aaa").await.expect("test stack");
    a.doc.add_entry(&a.device, "not for them".into()).unwrap();

    let next = [&[PROTOCOL_VERSION + 1][..], &[0; 32]].concat();
    for first_message in [hello_frame("old", "devices"), next] {
        let mut socket = raw_socket(a.addr).await.expect("connect to test stack");
        socket
            .send(WsMessage::Binary(first_message.into()))
            .await
            .unwrap();
        assert_eq!(socket_recv(&mut socket).await, None);
    }
    // Somebody on the way made the messages of another version look like this one's.
    let client = raw_connect_as_version(a.addr, "zzz", PROTOCOL_VERSION + 1).await;
    assert!(client.is_none());
    if let Ok(event) = a.events.try_recv() {
        panic!("no events may be emitted for a refused version: {event:?}");
    }
}

/// A peer that sends its HELLO and then neither accepts nor hangs up is not kept waiting
/// for: the connection is closed, and the peer never counts as connected.
#[tokio::test(flavor = "multi_thread")]
async fn peer_that_never_accepts_is_hung_up() {
    let mut a = trusting_stack("aaa").await.expect("test stack");
    let mut client = raw_connect(a.addr, "zzz")
        .await
        .expect("connect to test stack");
    raw_send(&mut client, hello_frame("raw", "devices")).await;

    assert!(raw_closed(&mut client).await);
    assert!(a.manager.connected(&Scope::Devices).is_empty());
    if let Ok(event) = a.events.try_recv() {
        panic!("a peer that never accepted must not be announced: {event:?}");
    }
}

/// Waits until the server has written something that `client` has not read yet.
async fn raw_unread(client: &mut RawClient) -> bool {
    let tokio_tungstenite::MaybeTlsStream::Plain(tcp) = client.socket.get_ref() else {
        return false;
    };
    let unread = tokio::time::timeout(TIMEOUT, tcp.peek(&mut [0])).await;
    matches!(unread, Ok(Ok(1)))
}

/// Blocking a device and leaving a room both cut off an entry that is still being sent.
#[tokio::test]
#[cfg_attr(
    windows,
    ignore = "Windows takes an entry of any size into its send buffer at once, so none is ever cut off"
)]
async fn an_entry_being_sent_stops_with_the_revocation() {
    for scope in [Scope::Devices, Scope::room("attic")] {
        let a = stack_with_rooms("aaa", &["zzz"], &["attic"])
            .await
            .expect("test stack");
        let mut client = raw_connect(a.addr, "zzz").await.expect("connect");
        raw_handshake(&mut client, "raw", &scope.to_string())
            .await
            .expect("handshake");

        // JSON spends six bytes on each of these characters, so the frame is larger than what
        // the network buffers take while the client reads nothing.
        let text = "\u{1}".repeat(ClipEntry::max_text_bytes(&a.device));
        let doc = a.docs.get(&scope).unwrap();
        doc.add_entry(&a.device, text).unwrap();
        assert!(raw_unread(&mut client).await);

        // It does not wait for the peer, which still reads nothing.
        // A paused clock only moves when everything waits for a timer, so it shows such a wait
        // however slow the machine is.
        tokio::time::pause();
        let start = tokio::time::Instant::now();
        match &scope {
            Scope::Devices => a.manager.set_trusted(&id("zzz"), false).await,
            Scope::Room(name) => a.manager.leave_room(name).await,
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
        tokio::time::resume();

        // The rest of the entry never follows, although the client now reads.
        let rest = tokio::time::timeout(TIMEOUT, async {
            while let Some(Ok(message)) = client.socket.next().await {
                assert!(!message.is_binary(), "an entry arrived in {scope}");
            }
        });
        rest.await.expect("the server closes the socket");
    }
}

/// The history no longer changes once the peer it came from is blocked.
#[tokio::test(flavor = "multi_thread")]
async fn no_entry_is_taken_in_after_the_revocation() {
    for round in 0..5 {
        let a = trusting_stack("aaa").await.expect("test stack");
        let mut client = raw_connect(a.addr, "zzz").await.expect("connect");
        raw_handshake(&mut client, "raw", "devices")
            .await
            .expect("handshake");
        // Entries of a device that stays trusted, which the blocked one passes on.
        // They are large, so the server is likely busy with one at the moment of the revocation.
        let flood = tokio::spawn(async move {
            for seq in 1..1_000 {
                let entry = peer_entry("ccc", seq, "x".repeat(MAX_ENTRY_BYTES / 16));
                raw_send(&mut client, entry_frame(&entry)).await;
            }
        });
        wait_for("the first entries", || !a.doc.entries().is_empty()).await;

        a.manager.set_trusted(&id("zzz"), false).await;
        let newest = a.doc.latest().map(|entry| entry.seq);
        flood.abort();
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(
            a.doc.latest().map(|entry| entry.seq),
            newest,
            "round {round}"
        );
    }
}

/// A device that opens connections without end is refused, and let in again once it closes some.
#[tokio::test(flavor = "multi_thread")]
async fn connections_from_one_address_are_limited() {
    let rooms: Vec<String> = (1..64).map(|room| format!("room{room}")).collect();
    let room_names: Vec<&str> = rooms.iter().map(String::as_str).collect();
    let a = stack_with_rooms("aaa", &["zzz"], &room_names)
        .await
        .expect("test stack");
    // The connections last as long as the test, however long it takes to open them all.
    let forever = Duration::from_hours(1);
    a.manager.set_keepalive(forever, forever);

    // A connection to the personal clipboard and one to each of 63 rooms.
    let mut scopes = vec![Scope::Devices];
    scopes.extend(rooms.iter().map(Scope::room));
    let mut established = Vec::new();
    for scope in scopes {
        let mut client = raw_connect(a.addr, "zzz").await.expect("a free slot");
        raw_handshake(&mut client, "raw", &scope.to_string())
            .await
            .expect("handshake");
        established.push(client);
    }

    // The server refuses the next one, and closes the socket that asked.
    let mut refused = tokio::net::TcpStream::connect(a.addr)
        .await
        .expect("connect");
    let request = [
        "GET /sync HTTP/1.1",
        "Host: localhost",
        "Connection: Upgrade",
        "Upgrade: websocket",
        "Sec-WebSocket-Version: 13",
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==",
        "\r\n",
    ]
    .join("\r\n");
    refused.write_all(request.as_bytes()).await.expect("send");
    let mut response = String::new();
    tokio::time::timeout(TIMEOUT, refused.read_to_string(&mut response))
        .await
        .expect("the server closes the socket")
        .expect("response");
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");

    established.clear();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while raw_socket(a.addr).await.is_none() {
        assert!(tokio::time::Instant::now() < deadline, "still refused");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}
