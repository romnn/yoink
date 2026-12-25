use crate::{ClipEntry, DeviceInfo, MAX_ENTRY_BYTES, MAX_HISTORY};
use parking_lot::Mutex;
use thiserror::Error;
use tokio::sync::broadcast;
use yrs::updates::decoder::Decode;
use yrs::updates::encoder::Encode;
use yrs::{Array, ArrayRef, Doc, Out, ReadTxn, StateVector, Transact, Update};

/// An encoded yrs update together with where it came from.
#[derive(Debug, Clone)]
pub struct DocUpdate {
    /// yrs update encoded with lib0 v1 encoding.
    pub update: Vec<u8>,
    /// Device id of the remote peer this update was received from, or `None`
    /// when the change originated locally. Sync forwards an update to every
    /// connected peer except its origin, which (together with yrs suppressing
    /// events for no-op transactions) prevents echo loops in a mesh.
    pub origin: Option<String>,
}

/// Why a remote update or state vector could not be ingested.
#[derive(Debug, Error)]
pub enum DocError {
    /// The byte slice was not a valid lib0 v1 update or state vector.
    #[error("malformed update or state vector: {0}")]
    Decode(#[from] yrs::encoding::read::Error),
    /// The update decoded but yrs rejected it during integration.
    #[error("failed to apply update: {0}")]
    Apply(#[from] yrs::error::UpdateError),
    /// The update would leave too much in the history that is not entries, which pruning never
    /// removes.
    #[error("update does not fit into the history")]
    TooLarge,
}

/// A text is longer than [`MAX_ENTRY_BYTES`], so it was not added to the history.
#[derive(Debug, Error)]
#[error("text of {size} bytes is too large to share, the limit is {MAX_ENTRY_BYTES}")]
pub struct EntryTooLarge {
    /// Length of the refused text in bytes.
    pub size: usize,
}

/// Most bytes the entries may take together; older ones are pruned to stay within it.
///
/// A deletion reaches every device, so devices with different limits would all end up with the
/// smallest one.
const MAX_ENTRIES_BYTES: usize = 5 * 1024 * 1024;

/// Most bytes the rest of the history may take: records of deleted entries, updates that wait
/// for an earlier one, and whatever else a peer may put into a document.
///
/// Pruning cannot remove any of it, so it has a limit of its own and never takes the room of
/// entries.
/// An update that waits can hold an entry of the largest size.
///
/// Together with [`MAX_ENTRIES_BYTES`] this stays below [`crate::MAX_HISTORY_BYTES`] by more than
/// the few bytes that link one entry to the next.
const MAX_OTHER_BYTES: usize = MAX_ENTRY_BYTES + 512 * 1024;

/// Key the update observer is registered under; it lives as long as the doc.
const UPDATE_OBSERVER_KEY: &str = "yoink-update-broadcast";

/// Thread-safe wrapper around the shared clipboard yrs document.
///
/// The history stays within [`MAX_HISTORY`] entries and [`crate::MAX_HISTORY_BYTES`] encoded
/// bytes, whichever way content enters it.
///
/// All access goes through an internal mutex because yrs transactions demand
/// exclusive access to the document store (concurrent `transact_mut` calls
/// panic rather than block).
pub struct ClipDoc {
    state: Mutex<DocState>,
    updates: broadcast::Sender<DocUpdate>,
}

struct DocState {
    doc: Doc,
    entries: ArrayRef,
}

impl DocState {
    fn new() -> Self {
        let doc = Doc::new();
        let entries = doc.get_or_insert_array("entries");
        Self { doc, entries }
    }

    /// Everything a peer that has nothing yet needs, as a single update.
    fn encode(&self) -> Vec<u8> {
        self.doc
            .transact()
            .encode_state_as_update_v1(&StateVector::default())
    }

    fn apply(&self, update: &[u8], origin: Option<&str>) -> Result<(), DocError> {
        let update = Update::decode_v1(update)?;
        let mut txn = match origin {
            Some(origin) => self.doc.transact_mut_with(origin),
            None => self.doc.transact_mut(),
        };
        txn.apply_update(update)?;
        Ok(())
    }

    /// Remove the oldest entries until the others are within their limits.
    ///
    /// This is a transaction of its own, without an origin: within the one that applied a
    /// remote update, the deletions would count as the sender's and never be sent back to it.
    fn prune(&self) {
        let mut txn = self.doc.transact_mut();
        let sizes: Vec<usize> = self
            .entries
            .iter(&txn)
            .map(|out| encoded_len(&out))
            .collect();
        let mut room = MAX_ENTRIES_BYTES;
        let mut kept = 0;
        for size in sizes.into_iter().rev() {
            let Some(rest) = room.checked_sub(size).filter(|_| kept < MAX_HISTORY) else {
                break;
            };
            room = rest;
            kept += 1;
        }
        let excess = self.entries.len(&txn) - kept;
        self.entries.remove_range(&mut txn, 0, excess);
    }

    /// How many bytes of the encoded history are not entries.
    /// Removes all entries to find out, so this is for copies only.
    fn into_other_bytes(self) -> usize {
        {
            let mut txn = self.doc.transact_mut();
            let len = self.entries.len(&txn);
            self.entries.remove_range(&mut txn, 0, len);
        }
        self.encode().len()
    }
}

/// Encoded size of an item of the history.
///
/// Entries are plain values.
/// Anything else was not put there by yoink and counts as larger than there is room for.
fn encoded_len(item: &Out) -> usize {
    let Out::Any(value) = item else {
        return usize::MAX;
    };
    let mut encoded = Vec::new();
    value.encode(&mut encoded);
    encoded.len()
}

impl ClipDoc {
    /// Create an empty document with its update observer already wired to the
    /// broadcast channel returned by [`ClipDoc::subscribe`].
    ///
    /// # Panics
    ///
    /// Panics if the update observer cannot be registered. This is
    /// unreachable: registration needs an exclusive transaction, and nothing
    /// else can hold one on a doc that has not yet escaped this constructor.
    #[must_use]
    pub fn new() -> Self {
        let state = DocState::new();
        let (updates, _) = broadcast::channel(256);
        let tx = updates.clone();
        // Cannot fail here: registering the observer acquires an exclusive
        // transaction and nothing else can hold one on a freshly created doc.
        // The doc owns the observer, so it is dropped together with the doc.
        #[allow(
            clippy::expect_used,
            reason = "observer registration only fails when another txn is already held; impossible on a doc still inside its constructor (see the # Panics section)"
        )]
        state
            .doc
            .observe_update_v1(UPDATE_OBSERVER_KEY, move |txn, event| {
                let origin = txn
                    .origin()
                    .and_then(|o| std::str::from_utf8(o.as_ref()).ok())
                    .map(str::to_string);
                let _ = tx.send(DocUpdate {
                    update: event.update.clone(),
                    origin,
                });
            })
            .expect("freshly created doc has no competing transaction");
        Self {
            state: Mutex::new(state),
            updates,
        }
    }

    /// Restore a document from a snapshot produced by [`ClipDoc::snapshot`].
    ///
    /// # Errors
    ///
    /// Returns [`DocError::Decode`] if `snapshot` is not a valid lib0 v1
    /// update, or [`DocError::Apply`] if yrs rejects it during integration.
    pub fn load(snapshot: &[u8]) -> Result<Self, DocError> {
        let this = Self::new();
        this.apply_update(snapshot, None)?;
        Ok(this)
    }

    /// Append a locally produced clipboard entry, removing the oldest ones it leaves no room
    /// for.
    ///
    /// # Errors
    ///
    /// Returns [`EntryTooLarge`] if `text` is longer than [`MAX_ENTRY_BYTES`]; the history is
    /// then unchanged.
    pub fn add_entry(&self, device: &DeviceInfo, text: String) -> Result<ClipEntry, EntryTooLarge> {
        if text.len() > MAX_ENTRY_BYTES {
            return Err(EntryTooLarge { size: text.len() });
        }
        let entry = ClipEntry::new(device, text);
        let state = self.state.lock();
        state
            .entries
            .push_back(&mut state.doc.transact_mut(), entry.to_any());
        state.prune();
        Ok(entry)
    }

    /// All entries, oldest first.
    pub fn entries(&self) -> Vec<ClipEntry> {
        let state = self.state.lock();
        let txn = state.doc.transact();
        state
            .entries
            .iter(&txn)
            .filter_map(|out| match out {
                Out::Any(any) => ClipEntry::from_any(&any),
                _ => None,
            })
            .collect()
    }

    /// The most recently appended entry, or `None` when history is empty.
    pub fn latest(&self) -> Option<ClipEntry> {
        self.entries().pop()
    }

    /// This document's state vector, lib0 v1 encoded, for a peer to diff
    /// against in sync step 1.
    pub fn state_vector(&self) -> Vec<u8> {
        let state = self.state.lock();
        let txn = state.doc.transact();
        txn.state_vector().encode_v1()
    }

    /// Encode every change the remote peer (identified by its state vector)
    /// has not seen yet, *including* pending updates parked for missing
    /// dependencies (matching yrs' own `DefaultProtocol::handle_sync_step1`).
    /// This matters with partial trust graphs (for example, strict-pairing
    /// A<->B<->C): B relays everything it holds, and if parked updates were
    /// excluded (`encode_diff_v1`) they would be invisible to C until B
    /// happened to integrate them.
    ///
    /// # Errors
    ///
    /// Returns [`DocError::Decode`] if `remote_state_vector` is not a valid
    /// lib0 v1 state vector.
    pub fn diff(&self, remote_state_vector: &[u8]) -> Result<Vec<u8>, DocError> {
        let sv = StateVector::decode_v1(remote_state_vector)?;
        let state = self.state.lock();
        let txn = state.doc.transact();
        Ok(txn.encode_state_as_update_v1(&sv))
    }

    /// Apply a remote update, then remove the oldest entries it leaves no room for. `origin`
    /// should be the sending peer's device id so subscribers can avoid echoing the update back
    /// to it.
    ///
    /// # Errors
    ///
    /// Returns [`DocError::Decode`] if `update` is not a valid lib0 v1 update,
    /// [`DocError::Apply`] if yrs rejects it during integration, or [`DocError::TooLarge`] if
    /// it holds too much that is not entries. The history is unchanged then.
    pub fn apply_update(&self, update: &[u8], origin: Option<&str>) -> Result<(), DocError> {
        let state = self.state.lock();
        // yrs cannot take an update back, so a copy shows first what this one would leave behind.
        let copy = DocState::new();
        copy.apply(&state.encode(), None)?;
        copy.apply(update, None)?;
        if copy.into_other_bytes() > MAX_OTHER_BYTES {
            return Err(DocError::TooLarge);
        }
        state.apply(update, origin)?;
        state.prune();
        Ok(())
    }

    /// Full document state as a single update, suitable for persistence.
    pub fn snapshot(&self) -> Vec<u8> {
        self.state.lock().encode()
    }

    /// Subscribe to all committed changes (local and remote). Slow receivers
    /// may observe `Lagged` errors and should resync from current state.
    pub fn subscribe(&self) -> broadcast::Receiver<DocUpdate> {
        self.updates.subscribe()
    }
}

impl Default for ClipDoc {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MAX_HISTORY_BYTES;

    fn device(id: &str) -> DeviceInfo {
        DeviceInfo {
            id: id.into(),
            name: format!("device-{id}"),
        }
    }

    /// Sync two docs both ways via state-vector diff exchange.
    fn sync(a: &ClipDoc, b: &ClipDoc) {
        let diff_for_b = a.diff(&b.state_vector()).unwrap();
        let diff_for_a = b.diff(&a.state_vector()).unwrap();
        b.apply_update(&diff_for_b, Some("a")).unwrap();
        a.apply_update(&diff_for_a, Some("b")).unwrap();
    }

    #[test]
    fn add_and_read_entries() {
        let doc = ClipDoc::new();
        let dev = device("d1");
        doc.add_entry(&dev, "hello".into()).unwrap();
        doc.add_entry(&dev, "world".into()).unwrap();
        let entries = doc.entries();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].text, "hello");
        assert_eq!(entries[1].text, "world");
        assert_eq!(doc.latest().unwrap().text, "world");
        assert_eq!(entries[0].device_name, "device-d1");
    }

    #[test]
    fn concurrent_adds_converge() {
        let a = ClipDoc::new();
        let b = ClipDoc::new();
        a.add_entry(&device("a"), "from a".into()).unwrap();
        b.add_entry(&device("b"), "from b".into()).unwrap();
        sync(&a, &b);
        let ea = a.entries();
        let eb = b.entries();
        assert_eq!(ea, eb);
        assert_eq!(ea.len(), 2);
    }

    #[test]
    fn history_is_pruned() {
        let doc = ClipDoc::new();
        let dev = device("d1");
        for i in 0..(MAX_HISTORY + 50) {
            doc.add_entry(&dev, format!("entry {i}")).unwrap();
        }
        let entries = doc.entries();
        assert_eq!(u32::try_from(entries.len()).unwrap(), MAX_HISTORY);
        assert_eq!(
            entries.last().unwrap().text,
            format!("entry {}", MAX_HISTORY + 49)
        );
    }

    /// A text of `size` bytes that starts with `label`, so entries can be told apart.
    fn text_of(label: &str, size: usize) -> String {
        label.to_string() + &"x".repeat(size - label.len())
    }

    fn labels(doc: &ClipDoc) -> Vec<String> {
        doc.entries()
            .iter()
            .map(|entry| entry.text.trim_end_matches('x').to_string())
            .collect()
    }

    /// Large entries push out the oldest ones long before the entry count does.
    #[test]
    fn history_stays_within_its_encoded_size() {
        let doc = ClipDoc::new();
        for i in 0..6 {
            doc.add_entry(&device("d1"), text_of(&i.to_string(), MAX_ENTRY_BYTES))
                .unwrap();
        }
        assert_eq!(labels(&doc), ["4", "5"]);
        assert!(doc.snapshot().len() <= MAX_HISTORY_BYTES);
    }

    #[test]
    fn a_text_over_the_entry_limit_is_refused() {
        let doc = ClipDoc::new();
        doc.add_entry(&device("d1"), "kept".into()).unwrap();
        let refused = doc
            .add_entry(&device("d1"), text_of("big", MAX_ENTRY_BYTES + 1))
            .unwrap_err();
        assert_eq!(refused.size, MAX_ENTRY_BYTES + 1);
        assert_eq!(labels(&doc), ["kept"]);
    }

    /// Two full histories merge into one that is again within the limits, and the deletions
    /// this takes reach the device the update came from.
    #[test]
    fn a_remote_update_is_pruned_and_the_deletions_are_sent_back() {
        let a = ClipDoc::new();
        let b = ClipDoc::new();
        for i in 0..3 {
            a.add_entry(&device("a"), text_of(&format!("a{i}"), MAX_ENTRY_BYTES))
                .unwrap();
            b.add_entry(&device("b"), text_of(&format!("b{i}"), MAX_ENTRY_BYTES))
                .unwrap();
        }
        let mut b_updates = b.subscribe();
        let diff = a.diff(&b.state_vector()).unwrap();
        b.apply_update(&diff, Some("a")).unwrap();
        assert!(b.snapshot().len() <= MAX_HISTORY_BYTES);

        // The update itself is known to `a`.
        // The deletions carry no origin, so sync forwards them to `a` as well.
        assert_eq!(b_updates.try_recv().unwrap().origin.as_deref(), Some("a"));
        assert_eq!(b_updates.try_recv().unwrap().origin, None);

        sync(&a, &b);
        assert_eq!(a.entries(), b.entries());
        assert_eq!(a.entries().len(), 2);
    }

    /// The count limit holds for entries another device adds, too.
    #[test]
    fn remote_entries_count_towards_the_limit() {
        let a = ClipDoc::new();
        let b = ClipDoc::new();
        for i in 0..MAX_HISTORY {
            a.add_entry(&device("a"), format!("a{i}")).unwrap();
            b.add_entry(&device("b"), format!("b{i}")).unwrap();
        }
        sync(&a, &b);
        assert_eq!(u32::try_from(b.entries().len()).unwrap(), MAX_HISTORY);
    }

    /// An update with `size` bytes outside the entry list, where pruning cannot reach them.
    fn hidden_data(size: usize) -> Vec<u8> {
        let doc = Doc::new();
        let hidden = doc.get_or_insert_array("something-else");
        hidden.push_back(&mut doc.transact_mut(), text_of("", size));
        doc.transact()
            .encode_state_as_update_v1(&StateVector::default())
    }

    #[test]
    fn an_update_that_pruning_cannot_shrink_is_refused() {
        let doc = ClipDoc::new();
        doc.add_entry(&device("d1"), "kept".into()).unwrap();

        let before = doc.snapshot();
        assert!(matches!(
            doc.apply_update(&hidden_data(MAX_OTHER_BYTES), Some("peer")),
            Err(DocError::TooLarge)
        ));
        assert_eq!(doc.snapshot(), before);
    }

    /// As much hidden data as may get in still leaves the entries all of their room.
    #[test]
    fn hidden_data_does_not_push_out_entries() {
        let doc = ClipDoc::new();
        for label in ["1", "2"] {
            doc.add_entry(&device("d1"), text_of(label, MAX_ENTRY_BYTES))
                .unwrap();
        }
        doc.apply_update(&hidden_data(MAX_OTHER_BYTES - 1000), Some("peer"))
            .unwrap();
        doc.add_entry(&device("d1"), "3".into()).unwrap();
        assert_eq!(labels(&doc), ["1", "2", "3"]);
        assert!(doc.snapshot().len() <= MAX_HISTORY_BYTES);
    }

    /// A live update can overtake the history it builds on, and has to wait even if its entry
    /// is as large as entries get.
    #[test]
    fn a_large_entry_can_wait_for_an_earlier_update() {
        let a = ClipDoc::new();
        let mut updates = a.subscribe();
        a.add_entry(&device("a"), "first".into()).unwrap();
        a.add_entry(&device("a"), text_of("second", MAX_ENTRY_BYTES))
            .unwrap();
        let first = updates.try_recv().unwrap().update;
        let second = updates.try_recv().unwrap().update;

        let b = ClipDoc::new();
        b.apply_update(&second, Some("a")).unwrap();
        b.apply_update(&first, Some("a")).unwrap();
        assert_eq!(labels(&b), ["first", "second"]);
    }

    #[test]
    fn snapshot_roundtrip() {
        let doc = ClipDoc::new();
        doc.add_entry(&device("d1"), "persisted".into()).unwrap();
        let restored = ClipDoc::load(&doc.snapshot()).unwrap();
        assert_eq!(restored.entries(), doc.entries());
    }

    #[test]
    fn subscriber_sees_origin() {
        let doc = ClipDoc::new();
        let mut rx = doc.subscribe();

        doc.add_entry(&device("d1"), "local".into()).unwrap();
        let local = rx.try_recv().unwrap();
        assert_eq!(local.origin, None);

        let other = ClipDoc::new();
        other.add_entry(&device("d2"), "remote".into()).unwrap();
        let diff = other.diff(&doc.state_vector()).unwrap();
        doc.apply_update(&diff, Some("peer-1")).unwrap();
        let remote = rx.try_recv().unwrap();
        assert_eq!(remote.origin.as_deref(), Some("peer-1"));
    }

    #[test]
    fn diff_includes_pending_updates() {
        let a = ClipDoc::new();
        let mut updates = a.subscribe();
        a.add_entry(&device("a"), "first".into()).unwrap();
        let u1 = updates.try_recv().unwrap().update;
        a.add_entry(&device("a"), "second".into()).unwrap();
        let u2 = updates.try_recv().unwrap().update;

        // B receives only the second update; it is parked as pending because
        // its dependency (the first update) is missing.
        let b = ClipDoc::new();
        b.apply_update(&u2, Some("a")).unwrap();
        assert_eq!(b.entries().len(), 0, "u2 alone must stay parked at b");

        // C syncs from B alone (line topology a<->b<->c where a and c never
        // talk). B's diff must carry the parked update too, so that once C
        // obtains the first update it converges without ever reaching A.
        let c = ClipDoc::new();
        let diff = b.diff(&c.state_vector()).unwrap();
        c.apply_update(&diff, Some("b")).unwrap();
        c.apply_update(&u1, Some("a")).unwrap();
        let texts: Vec<_> = c.entries().into_iter().map(|e| e.text).collect();
        assert_eq!(texts, vec!["first".to_string(), "second".to_string()]);
    }

    #[test]
    fn noop_update_fires_no_event() {
        let a = ClipDoc::new();
        let b = ClipDoc::new();
        a.add_entry(&device("a"), "once".into()).unwrap();
        let diff = a.diff(&b.state_vector()).unwrap();
        b.apply_update(&diff, Some("a")).unwrap();

        let mut rx = b.subscribe();
        // Applying the exact same update again must not emit an event,
        // otherwise meshes of 3+ peers would re-broadcast forever.
        b.apply_update(&diff, Some("a")).unwrap();
        assert!(rx.try_recv().is_err());
    }
}
