//! The shared history of one scope: the newest entries any device has seen, up to a fixed
//! number and size.
//!
//! A history is a set of immutable entries.
//! Devices only ever hand each other entries, and devices that trust the same others keep the
//! same ones: each sorts what it has by [`ClipEntry`]'s order and keeps the newest up to the
//! first entry that reaches [`MAX_HISTORY`] entries or [`MAX_HISTORY_BYTES`].
//! Which entries survive therefore depends only on the entries seen, never on the order or
//! the route they arrived by, and an entry that fell out can never come back, because the
//! oldest entry kept only ever moves up.
//! Nothing but a newer entry removes one, unless this device stops trusting the one that
//! created it.

use crate::entry::now_ms;
use crate::{ClipEntry, DeviceInfo, MAX_ENTRY_BYTES, TooLarge};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// Most entries a history keeps.
pub const MAX_HISTORY: usize = 200;

/// Size of entries, by [`ClipEntry::size`], at which a history stops keeping older ones.
///
/// The entry that reaches it is kept, so a history holds less than this plus
/// [`MAX_ENTRY_BYTES`].
pub const MAX_HISTORY_BYTES: usize = 4 * MAX_ENTRY_BYTES;

/// How far the clocks of two devices may be apart, see [`ClipDoc::merge`].
const MAX_CLOCK_SKEW: Duration = Duration::from_mins(1);

/// The shared history of one scope, safe to use from any thread.
pub struct ClipDoc {
    state: Mutex<State>,
    /// Counts the entries that entered the history, to wake whoever follows it.
    changes: watch::Sender<u64>,
}

#[derive(Default)]
struct State {
    /// The entries kept, oldest first.
    held: Vec<Held>,
    /// How many entries were ever inserted, which numbers them by arrival.
    arrivals: u64,
    /// Highest [`ClipEntry::seq`] seen, also of an entry that is not kept.
    newest_seq: u64,
}

struct Held {
    entry: Arc<ClipEntry>,
    /// Place in this device's order of arrival; a connection's cursor counts in it.
    arrival: u64,
    /// The connection that delivered the entry, `None` for one added on this device.
    source: Option<u64>,
}

impl State {
    /// Inserts `entry` and drops what no longer fits; false when the history is unchanged
    /// because it already has the entry or the entry is older than everything it keeps.
    fn insert(&mut self, entry: Arc<ClipEntry>, source: Option<u64>) -> bool {
        self.newest_seq = self.newest_seq.max(entry.seq);
        let Err(position) = self.held.binary_search_by(|held| held.entry.cmp(&entry)) else {
            return false;
        };
        self.arrivals += 1;
        self.held.insert(
            position,
            Held {
                entry,
                arrival: self.arrivals,
                source,
            },
        );

        // Keep the newest entries up to the first that reaches either limit.
        // Keeping that one too marks where the history ends, so an older entry offered later
        // is recognized as older and stays out on every device alike.
        let mut kept = 0;
        let mut bytes = 0;
        for held in self.held.iter().rev() {
            kept += 1;
            bytes += held.entry.size();
            if kept == MAX_HISTORY || bytes >= MAX_HISTORY_BYTES {
                break;
            }
        }
        let dropped = self.held.len() - kept;
        self.held.drain(..dropped);
        position >= dropped
    }
}

impl ClipDoc {
    /// Creates an empty history.
    #[must_use]
    pub fn new() -> Self {
        let (changes, _) = watch::channel(0);
        Self {
            state: Mutex::new(State::default()),
            changes,
        }
    }

    /// Adds `text` as the newest entry, created by `device`.
    ///
    /// Only an entry that a peer put ahead of this device's clock can still be above it, see
    /// [`ClipDoc::merge`].
    ///
    /// # Errors
    ///
    /// Returns [`TooLarge`] when the entry would exceed [`MAX_ENTRY_BYTES`]; the history is
    /// unchanged then.
    pub fn add_entry(&self, device: &DeviceInfo, text: String) -> Result<Arc<ClipEntry>, TooLarge> {
        let entry = {
            let mut state = self.state.lock();
            let seq = state.newest_seq.saturating_add(1).min(now_ms());
            let entry = Arc::new(ClipEntry::new(device, text, seq)?);
            state.insert(Arc::clone(&entry), None);
            entry
        };
        self.changes.send_modify(|count| *count += 1);
        Ok(entry)
    }

    /// Takes in an entry that the connection `source` delivered.
    ///
    /// An entry the history already has, or one older than everything it keeps, changes
    /// nothing.
    /// Neither does an entry whose `seq` is more than [`MAX_CLOCK_SKEW`] above this device's
    /// clock in milliseconds: no history gets that far by counting its entries, and keeping it
    /// would leave no room above it for entries added later.
    /// Every device keeps its own entries at or below its clock, so its peers take them in as
    /// long as their clocks agree this well, whatever others have sent it.
    ///
    /// # Errors
    ///
    /// Returns [`TooLarge`] for an entry over [`MAX_ENTRY_BYTES`], which no device creates.
    pub fn merge(&self, entry: ClipEntry, source: u64) -> Result<(), TooLarge> {
        if entry.size() > MAX_ENTRY_BYTES {
            return Err(TooLarge);
        }
        if is_too_far_ahead(entry.seq) {
            return Ok(());
        }
        let inserted = self.state.lock().insert(Arc::new(entry), Some(source));
        if inserted {
            self.changes.send_modify(|count| *count += 1);
        }
        Ok(())
    }

    /// Counts an entry at place `seq` that this device does not keep because it does not trust
    /// the one that created it.
    ///
    /// Entries added here later still come after it on the devices that keep it.
    pub fn pass_over(&self, seq: u64) {
        if !is_too_far_ahead(seq) {
            let mut state = self.state.lock();
            state.newest_seq = state.newest_seq.max(seq);
        }
    }

    /// Removes every entry that the device `device_id` created.
    pub fn remove_entries_of(&self, device_id: &str) {
        let mut state = self.state.lock();
        state.held.retain(|held| held.entry.device_id != device_id);
    }

    /// All entries, oldest first.
    pub fn entries(&self) -> Vec<Arc<ClipEntry>> {
        let state = self.state.lock();
        state
            .held
            .iter()
            .map(|held| Arc::clone(&held.entry))
            .collect()
    }

    /// The newest entry, or `None` when the history is empty.
    pub fn latest(&self) -> Option<Arc<ClipEntry>> {
        let state = self.state.lock();
        state.held.last().map(|held| Arc::clone(&held.entry))
    }

    /// The next entry to hand to the peer on connection `peer`: the earliest arrival after
    /// `cursor` that this peer did not deliver itself.
    ///
    /// Moves `cursor` to that entry.
    /// A connection that starts at zero and sends what this returns until it is `None`, again
    /// after every change, has handed over every entry the history keeps.
    pub fn next_for_peer(&self, cursor: &mut u64, peer: u64) -> Option<Arc<ClipEntry>> {
        let state = self.state.lock();
        let next = state
            .held
            .iter()
            .filter(|held| held.arrival > *cursor && held.source != Some(peer))
            .min_by_key(|held| held.arrival)?;
        *cursor = next.arrival;
        Some(Arc::clone(&next.entry))
    }

    /// A receiver that is notified whenever an entry entered the history.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }
}

/// Whether `seq` is above this device's clock by more than [`MAX_CLOCK_SKEW`], see
/// [`ClipDoc::merge`].
fn is_too_far_ahead(seq: u64) -> bool {
    let skew = u64::try_from(MAX_CLOCK_SKEW.as_millis()).unwrap_or(u64::MAX);
    seq > now_ms().saturating_add(skew)
}

impl Default for ClipDoc {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn device(id: &str) -> DeviceInfo {
        DeviceInfo {
            id: id.into(),
            name: format!("device-{id}"),
        }
    }

    /// An entry as another device would have created it at place `seq`.
    fn entry(seq: u64, text: impl Into<String>) -> ClipEntry {
        ClipEntry::new(&device("peer"), text.into(), seq).unwrap()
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

    /// Hands every entry of `from` to `to`, as one connection would.
    fn hand_over(from: &ClipDoc, to: &ClipDoc) {
        for entry in from.entries() {
            to.merge(ClipEntry::clone(&entry), 1).unwrap();
        }
    }

    /// A small deterministic generator, so the shuffled cases are the same on every run.
    struct Lcg(u64);

    impl Lcg {
        fn below(&mut self, bound: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            usize::try_from(self.0 >> 33).unwrap() % bound
        }
    }

    #[test]
    fn add_and_read_entries() {
        let doc = ClipDoc::new();
        let dev = device("d1");
        doc.add_entry(&dev, "hello".into()).unwrap();
        doc.add_entry(&dev, "world".into()).unwrap();

        assert_eq!(texts(&doc), ["hello", "world"]);
        assert_eq!(doc.latest().unwrap().text, "world");
        assert_eq!(doc.entries()[0].device_name, "device-d1");
    }

    #[test]
    fn history_keeps_the_newest_entries_up_to_the_count() {
        let doc = ClipDoc::new();
        let dev = device("d1");
        for i in 0..MAX_HISTORY + 50 {
            doc.add_entry(&dev, format!("entry {i}")).unwrap();
        }

        let entries = doc.entries();
        assert_eq!(entries.len(), MAX_HISTORY);
        assert_eq!(entries[0].text, "entry 50");
        assert_eq!(
            doc.latest().unwrap().text,
            format!("entry {}", MAX_HISTORY + 49)
        );
    }

    #[test]
    fn history_keeps_the_newest_entries_up_to_the_size() {
        let doc = ClipDoc::new();
        let dev = device("d1");
        let large = "x".repeat(MAX_ENTRY_BYTES / 2);
        for _ in 0..20 {
            doc.add_entry(&dev, large.clone()).unwrap();
        }

        // The entry that reaches the size is the last one kept.
        assert!(bytes(&doc) >= MAX_HISTORY_BYTES);
        assert!(bytes(&doc) < MAX_HISTORY_BYTES + MAX_ENTRY_BYTES);
        let without_oldest = bytes(&doc) - doc.entries()[0].size();
        assert!(without_oldest < MAX_HISTORY_BYTES);
    }

    #[test]
    fn too_large_a_text_is_refused_and_changes_nothing() {
        let doc = ClipDoc::new();
        let dev = device("d1");
        doc.add_entry(&dev, "kept".into()).unwrap();
        let changes = doc.subscribe();

        let too_large = "x".repeat(ClipEntry::max_text_bytes(&dev) + 1);
        assert_eq!(doc.add_entry(&dev, too_large).map(|_| ()), Err(TooLarge));

        assert_eq!(texts(&doc), ["kept"]);
        assert!(!changes.has_changed().unwrap());
    }

    #[test]
    fn too_large_an_entry_from_a_peer_is_refused_and_changes_nothing() {
        let doc = ClipDoc::new();
        doc.add_entry(&device("d1"), "kept".into()).unwrap();

        let mut forged = entry(5, "x");
        forged.text = "x".repeat(MAX_ENTRY_BYTES);
        assert_eq!(doc.merge(forged.clone(), 1), Err(TooLarge));
        // The size counts every string, so a peer cannot hide it in another field.
        forged.text = String::new();
        forged.device_name = "x".repeat(MAX_ENTRY_BYTES);
        assert_eq!(doc.merge(forged, 1), Err(TooLarge));

        assert_eq!(texts(&doc), ["kept"]);
    }

    /// Whatever arrives, the history stays within its count and size.
    #[test]
    fn history_stays_bounded_whatever_arrives() {
        let doc = ClipDoc::new();
        let mut random = Lcg(7);
        for round in 0..2_000 {
            let seq = u64::try_from(random.below(500)).unwrap();
            let size = match random.below(10) {
                0 => MAX_ENTRY_BYTES - 64,
                1 => MAX_ENTRY_BYTES / 3,
                _ => random.below(64),
            };
            doc.merge(entry(seq, format!("{round}:{}", "x".repeat(size))), 1)
                .unwrap();

            assert!(doc.entries().len() <= MAX_HISTORY);
            assert!(bytes(&doc) < MAX_HISTORY_BYTES + MAX_ENTRY_BYTES);
        }
    }

    /// Devices that received the same entries in different orders, some of them twice, keep
    /// exactly the same history.
    #[test]
    fn same_entries_in_any_order_give_the_same_history() {
        let mut random = Lcg(11);
        // More entries than fit by count and, with the large ones, by size.
        let mut entries: Vec<ClipEntry> = (0..400)
            .map(|i| {
                let seq = u64::try_from(random.below(300)).unwrap();
                let size = if random.below(40) == 0 {
                    MAX_ENTRY_BYTES / 2
                } else {
                    random.below(32)
                };
                entry(seq, format!("{i}:{}", "x".repeat(size)))
            })
            .collect();

        let reference = ClipDoc::new();
        for entry in &entries {
            reference.merge(entry.clone(), 1).unwrap();
        }
        for _ in 0..8 {
            // Shuffle, and deliver a random part a second time.
            for i in (1..entries.len()).rev() {
                entries.swap(i, random.below(i + 1));
            }
            let repeated = entries.len() / 3;
            let doc = ClipDoc::new();
            for entry in entries.iter().chain(&entries[..repeated]) {
                doc.merge(entry.clone(), 1).unwrap();
            }
            assert_eq!(doc.entries(), reference.entries());
        }
    }

    /// Two devices that filled their histories apart agree after exchanging them, and a third
    /// that only ever talks to one of them ends up with the same history.
    #[test]
    fn devices_converge_after_being_apart_and_through_a_relay() {
        let a = ClipDoc::new();
        let b = ClipDoc::new();
        let c = ClipDoc::new();
        for i in 0..150 {
            a.add_entry(&device("a"), format!("a{i}")).unwrap();
        }
        for i in 0..170 {
            b.add_entry(&device("b"), format!("b{i}")).unwrap();
        }
        b.add_entry(&device("b"), "x".repeat(MAX_ENTRY_BYTES / 2))
            .unwrap();

        // a and c never talk to each other: b relays.
        hand_over(&a, &b);
        hand_over(&b, &a);
        hand_over(&b, &c);
        c.add_entry(&device("c"), "from c".into()).unwrap();
        hand_over(&c, &b);
        hand_over(&b, &a);

        assert_eq!(a.entries(), b.entries());
        assert_eq!(b.entries(), c.entries());
        assert_eq!(a.entries().len(), MAX_HISTORY);
        assert_eq!(a.latest().unwrap().text, "from c");
    }

    /// An entry that fell out of the history does not come back when a device that still has
    /// it hands it over again.
    #[test]
    fn dropped_entry_does_not_return() {
        let stale = ClipDoc::new();
        stale.add_entry(&device("a"), "old".into()).unwrap();
        let old = ClipEntry::clone(&stale.latest().unwrap());

        let doc = ClipDoc::new();
        doc.merge(old.clone(), 1).unwrap();
        for i in 0..MAX_HISTORY {
            doc.add_entry(&device("b"), format!("new {i}")).unwrap();
        }
        assert!(!texts(&doc).contains(&"old".to_string()));

        let changes = doc.subscribe();
        doc.merge(old, 1).unwrap();
        assert!(!texts(&doc).contains(&"old".to_string()));
        assert!(!changes.has_changed().unwrap());
    }

    /// A peer removes entries only by adding newer ones: each entry it hands over pushes out
    /// at most one by count, and an entry older than the history pushes out nothing.
    #[test]
    fn a_peer_pushes_out_no_more_than_it_adds() {
        let doc = ClipDoc::new();
        for i in 0..MAX_HISTORY {
            doc.add_entry(&device("a"), format!("mine {i}")).unwrap();
        }
        let before = doc.entries();
        let top = doc.latest().unwrap().seq;

        doc.merge(entry(0, "older than everything"), 1).unwrap();
        assert_eq!(doc.entries(), before);

        for i in 0..10 {
            doc.merge(entry(top + 1, format!("theirs {i}")), 1).unwrap();
        }
        let after = doc.entries();
        assert_eq!(after.len(), MAX_HISTORY);
        assert_eq!(after[..MAX_HISTORY - 10], before[10..]);
    }

    /// A large entry pushes out older entries only up to its own size and the entry that
    /// straddles the limit.
    #[test]
    fn a_large_entry_pushes_out_no_more_than_its_size() {
        let doc = ClipDoc::new();
        let small = "x".repeat(MAX_HISTORY_BYTES / 100);
        for _ in 0..150 {
            doc.add_entry(&device("a"), small.clone()).unwrap();
        }
        let before = bytes(&doc);
        let oldest = doc.entries()[0].size();
        let top = doc.latest().unwrap().seq;

        let large = entry(top + 1, "x".repeat(MAX_ENTRY_BYTES / 2));
        let added = large.size();
        doc.merge(large, 1).unwrap();

        let pushed_out = before + added - bytes(&doc);
        assert!(
            pushed_out <= added + oldest,
            "{pushed_out} bytes pushed out"
        );
    }

    /// Entries that claim a place no history reaches by counting are not kept, so they cannot
    /// sit above everything a device adds afterwards.
    #[test]
    fn entries_far_ahead_do_not_bury_later_ones() {
        let doc = ClipDoc::new();
        doc.add_entry(&device("a"), "before".into()).unwrap();
        for i in 0..MAX_HISTORY {
            doc.merge(entry(u64::MAX - 1, format!("ahead {i}")), 1)
                .unwrap();
        }
        assert_eq!(texts(&doc), ["before"]);

        doc.add_entry(&device("a"), "after".into()).unwrap();
        assert_eq!(doc.latest().unwrap().text, "after");
    }

    /// A peer that puts an entry as far ahead as it can does not lift this device's own entries
    /// to a place where others refuse them.
    #[test]
    fn own_entries_stay_within_the_clock_whatever_a_peer_sent() {
        let skew = u64::try_from(MAX_CLOCK_SKEW.as_millis()).unwrap();
        for ahead in [0, skew] {
            let doc = ClipDoc::new();
            doc.merge(entry(now_ms() + ahead, "ahead"), 1).unwrap();
            assert_eq!(texts(&doc), ["ahead"]);

            let own = doc.add_entry(&device("a"), "own".into()).unwrap();
            assert!(own.seq <= now_ms());
            assert!(texts(&doc).contains(&"own".to_owned()));
        }
    }

    /// Two entries that differ only in their text are two entries: every device keeps both
    /// instead of whichever it saw first, and the web UI can tell them apart.
    #[test]
    fn entries_with_different_text_are_both_kept() {
        let first = entry(3, "one");
        let second = ClipEntry {
            text: "two".into(),
            ..first.clone()
        };

        assert_eq!(first.local_id(), first.clone().local_id());
        assert_ne!(first.local_id(), second.local_id());

        let a = ClipDoc::new();
        a.merge(first.clone(), 1).unwrap();
        a.merge(second.clone(), 1).unwrap();
        let b = ClipDoc::new();
        b.merge(second, 1).unwrap();
        b.merge(first, 1).unwrap();

        assert_eq!(texts(&a), ["one", "two"]);
        assert_eq!(a.entries(), b.entries());
    }

    /// A connection that follows the history is handed every entry once, except those its own
    /// peer delivered.
    #[test]
    fn a_connection_is_handed_each_entry_once_and_not_its_own() {
        let doc = ClipDoc::new();
        doc.add_entry(&device("a"), "local".into()).unwrap();
        doc.merge(entry(5, "from peer 1"), 1).unwrap();
        doc.merge(entry(6, "from peer 2"), 2).unwrap();

        let mut cursor = 0;
        let mut handed = Vec::new();
        while let Some(entry) = doc.next_for_peer(&mut cursor, 1) {
            handed.push(entry.text.clone());
        }
        assert_eq!(handed, ["local", "from peer 2"]);

        // Only what arrives afterwards is handed over next, also when it sorts first.
        doc.merge(entry(1, "late and old"), 2).unwrap();
        assert_eq!(
            doc.next_for_peer(&mut cursor, 1).unwrap().text,
            "late and old"
        );
        assert!(doc.next_for_peer(&mut cursor, 1).is_none());
    }

    /// An entry that is not kept takes no space and wakes nobody, and what this device adds
    /// afterwards still comes after it on a device that has both.
    #[test]
    fn an_entry_passed_over_leaves_only_its_place() {
        let doc = ClipDoc::new();
        doc.add_entry(&device("a"), "mine".into()).unwrap();
        let changes = doc.subscribe();

        let hidden = entry(50, "hidden");
        doc.pass_over(hidden.seq);
        assert_eq!(texts(&doc), ["mine"]);
        assert!(!changes.has_changed().unwrap());

        doc.add_entry(&device("a"), "mine again".into()).unwrap();
        doc.merge(hidden, 1).unwrap();
        assert_eq!(texts(&doc), ["mine", "hidden", "mine again"]);

        // A place no history reaches by counting is not counted either.
        doc.pass_over(u64::MAX);
        let next = doc.add_entry(&device("a"), "next".into()).unwrap();
        assert_eq!(next.seq, 52);
    }

    #[test]
    fn entries_of_one_device_can_be_removed() {
        let doc = ClipDoc::new();
        for (id, text) in [("a", "a1"), ("b", "b1"), ("a", "a2")] {
            doc.add_entry(&device(id), text.into()).unwrap();
        }

        doc.remove_entries_of("a");
        assert_eq!(texts(&doc), ["b1"]);
    }

    #[test]
    fn subscriber_is_notified_only_when_an_entry_enters() {
        let doc = ClipDoc::new();
        let mut changes = doc.subscribe();

        doc.add_entry(&device("d1"), "local".into()).unwrap();
        assert!(changes.has_changed().unwrap());
        changes.mark_unchanged();

        let remote = entry(9, "remote");
        doc.merge(remote.clone(), 1).unwrap();
        assert!(changes.has_changed().unwrap());
        changes.mark_unchanged();

        // The same entry again changes nothing, so a mesh does not pass it around forever.
        doc.merge(remote, 2).unwrap();
        assert!(!changes.has_changed().unwrap());
    }
}
