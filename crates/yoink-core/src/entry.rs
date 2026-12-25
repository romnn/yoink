use crate::DeviceInfo;
use serde::{Deserialize, Serialize};
use std::hash::{BuildHasher as _, RandomState};
use std::sync::LazyLock;
use thiserror::Error;

/// Largest [`ClipEntry::size`] an entry may have.
pub const MAX_ENTRY_BYTES: usize = 1024 * 1024;

/// An entry is larger than [`MAX_ENTRY_BYTES`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("entry is larger than {MAX_ENTRY_BYTES} bytes")]
pub struct TooLarge;

/// A single clipboard item in the shared history, immutable once created.
///
/// Entries compare by all of their fields in declaration order, so [`ClipEntry::seq`] decides
/// first and two entries are equal only when they are the same in full.
/// That total order is what lets every device keep the same entries of a history.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ClipEntry {
    /// Place in the history's order: one more than the newest entry its device held when it
    /// created this one, but never above that device's clock in milliseconds.
    pub seq: u64,
    /// Creation time in unix milliseconds by the creating device's clock.
    /// Only shown and used to judge freshness; [`ClipEntry::seq`] orders the history.
    pub created_at_ms: u64,
    /// Id of the device that created the entry.
    pub device_id: String,
    /// Display name of the creating device at creation time (may go stale if
    /// the device later renames itself).
    pub device_name: String,
    /// The clipboard contents.
    pub text: String,
}

impl ClipEntry {
    /// Builds an entry at place `seq`, stamped with the device's identity and the current
    /// wall-clock time.
    ///
    /// # Errors
    ///
    /// Returns [`TooLarge`] when the entry would exceed [`MAX_ENTRY_BYTES`].
    pub fn new(device: &DeviceInfo, text: String, seq: u64) -> Result<Self, TooLarge> {
        let entry = Self {
            seq,
            created_at_ms: now_ms(),
            device_id: device.id.clone(),
            device_name: device.name.clone(),
            text,
        };
        if entry.size() > MAX_ENTRY_BYTES {
            return Err(TooLarge);
        }
        Ok(entry)
    }

    /// Bytes this entry counts for against [`MAX_ENTRY_BYTES`] and the history's budget: the
    /// length of its strings.
    #[must_use]
    pub fn size(&self) -> usize {
        self.device_id.len() + self.device_name.len() + self.text.len()
    }

    /// The longest text `device` can share, which is what [`MAX_ENTRY_BYTES`] leaves after the
    /// device's own id and name.
    #[must_use]
    pub fn max_text_bytes(device: &DeviceInfo) -> usize {
        MAX_ENTRY_BYTES.saturating_sub(device.id.len() + device.name.len())
    }

    /// Names this entry in the web UI, for as long as this process runs.
    ///
    /// Every field counts, and the key is random, so no peer can send an entry that is taken for
    /// another one.
    #[must_use]
    pub fn local_id(&self) -> String {
        static KEY: LazyLock<RandomState> = LazyLock::new(RandomState::new);
        format!("{:016x}", KEY.hash_one(self))
    }
}

/// Milliseconds since the unix epoch by this device's clock.
#[must_use]
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn device() -> DeviceInfo {
        DeviceInfo {
            id: "dev-1".into(),
            name: "laptop".into(),
        }
    }

    /// The limit a device is told for its texts is exactly the one `new` enforces.
    #[test]
    fn longest_text_fits_and_one_more_byte_does_not() {
        let device = device();
        let max = ClipEntry::max_text_bytes(&device);

        let entry = ClipEntry::new(&device, "x".repeat(max), 1).unwrap();
        assert_eq!(entry.size(), MAX_ENTRY_BYTES);
        assert_eq!(
            ClipEntry::new(&device, "x".repeat(max + 1), 1),
            Err(TooLarge)
        );
    }

    /// The order every device sorts a history by puts `seq` first.
    #[test]
    fn entries_order_by_seq_before_anything_else() {
        let device = device();
        let earlier = ClipEntry::new(&device, "zzz".into(), 1).unwrap();
        let later = ClipEntry::new(&device, "aaa".into(), 2).unwrap();
        assert!(earlier < later);
    }
}
