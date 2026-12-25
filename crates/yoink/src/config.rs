//! Persisted per-device state: `config.toml` and the secret `device.key` in the config dir.

use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use yoink_core::sanitize_room_name;
use yoink_sync::DeviceKey;

pub(crate) const CONFIG_FILE: &str = "config.toml";

/// Holds the 32 bytes of the [`DeviceKey`].
const KEY_FILE: &str = "device.key";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Config {
    /// Optional display-name override; when absent the hostname is used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Device ids explicitly paired; consulted only under `--require-pairing`.
    #[serde(default)]
    pub allowed: Vec<String>,
    /// Device ids explicitly blocked; consulted in the default trust model.
    #[serde(default)]
    pub blocked: Vec<String>,
    /// Sanitized names of the rooms this device has joined, kept sorted and
    /// rejoined on startup (room history itself is never persisted). The
    /// serde default keeps configs from before the rooms feature loading
    /// cleanly.
    #[serde(default)]
    pub rooms: Vec<String>,
}

impl Config {
    /// Load the config from `dir`, creating the directory and a fresh config on
    /// first run.
    ///
    /// A config file that exists but fails to parse is a hard error rather
    /// than a silent reset: wiping it would discard the user's trusted/blocked
    /// device lists.
    pub fn load_or_init(dir: &Path) -> anyhow::Result<Self> {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("failed to create config directory {}", dir.display()))?;
        let path = dir.join(CONFIG_FILE);
        match std::fs::read_to_string(&path) {
            Ok(raw) => toml::from_str(&raw).with_context(|| {
                format!(
                    "config file {} is corrupt; fix it or remove it \
                     (removing resets the trusted/blocked device lists)",
                    path.display()
                )
            }),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let config = Self::default();
                config.save(dir)?;
                Ok(config)
            }
            Err(err) => {
                Err(err).with_context(|| format!("failed to read config file {}", path.display()))
            }
        }
    }

    pub fn save(&self, dir: &Path) -> anyhow::Result<()> {
        let raw = toml::to_string_pretty(self).context("failed to serialize config")?;
        write_atomic(&dir.join(CONFIG_FILE), raw.as_bytes())
    }
}

/// The config with everything taken out that the program could not use.
pub(crate) struct UsableConfig {
    pub config: Config,
    /// Whether something was taken out, so that the file has to be written.
    pub changed: bool,
}

/// Load the config from `dir` as [`Config::load_or_init`] does.
pub(crate) fn load(dir: &Path) -> anyhow::Result<UsableConfig> {
    let mut config = Config::load_or_init(dir)?;
    // We only ever persist sanitized room names, but the config can be
    // hand-edited; canonicalize once so unsanitized names (which could never
    // round-trip the sync wire encoding) don't get advertised or joined.
    let rooms = sanitize_rooms(&config.rooms);
    let mut changed = rooms != config.rooms;
    config.rooms = rooms;
    if drop_unprovable_ids(&mut config.allowed) {
        tracing::warn!("devices now prove who they are with a key: pair your devices again");
        changed = true;
    }
    if drop_unprovable_ids(&mut config.blocked) {
        tracing::warn!(
            "devices now prove who they are with a key: block the devices you had blocked again"
        );
        changed = true;
    }
    Ok(UsableConfig { config, changed })
}

/// Load this device's identity from `dir`, which must exist, creating it on first run.
///
/// Losing the key makes every peer treat this machine as a new device, so a file that is
/// damaged is an error rather than a reason to make a new one.
pub(crate) fn load_or_create_key(dir: &Path) -> anyhow::Result<DeviceKey> {
    let path = dir.join(KEY_FILE);
    let exists = path.try_exists();
    if !exists.with_context(|| format!("failed to read device key {}", path.display()))? {
        create_key(dir, &path)
            .with_context(|| format!("failed to create device key {}", path.display()))?;
    }
    let bytes = std::fs::read(&path)
        .with_context(|| format!("failed to read device key {}", path.display()))?;
    <[u8; 32]>::try_from(bytes)
        .map(DeviceKey::from_bytes)
        .map_err(|_| {
            anyhow::anyhow!(
                "device key {} is damaged; restore it or remove it \
                 (after removing it, pair this device again everywhere)",
                path.display()
            )
        })
}

/// Create the device key at `path`, or leave the one another yoink created there meanwhile.
///
/// The file is complete once it has its name, and only this user may read it.
fn create_key(dir: &Path, path: &Path) -> anyhow::Result<()> {
    let key = DeviceKey::generate()?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(key.as_bytes())?;
    file.as_file().sync_all()?;
    match file.persist_noclobber(path) {
        Err(err) if err.error.kind() != std::io::ErrorKind::AlreadyExists => Err(err.error.into()),
        _ => Ok(()),
    }
}

/// Drop the ids no device can prove to own, and return whether there were any.
///
/// Those are from before a device's id was its public key; the devices they stood for have to
/// be paired or blocked again.
fn drop_unprovable_ids(ids: &mut Vec<String>) -> bool {
    let before = ids.len();
    ids.retain(|id| {
        id.len() == 64
            && id
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    });
    ids.len() != before
}

/// Canonicalize a persisted room list: sanitize every name, drop the
/// unusable ones with a warning (we never persist such names, so they can
/// only have been hand-edited in), then sort and dedupe so the config file
/// and the mDNS announcement stay deterministic.
fn sanitize_rooms(rooms: &[String]) -> Vec<String> {
    let mut sanitized: Vec<String> = rooms
        .iter()
        .filter_map(|raw| {
            let name = sanitize_room_name(raw);
            if name.is_none() {
                tracing::warn!(room = %raw, "dropping unusable room name from config");
            }
            name
        })
        .collect();
    sanitized.sort();
    sanitized.dedup();
    sanitized
}

/// Write via a sibling `.tmp` file and rename, so a crash mid-write can never
/// leave a truncated file behind.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    let tmp = tmp_path(path);
    std::fs::write(&tmp, bytes).with_context(|| format!("failed to write {}", tmp.display()))?;
    std::fs::rename(&tmp, path).with_context(|| format!("failed to replace {}", path.display()))
}

fn tmp_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".tmp");
    PathBuf::from(os)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!("yoink-config-test-{}", uuid::Uuid::new_v4())))
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn first_run_creates_and_persists_the_config() {
        let dir = TempDir::new();
        let created = Config::load_or_init(dir.path()).unwrap();
        assert!(created.name.is_none());
        assert_eq!(created.allowed, Vec::<String>::new());
        assert_eq!(created.blocked, Vec::<String>::new());
        assert_eq!(created.rooms, Vec::<String>::new());

        let reloaded = Config::load_or_init(dir.path()).unwrap();
        assert_eq!(created, reloaded);
    }

    #[test]
    fn the_device_key_is_created_once_and_private() {
        let dir = TempDir::new();
        std::fs::create_dir_all(dir.path()).unwrap();
        let created = load_or_create_key(dir.path()).unwrap();
        assert_eq!(load_or_create_key(dir.path()).unwrap(), created);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let metadata = std::fs::metadata(dir.path().join(KEY_FILE)).unwrap();
            assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
        }
    }

    /// Every yoink that starts for the first time at once ends up with the key that is on disk.
    #[test]
    fn first_starts_at_once_agree_on_the_device_key() {
        let dir = TempDir::new();
        std::fs::create_dir_all(dir.path()).unwrap();
        let keys: Vec<DeviceKey> = std::thread::scope(|scope| {
            let starts: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| load_or_create_key(dir.path()).unwrap()))
                .collect();
            let keys = starts.into_iter().map(|start| start.join().unwrap());
            keys.collect()
        });
        let stored = load_or_create_key(dir.path()).unwrap();
        assert!(keys.iter().all(|key| *key == stored));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn a_damaged_device_key_is_a_hard_error_and_left_untouched() {
        let dir = TempDir::new();
        std::fs::create_dir_all(dir.path()).unwrap();
        let path = dir.path().join(KEY_FILE);
        std::fs::write(&path, "short").unwrap();

        let err = load_or_create_key(dir.path()).unwrap_err();
        assert!(err.to_string().contains("damaged"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "short");
    }

    #[test]
    fn only_ids_a_device_can_prove_are_kept() {
        let key_id = DeviceKey::generate().unwrap().device_id();
        let mut ids = vec![uuid::Uuid::new_v4().to_string(), key_id.clone()];
        assert!(drop_unprovable_ids(&mut ids));
        assert_eq!(ids, [key_id]);
        assert!(!drop_unprovable_ids(&mut ids));
    }

    #[test]
    fn round_trip_preserves_all_fields() {
        let dir = TempDir::new();
        std::fs::create_dir_all(dir.path()).unwrap();
        let config = Config {
            name: Some("desk".into()),
            allowed: vec!["peer-a".into(), "peer-b".into()],
            blocked: vec!["peer-c".into()],
            rooms: vec!["attic".into(), "standup".into()],
        };
        config.save(dir.path()).unwrap();

        let reloaded = Config::load_or_init(dir.path()).unwrap();
        assert_eq!(config, reloaded);
        assert!(!dir.path().join(format!("{CONFIG_FILE}.tmp")).exists());
    }

    #[test]
    fn corrupt_config_is_a_hard_error_and_left_untouched() {
        let dir = TempDir::new();
        std::fs::create_dir_all(dir.path()).unwrap();
        let path = dir.path().join(CONFIG_FILE);
        std::fs::write(&path, "not = [valid").unwrap();

        let err = Config::load_or_init(dir.path()).unwrap_err();
        assert!(err.to_string().contains("corrupt"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "not = [valid");
    }

    #[test]
    fn missing_optional_fields_use_defaults() {
        let dir = TempDir::new();
        std::fs::create_dir_all(dir.path()).unwrap();
        // The id is what a config from before the device key also holds.
        std::fs::write(dir.path().join(CONFIG_FILE), "device_id = \"id-2\"\n").unwrap();

        let config = Config::load_or_init(dir.path()).unwrap();
        assert!(config.name.is_none());
        assert_eq!(config.allowed, Vec::<String>::new());
        assert_eq!(config.blocked, Vec::<String>::new());
        assert_eq!(
            config.rooms,
            Vec::<String>::new(),
            "a config from before the rooms feature loads with no rooms"
        );
    }

    #[test]
    fn sanitize_rooms_drops_dupes_and_junk() {
        let rooms: Vec<String> = ["standup", "My Room", "standup", "!!!", "attic"]
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            sanitize_rooms(&rooms),
            vec![
                "attic".to_string(),
                "my-room".to_string(),
                "standup".to_string()
            ]
        );
        assert_eq!(sanitize_rooms(&[]), Vec::<String>::new());
    }
}
