//! The broker owns one Fjall database. Disk I/O stays off the async executor.
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use fjall::{AbstractTree, Database, Keyspace, KeyspaceCreateOptions, PersistMode};
use std::{collections::HashMap, fs, path::Path, sync::Mutex};
use tokio::task::spawn_blocking;

mod bodies;

const DATABASE: &str = "sessions.fjall";
const VERSION: &[u8] = b"motemq/sessions/1";
const AUTH_VERSION: &[u8] = b"motemq/sessions/2";
const SESSIONS: &str = "sessions";
const MESSAGES: &str = "messages";
// Bits exist only in memory. Keep the individual on-disk keys so an older
// broker still rejects sessions whose format it cannot interpret.
const PAYLOAD_FORMAT: u8 = 1 << 0;
const REQUEST_RESPONSE: u8 = 1 << 1;
const USER_PROPERTIES: u8 = 1 << 2;
const SUBSCRIPTION_IDS: u8 = 1 << 3;
const SHARED: u8 = 1 << 4;
const QOS2: u8 = 1 << 5;
const MESSAGE_FEATURES: u8 = 1 << 6;
const FEATURE_KEYS: &[(&[u8], u8)] = &[
    (b"payload-format", PAYLOAD_FORMAT),
    (b"request-response", REQUEST_RESPONSE),
    (b"user-properties", USER_PROPERTIES),
    (b"subscription-ids", SUBSCRIPTION_IDS),
    (b"shared", SHARED),
    (b"qos2", QOS2),
    (b"message-features", MESSAGE_FEATURES),
];

// Combined active and sealed memtables. This is a maintenance trigger, not
// an admission limit: one atomic publication may be larger than this.
const FLUSH_THRESHOLD: u64 = 4 * 1024 * 1024;
const BURST_GROWTH: u64 = 256 * 1024;
const BURST_FLUSH_THRESHOLD: u64 = 8 * 1024 * 1024;
// Allow smaller tables to stay active during a burst, but bound their
// combined allowance to one extra quiet buffer.
const BURST_TOTAL: u64 = BURST_FLUSH_THRESHOLD + FLUSH_THRESHOLD;
// Small session updates and packet tombstones can fill a table with tens
// of thousands of versions. Amortize table registration during that burst.
const DENSE_ENTRIES: usize = 32 * 1024;

fn burst_needs_rotation(entries: usize, size: u64, total: u64) -> bool {
    let scale = if entries >= DENSE_ENTRIES { 2 } else { 1 };
    size >= scale * BURST_FLUSH_THRESHOLD || total >= scale * BURST_TOTAL
}

#[derive(Clone)]
pub struct Store {
    db: Database,
    sessions: Keyspace,
    messages: Keyspace,
    bodies: std::sync::Arc<Mutex<bodies::Index>>,
    last_checkpoint_bytes: u64,
    // Shared across Store clones. Some(id) requests a follow-up after
    // rotation, even when the remaining buffer is below the trigger.
    rotation: std::sync::Arc<tokio::sync::Mutex<Option<u64>>>,
    commits: u64,
    persisted_features: u8,
}

#[derive(Clone, Copy)]
pub struct Stats {
    pub commits: u64,
    pub write_buffer_bytes: u64,
    pub cache_bytes: u64,
}

#[derive(Default)]
pub struct Snapshot {
    pub auth: Option<Vec<u8>>,
    pub rules: Option<Vec<u8>>,
    pub webhooks: Vec<(String, Vec<u8>)>,
    pub retained: Vec<(String, Vec<u8>)>,
    pub wills: Vec<(String, Vec<u8>)>,
    pub last_active_ms: Option<u64>,
    pub sessions: Vec<(String, Vec<u8>)>,
    pub payloads: HashMap<(String, u32), Bytes>,
}

struct Change {
    key: Vec<u8>,
    value: Option<Vec<u8>>,
}

/// Metadata preserves delivery order across packet number wraparound. A body
/// can be empty, so only None represents a deletion.
#[derive(Default)]
pub struct Batch {
    features: u8,
    sessions: Vec<Change>,
    messages: bodies::Changes,
}

impl Batch {
    pub fn is_empty(&self) -> bool {
        self.features == 0 && self.sessions.is_empty() && self.messages.is_empty()
    }

    // Sticky feature markers make older brokers reject incompatible sessions.
    pub fn payload_format(&mut self) {
        self.features |= PAYLOAD_FORMAT;
    }

    pub fn request_response(&mut self) {
        self.features |= REQUEST_RESPONSE;
    }

    pub fn user_properties(&mut self) {
        self.features |= USER_PROPERTIES;
    }

    pub fn subscription_identifiers(&mut self) {
        self.features |= SUBSCRIPTION_IDS;
    }

    pub fn shared_features(&mut self) {
        self.features |= SHARED;
    }

    pub fn qos2_features(&mut self) {
        self.features |= QOS2;
    }

    // An old broker must not silently discard new delivery / subscription flags.
    pub fn message_features(&mut self) {
        self.features |= MESSAGE_FEATURES;
    }

    pub fn retained(&mut self, topic: &str, data: Option<Vec<u8>>) {
        if data.is_some() {
            self.message_features();
        }
        self.sessions.push(Change {
            key: [b"R", topic.as_bytes()].concat(),
            value: data,
        });
    }

    pub fn will(&mut self, id: &str, data: Option<Vec<u8>>) {
        if data.is_some() {
            self.message_features();
        }
        self.sessions.push(Change {
            key: [b"W", id.as_bytes()].concat(),
            value: data,
        });
    }

    /// Once a policy exists, old single-user brokers must refuse this store.
    pub fn auth(&mut self, data: Vec<u8>) {
        self.sessions.push(Change {
            key: b"version".to_vec(),
            value: Some(AUTH_VERSION.to_vec()),
        });
        self.sessions.push(Change {
            key: b"auth".to_vec(),
            value: Some(data),
        });
    }

    pub fn webhook(&mut self, id: &str, value: Option<Vec<u8>>) {
        self.sessions.push(Change {
            key: [b"H", id.as_bytes()].concat(),
            value,
        });
    }

    pub fn rules(&mut self, bytes: Option<Vec<u8>>) {
        self.sessions.push(Change {
            key: b"rules-v1".to_vec(),
            value: bytes,
        });
    }

    pub fn session(&mut self, id: &str, metadata: Option<Vec<u8>>) {
        self.sessions.push(Change {
            key: [b"S", id.as_bytes()].concat(),
            value: metadata,
        });
    }

    pub fn payload(&mut self, id: &str, packet: u32, data: Option<&Bytes>) {
        self.stage_payload(id, packet, data, true);
    }

    /// Only for a packet ID absent from the previous durable queue.
    pub fn new_payload(&mut self, id: &str, packet: u32, data: &Bytes) {
        self.stage_payload(id, packet, Some(data), false);
    }

    fn stage_payload(&mut self, id: &str, packet: u32, data: Option<&Bytes>, replaces: bool) {
        let key = [packet.to_be_bytes().as_slice(), id.as_bytes()].concat();
        // The first edit describes what was on disk. A later enqueue can
        // reuse an ID removed in this same batch.
        self.messages
            .entry(key)
            .or_insert(bodies::PayloadChange {
                replaces,
                value: None,
            })
            .value = data.cloned();
    }
}

impl Store {
    fn connect(path: &Path, create: bool) -> Result<Self> {
        // Fjall's open creates a database when its version marker is missing.
        // Never do that inside a published directory, even when it looks empty.
        if !create {
            ensure!(
                path.join("version").is_file(),
                "missing Fjall version marker"
            );
        }
        // A flush takes the journal lock for SyncAll and then schedules
        // compaction work. Serialize background work on this local store;
        // foreground SyncAll still runs on the caller's blocking thread.
        let db = Database::builder(path).worker_threads(1).open()?;
        ensure!(
            create || (db.keyspace_exists(SESSIONS) && db.keyspace_exists(MESSAGES)),
            "missing MQTT keyspace"
        );
        let sessions = db.keyspace(SESSIONS, KeyspaceCreateOptions::default)?;
        let messages = db.keyspace(MESSAGES, KeyspaceCreateOptions::default)?;
        Ok(Self {
            db,
            sessions,
            messages,
            bodies: Default::default(),
            last_checkpoint_bytes: 0,
            rotation: Default::default(),
            commits: 0,
            persisted_features: 0,
        })
    }

    // Fjall's in-memory counters avoid filesystem I/O under the router lock.
    pub fn stats(&self) -> Stats {
        Stats {
            commits: self.commits,
            write_buffer_bytes: self.db.write_buffer_size(),
            cache_bytes: self.db.cache_size(),
        }
    }

    /// Only sample in-memory counters and reserve the maintenance slot under
    /// the router lock. Journal inspection can block behind a disk operation.
    pub fn prepare_maintenance(&mut self) -> Option<Maintenance> {
        let bytes = self.db.write_buffer_size();
        let growth = bytes.saturating_sub(self.last_checkpoint_bytes);
        self.last_checkpoint_bytes = bytes;
        let last = self.rotation.clone().try_lock_owned().ok()?;
        // A completed flush subtracts a whole table from this sample.
        // Judge idleness only after the next unambiguous interval.
        let threshold = if growth >= BURST_GROWTH || last.is_some() {
            BURST_FLUSH_THRESHOLD
        } else {
            FLUSH_THRESHOLD
        };
        (bytes >= threshold || last.is_some()).then(|| Maintenance {
            db: self.db.clone(),
            last,
            threshold,
        })
    }

    fn write(&self, changes: Batch, now_ms: u64) -> Result<()> {
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(&self.sessions, "clock", now_ms.to_be_bytes());
        let missing = changes.features & !self.persisted_features;
        for &(key, bit) in FEATURE_KEYS {
            if missing & bit != 0 {
                batch.insert(&self.sessions, key, [1u8]);
            }
        }
        for Change { key, value } in changes.sessions {
            if let Some(value) = value {
                batch.insert(&self.sessions, key, value);
            } else {
                batch.remove(&self.sessions, key);
            }
        }
        self.bodies
            .lock()
            .map_err(|_| anyhow::anyhow!("MQTT body index unavailable"))?
            .commit(self, batch, changes.messages)
    }

    fn load(&mut self) -> Result<Snapshot> {
        let version = self.sessions.get("version")?;
        ensure!(
            matches!(version.as_deref(), Some(VERSION | AUTH_VERSION)),
            "missing or unsupported MQTT Fjall version"
        );
        let mut snapshot = Snapshot::default();
        let mut bodies = bodies::Index::default();
        for entry in self.sessions.iter() {
            let (key, value) = entry.into_inner()?;
            if value[..] == [1]
                && let Some(&(_, bit)) = FEATURE_KEYS.iter().find(|(name, _)| *name == &key[..])
            {
                self.persisted_features |= bit;
                continue;
            }
            match &key[..] {
                b"version" => continue,
                [b'B', key @ ..] => bodies.reference(key, &value)?,
                [b'W', id @ ..] => {
                    snapshot
                        .wills
                        .push((std::str::from_utf8(id)?.to_owned(), value.to_vec()));
                }
                [b'R', topic @ ..] => {
                    snapshot
                        .retained
                        .push((std::str::from_utf8(topic)?.to_owned(), value.to_vec()));
                }
                b"auth" => snapshot.auth = Some(value.to_vec()),
                b"rules-v1" => snapshot.rules = Some(value.to_vec()),
                [b'H', id @ ..] => snapshot
                    .webhooks
                    .push((std::str::from_utf8(id)?.to_owned(), value.to_vec())),
                b"clock" => {
                    snapshot.last_active_ms = Some(u64::from_be_bytes((&value[..]).try_into()?));
                }
                [b'S', id @ ..] => {
                    snapshot
                        .sessions
                        .push((std::str::from_utf8(id)?.to_owned(), value.to_vec()));
                }
                _ => anyhow::bail!("unknown MQTT session record"),
            }
        }
        ensure!(
            snapshot.auth.is_some() == (version.as_deref() == Some(AUTH_VERSION)),
            "missing or unexpected MQTT policy"
        );
        ensure!(
            snapshot.last_active_ms.is_some(),
            "missing MQTT broker clock"
        );
        bodies.restore(&self.messages, &mut snapshot)?;
        self.bodies = std::sync::Arc::new(Mutex::new(bodies));
        Ok(snapshot)
    }

    // Build on the same filesystem and publish only a fully committed database.
    // A failed import or interrupted first start must never expose a partial store.
    fn create(root: &Path, mut initial: Batch, now_ms: u64) -> Result<()> {
        let path = root.join(DATABASE);
        ensure!(
            !path.try_exists()?,
            "refusing to overwrite existing MQTT Fjall database"
        );
        let mut dir = fs::DirBuilder::new();
        let mut staging = tempfile::Builder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
            dir.mode(0o700);
            staging.permissions(fs::Permissions::from_mode(0o700));
        }
        dir.recursive(true).create(root)?;
        let temp = staging.prefix(".fjall-import-").tempdir_in(root)?;
        initial.sessions.push(Change {
            key: b"version".to_vec(),
            value: Some(VERSION.to_vec()),
        });
        Self::connect(temp.path(), true)?.write(initial, now_ms)?;
        fs::rename(temp.path(), &path).context("publish MQTT Fjall database")?;
        #[cfg(unix)]
        fs::File::open(root)?.sync_all()?;
        Ok(())
    }

    pub async fn open(root: &Path) -> Result<(Self, Snapshot)> {
        let root = root.to_owned();
        spawn_blocking(move || {
            let path = root.join(DATABASE);
            if !path.try_exists()? {
                ensure!(
                    !root.join("sessions.rocksdb").try_exists()?,
                    "existing RocksDB sessions detected; stop the previous broker and run 'make migrate-rocksdb'"
                );
                ensure!(
                    !root.join("sessions.sqlite3").try_exists()?,
                    "existing SQLite sessions detected; stop the previous broker and run 'make migrate-sqlite'"
                );
                Self::create(&root, Batch::default(), 0)?;
            }
            let mut store = Self::connect(&path, false)
                .with_context(|| format!("open MQTT Fjall at {}", path.display()))?;
            let snapshot = store.load()?;
            Ok((store, snapshot))
        })
        .await?
    }

    pub async fn initialize(root: &Path, initial: Batch, now_ms: u64) -> Result<()> {
        let root = root.to_owned();
        spawn_blocking(move || Self::create(&root, initial, now_ms)).await?
    }

    pub async fn commit(&mut self, batch: Batch, now_ms: u64) -> Result<()> {
        let store = self.clone();
        let features = batch.features;
        spawn_blocking(move || store.write(batch, now_ms)).await??;
        // Never suppress a retry after a failed write.
        self.persisted_features |= features;
        self.commits += 1;
        Ok(())
    }
}

/// Optional operator history. Never change the session clock or MQTT format flags.
pub struct AlarmArchive(Database);

impl Store {
    pub fn alarm_archive(&self) -> AlarmArchive {
        AlarmArchive(self.db.clone())
    }
}

impl AlarmArchive {
    const SPACE: &str = "alarms";
    const KEY: &str = "history-v1";

    pub async fn load(&self) -> Result<Option<Vec<u8>>> {
        let db = self.0.clone();
        spawn_blocking(move || {
            if !db.keyspace_exists(Self::SPACE) {
                return Ok(None);
            }
            let space = db.keyspace(Self::SPACE, KeyspaceCreateOptions::default)?;
            Ok(space.get(Self::KEY)?.map(|bytes| bytes.to_vec()))
        })
        .await?
    }

    pub async fn save(&self, data: Vec<u8>) -> Result<()> {
        let db = self.0.clone();
        spawn_blocking(move || {
            let space = db.keyspace(Self::SPACE, KeyspaceCreateOptions::default)?;
            let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
            batch.insert(&space, Self::KEY, data);
            batch.commit().context("sync MQTT alarm history")
        })
        .await?
    }
}

/// A single checkpoint's work, reserved across the blocking task.
pub struct Maintenance {
    db: Database,
    last: tokio::sync::OwnedMutexGuard<Option<u64>>,
    threshold: u64,
}

impl Maintenance {
    pub async fn maintain(self) -> Result<()> {
        spawn_blocking(move || self.rotate_one()).await?
    }

    fn rotate_one(mut self) -> Result<()> {
        let spaces = self
            .db
            .list_keyspace_names()
            .into_iter()
            .map(|name| self.db.keyspace(&name, KeyspaceCreateOptions::default))
            .collect::<fjall::Result<Vec<_>>>()?;
        if spaces.iter().any(|s| s.sealed_memtable_count() > 0) {
            return Ok(());
        }

        // A flush can seal the shared journal. Even a tiny alarm or session
        // table may then pin that file. Recheck after the flush and visit
        // nonempty keyspaces in ID order until Fjall releases the old log.
        let sealed = self.db.journal_count() > 1;
        let active = spaces.iter().filter_map(|space| {
            let table = space.tree.active_memtable();
            (!table.is_empty()).then(|| (space, table.size(), table.len()))
        });
        let next = if sealed {
            active.min_by_key(|(s, _, _)| (self.last.is_some_and(|id| s.id() <= id), s.id()))
        } else {
            // Fjall 3.1.13 debits the global counter after tree.flush()
            // removes the sealed table. Only active bytes can justify
            // rotating another table during that gap.
            let mut total = 0;
            let largest = active
                .inspect(|(_, size, _)| total += size)
                .max_by_key(|(_, size, _)| *size);
            largest.filter(|(_, size, entries)| {
                total >= self.threshold
                    && (self.threshold == FLUSH_THRESHOLD
                        || burst_needs_rotation(*entries, *size, total))
            })
        };
        if let Some((space, _, _)) = next {
            space
                .rotate_memtable()
                .context("rotate MQTT Fjall memtable")?;
            *self.last = Some(space.id());
        } else {
            *self.last = None;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dense_bursts_still_rotate_on_either_pressure_limit() {
        const MIB: u64 = 1024 * 1024;
        assert!(burst_needs_rotation(DENSE_ENTRIES - 1, 8 * MIB, 9 * MIB));
        assert!(burst_needs_rotation(DENSE_ENTRIES - 1, 7 * MIB, 12 * MIB));
        assert!(!burst_needs_rotation(
            DENSE_ENTRIES,
            16 * MIB - 1,
            24 * MIB - 1
        ));
        assert!(burst_needs_rotation(DENSE_ENTRIES, 16 * MIB, 17 * MIB));
        assert!(burst_needs_rotation(DENSE_ENTRIES, 13 * MIB, 24 * MIB));
    }
}
