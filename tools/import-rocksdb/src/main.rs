//! Offline migration from the previous MoteMQ RocksDB format.
use anyhow::{Context, Result, ensure};
use mqtt_storage::Snapshot;
use rocksdb::{DB, DBRecoveryMode, IteratorMode, Options};
use std::{
    fs::File,
    path::{Path, PathBuf},
};

fn read_snapshot(source: &Path) -> Result<Snapshot> {
    let mut options = Options::default();
    options.set_paranoid_checks(true);
    options.set_track_and_verify_wals_in_manifest(true);
    options.set_wal_recovery_mode(DBRecoveryMode::AbsoluteConsistency);
    let db = DB::open_for_read_only(&options, source, false)
        .with_context(|| format!("open {} read-only", source.display()))?;
    ensure!(
        db.get(b"version")?.as_deref() == Some(b"motemq/sessions/1"),
        "missing or unsupported MQTT RocksDB version"
    );
    let mut snapshot = Snapshot::default();
    for entry in db.iterator(IteratorMode::Start) {
        let (key, value) = entry?;
        match &key[..] {
            b"version" => continue,
            b"clock" => {
                snapshot.last_active_ms = Some(u64::from_be_bytes((&value[..]).try_into()?));
            }
            [b'S', id @ ..] => {
                snapshot
                    .sessions
                    .push((std::str::from_utf8(id)?.to_owned(), value.into_vec()));
            }
            [b'P', a, b, c, d, id @ ..] => {
                let packet = u32::from_be_bytes([*a, *b, *c, *d]);
                let id = std::str::from_utf8(id)?.to_owned();
                snapshot
                    .payloads
                    .insert((id, packet), value.into_vec().into());
            }
            _ => anyhow::bail!("unknown MQTT RocksDB record"),
        }
    }
    Ok(snapshot)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let root = std::env::var_os("MOTEMQ_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| ".local/broker".into());
    let source = root.join("sessions.rocksdb");
    // A read-only RocksDB handle alone permits a concurrent writer. Keep the
    // same type of file lock as the legacy broker until publication completes.
    let lock = File::open(source.join("LOCK")).context("open legacy RocksDB LOCK file")?;
    #[cfg(unix)]
    rustix::fs::fcntl_lock(&lock, rustix::fs::FlockOperation::NonBlockingLockShared)
        .context("cannot lock source; stop the previous broker before migration")?;
    #[cfg(not(unix))]
    lock.try_lock_shared()
        .context("cannot lock source; stop the previous broker before migration")?;
    let snapshot = read_snapshot(&source)?;
    let count = snapshot.sessions.len();
    mqtt_router::import_rocksdb_snapshot(&root, snapshot).await?;
    println!("Imported {count} MQTT sessions into Fjall. RocksDB source unchanged.");
    Ok(())
}
