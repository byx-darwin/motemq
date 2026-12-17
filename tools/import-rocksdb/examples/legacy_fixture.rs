//! Build the split-key v1 fixture for tests/upgrade_rocksdb.py in a new directory.
use anyhow::{Context, Result};
use rocksdb::{DB, Options, WriteBatch, WriteOptions};

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().context("expected a new test directory")?;
    std::fs::create_dir(&path)?;
    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.set_track_and_verify_wals_in_manifest(true);
    let db = DB::open(&opts, path)?;
    let mut batch = WriteBatch::default();
    batch.put(b"version", b"motemq/sessions/1");
    batch.put(b"clock", 1_797_316_978_089_u64.to_be_bytes());
    // Persistent subscription to local/data. Packet 1 has been sent, 2 has not.
    batch.put(b"Slegacy", b"\x0a\x10\x0a\x0alocal/data\x12\x02\x08\x01\x10\xff\xff\xff\xff\x0f\x22\x10\x0a\x0alocal/data\x18\x01\x20\x01\x22\x0e\x0a\x0alocal/data\x18\x02\x28\x02");
    batch.put(b"P\0\0\0\x01legacy", b"prior");
    if args.next().is_none() {
        batch.put(b"P\0\0\0\x02legacy", b"");
    }
    let mut sync = WriteOptions::default();
    sync.set_sync(true);
    db.write_opt(batch, &sync)?;
    Ok(())
}
