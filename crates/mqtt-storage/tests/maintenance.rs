use anyhow::{Context, Result};
use bytes::Bytes;
use mqtt_storage::{Batch, Store};
use std::time::Duration;

const MIB: usize = 1024 * 1024;

#[tokio::test]
async fn dense_session_bursts_wait_for_quiet_without_losing_updates() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut store, _) = Store::open(dir.path()).await?;
    // Repeated small updates, not a handful of large payloads. Keep the
    // total between the ordinary and high-turnover burst triggers.
    for round in 0..144 {
        let mut batch = Batch::default();
        for i in 0..256 {
            batch.session(&format!("reader{i}"), Some(vec![round; 240]));
        }
        store.commit(batch, 1).await?;
    }
    let bytes = store.stats().write_buffer_bytes;
    assert!((8 * MIB as u64..12 * MIB as u64).contains(&bytes));
    store
        .prepare_maintenance()
        .context("missing burst check")?
        .maintain()
        .await?;
    // Give a premature background flush time to show up in the counter.
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(store.stats().write_buffer_bytes, bytes);
    store
        .prepare_maintenance()
        .context("missing quiet check")?
        .maintain()
        .await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.stats().write_buffer_bytes != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    drop(store);
    let (_, snapshot) = Store::open(dir.path()).await?;
    assert_eq!(snapshot.sessions.len(), 256);
    assert!(snapshot.sessions.iter().all(|(_, v)| v == &[143; 240]));
    Ok(())
}

#[tokio::test]
async fn checkpoint_reclaims_largest_table_without_flushing_small_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut store, _) = Store::open(dir.path()).await?;
    let mut batch = Batch::default();
    batch.session("reader", Some(vec![3; MIB]));
    batch.new_payload("reader", 1, &Bytes::from(vec![7; 5 * MIB]));
    store.commit(batch, 42).await?;
    // The burst ended. One quiet checkpoint should release the message body
    // buffer without forcing out the smaller, still-active metadata table.
    assert!(store.prepare_maintenance().is_none());
    store
        .prepare_maintenance()
        .context("missing quiet flush")?
        .maintain()
        .await?;
    let remaining = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let bytes = store.stats().write_buffer_bytes;
            if bytes < 2 * MIB as u64 {
                return bytes;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(
        remaining >= MIB as u64,
        "small table also flushed ({remaining} bytes left)"
    );
    drop(store);
    let (_, recovered) = Store::open(dir.path()).await?;
    assert_eq!(recovered.sessions, [("reader".to_owned(), vec![3; MIB])]);
    assert_eq!(
        recovered.payloads[&("reader".to_owned(), 1)].as_ref(),
        vec![7; 5 * MIB]
    );
    Ok(())
}

#[tokio::test]
async fn a_reserved_checkpoint_cannot_queue_a_second_rotation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut store, _) = Store::open(dir.path()).await?;
    let mut batch = Batch::default();
    batch.session("reader", Some(vec![3; 5 * MIB]));
    store.commit(batch, 1).await?;
    let mut other = store.clone();
    assert!(store.prepare_maintenance().is_none());
    let pending = store.prepare_maintenance().context("missing checkpoint")?;
    assert!(other.prepare_maintenance().is_none());
    assert!(other.prepare_maintenance().is_none());
    drop(pending);
    other
        .prepare_maintenance()
        .context("slot should be reusable")?
        .maintain()
        .await
}

#[tokio::test]
#[ignore = "writes 72 MiB to exercise real Fjall journal rollover"]
async fn journal_rollover_drains_cold_alarms_and_messages_after_writes_stop() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut store, _) = Store::open(dir.path()).await?;
    let history = vec![9; 64 * 1024];
    store.alarm_archive().save(history.clone()).await?;
    let body = Bytes::from(vec![7; 128 * 1024]);
    // Keep each metadata entry below the journal compression threshold.
    // Six rounds cross Fjall's 64,000,000 byte rotation boundary.
    for round in 1..=6 {
        let mut batch = Batch::default();
        if round == 1 {
            batch.new_payload("reader0", 1, &body);
        }
        for i in 0..4096 {
            batch.session(&format!("reader{i}"), Some(vec![round; 3072]));
        }
        store.commit(batch, round.into()).await?;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(job) = store.prepare_maintenance() {
                    job.maintain().await?;
                }
                let remaining = store.stats().write_buffer_bytes;
                if (round < 6 && remaining < MIB as u64) || remaining == 0 {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await??;
        if round < 6 {
            assert!(store.stats().write_buffer_bytes >= 192 * 1024);
        }
    }
    drop(store);
    let (store, recovered) = Store::open(dir.path()).await?;
    assert_eq!(recovered.sessions.len(), 4096);
    assert!(
        recovered
            .sessions
            .iter()
            .all(|(_, v)| v.as_slice() == [6; 3072])
    );
    assert_eq!(recovered.payloads[&("reader0".to_owned(), 1)], body);
    assert_eq!(store.alarm_archive().load().await?, Some(history));
    Ok(())
}

#[tokio::test]
async fn a_recent_flush_is_not_an_idle_sample_during_a_burst() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut store, _) = Store::open(dir.path()).await?;
    let mut batch = Batch::default();
    batch.session("reader", Some(vec![1; 10 * MIB]));
    batch.new_payload("reader", 1, &Bytes::from(vec![2; 3 * MIB]));
    store.commit(batch, 1).await?;
    store
        .prepare_maintenance()
        .context("missing burst flush")?
        .maintain()
        .await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.stats().write_buffer_bytes > 4 * MIB as u64 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let mut more = Batch::default();
    more.session("writer", Some(vec![3; 2 * MIB]));
    store.commit(more, 2).await?;
    // Net bytes fell, even though two more MiB arrived. Leave this hot
    // buffer alone for one sample. With no more writes it must still drain.
    store
        .prepare_maintenance()
        .context("missing follow-up")?
        .maintain()
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(store.stats().write_buffer_bytes >= 5 * MIB as u64);
    store
        .prepare_maintenance()
        .context("missing idle flush")?
        .maintain()
        .await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.stats().write_buffer_bytes >= 4 * MIB as u64 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn small_hot_tables_share_a_bounded_burst_allowance() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut store, _) = Store::open(dir.path()).await?;
    let mut batch = Batch::default();
    batch.session("reader", Some(vec![1; 6 * MIB]));
    batch.new_payload("reader", 1, &Bytes::from(vec![2; 5 * MIB]));
    store.commit(batch, 1).await?;
    store
        .prepare_maintenance()
        .context("missing burst check")?
        .maintain()
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(store.stats().write_buffer_bytes >= 11 * MIB as u64);
    // Now the combined buffer is above 12 MiB, but no table is at 8 MiB.
    store.alarm_archive().save(vec![3; 2 * MIB]).await?;
    store
        .prepare_maintenance()
        .context("missing pressure flush")?
        .maintain()
        .await?;
    let left = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let bytes = store.stats().write_buffer_bytes;
            if bytes < 8 * MIB as u64 {
                return bytes;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(left >= 7 * MIB as u64);
    Ok(())
}
