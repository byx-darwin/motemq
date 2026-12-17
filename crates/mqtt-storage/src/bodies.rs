//! Keep the original packet + client key for small or single-copy bodies.
//! For a large fan-out, each session has a B + packet + client reference.
//! Packet zero is reserved in messages for the shared bytes. Older brokers
//! reject unknown session keys until every shared reference has drained.
use super::{Snapshot, Store};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use fjall::{Keyspace, OwnedWriteBatch};
use std::collections::HashMap;

const SHARE_FROM: usize = 128;
pub(super) type Changes = HashMap<Vec<u8>, PayloadChange>;

pub(super) struct PayloadChange {
    pub replaces: bool,
    pub value: Option<Bytes>,
}

#[derive(Default)]
pub(super) struct Index {
    last: u64,
    references: HashMap<Vec<u8>, u64>,
    counts: HashMap<u64, usize>,
}

fn body_key(number: u64) -> [u8; 12] {
    let mut key = [0; 12];
    key[4..].copy_from_slice(&number.to_be_bytes());
    key
}

fn destination(key: &[u8]) -> Result<(String, u32)> {
    let (packet, id) = key
        .split_at_checked(4)
        .context("invalid MQTT message key")?;
    let packet = u32::from_be_bytes(packet.try_into()?);
    ensure!((1..=65535).contains(&packet), "invalid MQTT packet number");
    Ok((std::str::from_utf8(id)?.to_owned(), packet))
}

impl Index {
    pub fn reference(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let number = u64::from_be_bytes(value.try_into()?);
        ensure!(number != 0, "invalid MQTT body reference");
        self.last = self.last.max(number);
        self.references.insert(key.to_vec(), number);
        *self.counts.entry(number).or_default() += 1;
        Ok(())
    }

    pub fn restore(&self, messages: &Keyspace, snapshot: &mut Snapshot) -> Result<()> {
        let mut bodies = HashMap::new();
        for entry in messages.iter() {
            let (key, value) = entry.into_inner()?;
            if let Some(suffix) = key.strip_prefix(&[0; 4]) {
                let number = u64::from_be_bytes(suffix.try_into()?);
                ensure!(
                    self.counts.contains_key(&number),
                    "orphaned MQTT shared body"
                );
                bodies.insert(number, Bytes::from(value.to_vec()));
            } else {
                snapshot
                    .payloads
                    .insert(destination(&key)?, Bytes::from(value.to_vec()));
            }
        }
        for (key, number) in &self.references {
            let body = bodies.get(number).context("missing MQTT shared body")?;
            ensure!(
                snapshot
                    .payloads
                    .insert(destination(key)?, body.clone())
                    .is_none(),
                "duplicate MQTT payload"
            );
        }
        Ok(())
    }

    pub fn commit(
        &mut self,
        store: &Store,
        mut batch: OwnedWriteBatch,
        changes: Changes,
    ) -> Result<()> {
        // Bytes clones share immutable storage. Group only slices that are
        // simultaneously live in this batch, never persist a memory address.
        let identity = |data: &Bytes| (data.as_ptr(), data.len());
        let mut groups = HashMap::new();
        let mut last = self.last;
        for data in changes
            .values()
            .filter_map(|change| change.value.as_ref())
            .filter(|b| b.len() >= SHARE_FROM)
        {
            use std::collections::hash_map::Entry;
            match groups.entry(identity(data)) {
                Entry::Vacant(slot) => {
                    slot.insert(None);
                }
                Entry::Occupied(mut slot) if slot.get().is_none() => {
                    last = last.checked_add(1).context("MQTT body number exhausted")?;
                    batch.insert(&store.messages, body_key(last), data.as_ref());
                    slot.insert(Some(last));
                }
                _ => (),
            }
        }

        // Packet reuse can replace one kind with the other in the same write.
        // Compute the delta without changing the live index until SyncAll succeeds.
        let mut remaining = HashMap::new();
        let mut updates = Vec::new();
        for (key, PayloadChange { replaces, value }) in changes {
            let old = self.references.get(&key).copied();
            if let Some(number) = old {
                let count = remaining.entry(number).or_insert(self.counts[&number]);
                *count -= 1;
                if *count == 0 {
                    batch.remove(&store.messages, body_key(number));
                }
            }
            let shared = value
                .as_ref()
                .and_then(|data| groups.get(&identity(data)).copied().flatten());
            if let Some(number) = shared {
                batch.insert(
                    &store.sessions,
                    [b"B", key.as_slice()].concat(),
                    number.to_be_bytes(),
                );
                // Only an existing, private copy needs a tombstone. A new
                // packet has never occupied this key in the messages space.
                if replaces && old.is_none() {
                    batch.remove(&store.messages, key.as_slice());
                }
            } else {
                if old.is_some() {
                    batch.remove(&store.sessions, [b"B", key.as_slice()].concat());
                }
                if let Some(data) = value {
                    batch.insert(&store.messages, key.as_slice(), data.as_ref());
                } else if old.is_none() {
                    batch.remove(&store.messages, key.as_slice());
                }
            }
            if shared.is_some() || old.is_some() {
                updates.push((key, shared));
            }
        }
        batch.commit().context("sync MQTT Fjall batch")?;
        self.last = last;
        for (number, count) in remaining {
            if count == 0 {
                self.counts.remove(&number);
            } else {
                self.counts.insert(number, count);
            }
        }
        for (key, shared) in updates {
            if let Some(number) = shared {
                self.references.insert(key, number);
                *self.counts.entry(number).or_default() += 1;
            } else {
                self.references.remove(&key);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Batch;

    #[test]
    fn medium_broadcast_keeps_one_body_until_the_last_ack() -> Result<()> {
        let root = tempfile::tempdir()?;
        let store = Store::connect(root.path(), true)?;
        let mut batch = Batch::default();
        let body = Bytes::from(vec![7; 128]);
        for i in 0..8 {
            batch.new_payload(&format!("reader{i}"), 1, &body);
        }
        // Identical content from an independent publication stays private.
        batch.new_payload("other", 1, &Bytes::from(vec![7; 128]));
        store.write(batch, 1)?;
        assert_eq!(store.messages.len()?, 2);
        assert_eq!(store.sessions.prefix(b"B").count(), 8);
        let mut acks = Batch::default();
        for i in 0..7 {
            acks.payload(&format!("reader{i}"), 1, None);
        }
        store.write(acks, 2)?;
        assert_eq!(store.messages.len()?, 2);
        assert_eq!(store.sessions.prefix(b"B").count(), 1);
        let mut last = Batch::default();
        last.payload("reader7", 1, None);
        store.write(last, 3)?;
        assert_eq!(store.messages.len()?, 1);
        assert_eq!(store.sessions.prefix(b"B").count(), 0);
        Ok(())
    }
}
