use super::*;
use std::{future::Future, sync::Weak};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub(super) const PENDING_SEAL: u8 = 3;
const MAX_PENDING: usize = 8;

#[derive(Default)]
pub(super) struct SealQueue {
    enabled: AtomicBool,
    pending: Mutex<VecDeque<Uuid>>,
    changed: Arc<Notify>,
    offline_drain: Mutex<()>,
}

impl SealQueue {
    pub(super) fn enqueue_recovered(&self, id: Uuid) {
        self.pending.lock().push_back(id);
    }

    fn front(&self) -> Option<Uuid> {
        self.pending.lock().front().copied()
    }
}

impl Drop for SealQueue {
    fn drop(&mut self) {
        self.changed.notify_one();
    }
}

impl Store {
    /// Caller holds the publication writer lock and has committed the segment's
    /// final record. An unavailable queue leaves rotation on the synchronous path.
    pub(super) fn defer_seal(&self, writer: &mut Writer) -> Result<bool> {
        if !self.seals.enabled.load(Ordering::Acquire) {
            return Ok(false);
        }
        let mut pending = self.seals.pending.lock();
        if pending.len() >= MAX_PENDING {
            tracing::warn!(
                pending = pending.len(),
                "segment seal queue full; sealing inline"
            );
            return Ok(false);
        }
        let Some(active) = writer.active.as_ref() else {
            return Ok(false);
        };
        let id = active.meta.id;
        let _visible = self.visibility.write();
        // Use the published metadata so a deletion on another lane cannot
        // be overwritten with stale live-byte accounting.
        let mut meta = self.seal_metadata(id)?;
        ensure!(
            meta.state == 0 && meta.end == active.meta.end && meta.count == active.meta.count,
            "cannot retire a segment with uncommitted records"
        );
        meta.state = PENDING_SEAL;
        self.publish(&[Mutation::segment(&meta)])?;
        failpoint("pending_seal_after_handoff")?;
        writer.active.take();
        pending.push_back(id);
        self.seals.changed.notify_one();
        Ok(true)
    }

    fn seal_metadata(&self, id: Uuid) -> Result<Meta> {
        let value = self
            .segments
            .get(id.as_bytes())?
            .context("missing segment metadata")?;
        decode_meta(id, &value)
    }

    pub(crate) fn start_sealer(
        self: &Arc<Self>,
        stop: CancellationToken,
    ) -> impl Future<Output = ()> + use<> {
        let _drain = self.seals.offline_drain.lock();
        self.seals.enabled.store(true, Ordering::Release);
        run(Arc::downgrade(self), self.seals.changed.clone(), stop)
    }

    pub(super) fn finish_pending_seals_offline(&self) -> Result<()> {
        let _drain = self.seals.offline_drain.lock();
        if !self.seals.enabled.load(Ordering::Acquire) {
            while let Some(id) = self.seals.front() {
                self.finish_pending_seal(id, None)?;
            }
        }
        Ok(())
    }

    fn finish_pending_seal(&self, id: Uuid, stop: Option<&CancellationToken>) -> Result<()> {
        let mut meta = self.seal_metadata(id)?;
        ensure!(
            meta.state == PENDING_SEAL,
            "segment {id} is not pending a seal"
        );
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(segment_path(&self.root, &meta))?;
        let rate = stop.map_or(0, |_| {
            u64::from(self.config.segments.seal_max_mib_per_second) << 20
        });
        let started = Instant::now();
        let mut hashed = 0_u64;
        let Some(digest) = digest_prefix_controlled(&mut file, meta.end, |bytes| {
            hashed += bytes;
            if rate != 0 {
                let elapsed = Duration::from_secs_f64(hashed as f64 / rate as f64);
                std::thread::sleep(elapsed.saturating_sub(started.elapsed()));
            }
            !stop.is_some_and(CancellationToken::is_cancelled)
        })?
        else {
            return Ok(());
        };

        // An interrupted attempt may have left some or all of a footer.
        // Rewrite it from the committed boundary before publishing the seal.
        meta.sealed = now();
        file.set_len(meta.end)?;
        file.write_all(&footer(&meta, &digest))?;
        file.sync_all()?;
        failpoint("pending_seal_after_footer_sync")?;
        drop(file);

        let writer = self.writer.lock();
        ensure!(
            !writer.faulted && !self.publication_faulted(),
            "write coordinator faulted"
        );
        let _visible = self.visibility.write();
        let mut latest = self.seal_metadata(id)?;
        ensure!(
            latest.state == PENDING_SEAL && latest.end == meta.end && latest.count == meta.count,
            "pending seal metadata changed"
        );
        latest.state = 1;
        latest.sealed = meta.sealed;
        latest.digest = Some(digest);
        latest.physical = latest.end + SEGMENT_FOOTER;
        self.publish(&[Mutation::segment(&latest)])?;
        let finished = self.seals.pending.lock().pop_front();
        debug_assert_eq!(finished, Some(id));
        tracing::debug!(segment = %id, bytes = latest.end, "background segment seal completed");
        Ok(())
    }
}

async fn run(store: Weak<Store>, changed: Arc<Notify>, stop: CancellationToken) {
    while !stop.is_cancelled() {
        let Some(storage) = store.upgrade() else {
            break;
        };
        if let Some(id) = storage.seals.front() {
            let cancel = stop.clone();
            let result =
                tokio::task::spawn_blocking(move || storage.finish_pending_seal(id, Some(&cancel)))
                    .await;
            if let Err(error) = result.context("segment sealer stopped").and_then(|r| r) {
                tracing::error!(segment = %id, error = %error, "background segment seal failed");
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
            }
        } else {
            drop(storage);
            tokio::select! {
                _ = stop.cancelled() => break,
                _ = changed.notified() => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rotation_keeps_objects_readable_and_recovers_pending_seals() {
        for lanes in [1, 2] {
            let root = tempfile::tempdir().unwrap();
            let mut config = Config::default();
            config.storage.root = root.path().to_owned();
            config.writes.writer_lanes = lanes;
            config.resources.max_object_mib = 1;
            config.segments.max_size_bytes = (1 << 20) + 1024;
            config.segments.seal_max_mib_per_second = 0;
            let payloads: Vec<_> = (0..=u8::MAX)
                .map(|byte| Bytes::from(vec![byte; 768 << 10]))
                .filter(|payload| usize::from(blake3::hash(payload).as_bytes()[0]) % lanes == 0)
                .take(2)
                .collect();

            let store = Arc::new(Store::open(&config).unwrap());
            // Leave the worker unpolled to exercise reads and writes while a
            // previous segment is still pending, without racing a timer.
            let worker = store.start_sealer(CancellationToken::new());
            let hashes: Vec<_> = payloads
                .iter()
                .map(|payload| store.put_many(std::slice::from_ref(payload)).unwrap()[0].hash)
                .collect();
            assert_eq!(store.status().unwrap().pending_seals, 1);
            assert_eq!(store.status().unwrap().active_segments.len(), 1);
            assert_eq!(store.get(&hashes[0]).unwrap().unwrap(), payloads[0]);
            store.delete(&hashes[0]).unwrap();
            drop(worker);
            drop(store);

            let store = Arc::new(Store::open(&config).unwrap());
            let id = store.seals.front().unwrap();
            assert_eq!(store.seal_metadata(id).unwrap().live, 0);
            let stop = CancellationToken::new();
            let worker = tokio::spawn(store.start_sealer(stop.clone()));
            tokio::time::timeout(Duration::from_secs(5), async {
                while store.status().unwrap().pending_seals != 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            stop.cancel();
            worker.await.unwrap();
            assert_eq!(store.seal_metadata(id).unwrap().state, 1);
            assert_eq!(store.seal_metadata(id).unwrap().live, 0);
            assert!(store.get(&hashes[0]).unwrap().is_none());
            assert_eq!(store.get(&hashes[1]).unwrap().unwrap(), payloads[1]);
        }
    }
}
