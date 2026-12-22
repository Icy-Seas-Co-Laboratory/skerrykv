use super::{Config, Store};
use anyhow::Result;

/// A write was rejected before touching storage because it would cross the configured free-space reserve.
#[derive(Debug, thiserror::Error)]
#[error("insufficient free disk space for write")]
pub struct StorageFull;

pub(super) fn index_required_free(config: &Config, additional: u64) -> u64 {
    (config.storage.index_min_free_mib + 1)
        .saturating_mul(1024 * 1024)
        .saturating_add(additional)
}

pub(super) fn ensure_external_index_space(config: &Config, additional: u64) -> Result<()> {
    if let Some(root) = &config.storage.index_root {
        let required = index_required_free(config, additional);
        if fs2::available_space(root)? < required {
            return Err(anyhow::Error::from(StorageFull)
                .context("insufficient free space on the index drive"));
        }
    }
    Ok(())
}

impl Store {
    /// Ensure a write can proceed while preserving the larger configured store/stream reserve.
    pub fn ensure_write_space(&self, additional: u64) -> Result<()> {
        const METADATA_RESERVE: u64 = 1024 * 1024;
        let reserve_mib = self
            .config
            .storage
            .min_free_mib
            .max(self.config.streaming.min_free_mib as u64);
        let required = reserve_mib
            .saturating_mul(1024 * 1024)
            .saturating_add(METADATA_RESERVE)
            .saturating_add(additional);
        let available = fs2::available_space(&self.root)?;
        if available < required {
            return Err(StorageFull.into());
        }
        ensure_external_index_space(&self.config, 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::Config, engine::PutResult};
    use bytes::Bytes;
    use std::sync::Arc;

    #[test]
    fn rejected_space_check_leaves_store_writable_and_data_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.storage.root = dir.path().into();
        config.storage.min_free_mib = 0;
        config.streaming.min_free_mib = 0;
        let store = Arc::new(Store::open(&config).unwrap());
        let before = store.status().unwrap();

        let error = store.ensure_write_space(u64::MAX).unwrap_err();
        assert!(error.downcast_ref::<StorageFull>().is_some());
        let after = store.status().unwrap();
        assert_eq!(before.physical_bytes, after.physical_bytes);

        let payload = Bytes::from_static(b"writer remains healthy");
        let first = store.put_many(std::slice::from_ref(&payload)).unwrap();
        let second: Vec<PutResult> = store.put_many(std::slice::from_ref(&payload)).unwrap();
        assert!(!first[0].duplicate);
        assert!(second[0].duplicate);
        assert_eq!(store.get(&first[0].hash).unwrap(), Some(payload.to_vec()));
    }

    #[test]
    fn external_index_reserve_blocks_writes_before_archive_publication() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.storage.root = dir.path().join("archive");
        let index = dir.path().join("fast-index");
        std::fs::create_dir(&index).unwrap();
        config.storage.index_root = Some(index);
        config.storage.index_min_free_mib = 0;
        let store = Store::open(&config).unwrap();
        let before = store.status().unwrap();
        drop(store);

        // Opening a healthy generation remains possible when the reserve is high.
        config.storage.index_min_free_mib = 65_536;
        let store = Store::open(&config).unwrap();
        let error = super::ensure_external_index_space(&config, u64::MAX).unwrap_err();
        assert!(error.is::<StorageFull>());
        if super::ensure_external_index_space(&config, 0).is_err() {
            assert!(
                store
                    .put_many(&[Bytes::from_static(b"rejected")])
                    .unwrap_err()
                    .is::<StorageFull>()
            );
            assert_eq!(
                store.status().unwrap().physical_bytes,
                before.physical_bytes
            );
        }
    }
}
