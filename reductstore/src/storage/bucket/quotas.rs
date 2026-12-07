// Copyright 2021-2026 ReductSoftware UG
// Licensed under the Apache License, Version 2.0

use crate::storage::bucket::Bucket;
use log::debug;
use reduct_base::error::{ErrorCode, ReductError};
use reduct_base::msg::bucket_api::QuotaType;
use reduct_base::{bad_request, internal_server_error};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::sync::Arc;

impl Bucket {
    /// Ensure the filesystem that holds the data folder has enough free space to
    /// store an incoming record of `content_size` bytes.
    ///
    /// This complements the configured quota: even when the bucket is within its
    /// quota, the write is rejected early if the underlying filesystem cannot fit
    /// the record. The check runs before any data is written.
    pub(super) async fn check_free_disk_space(&self, content_size: u64) -> Result<(), ReductError> {
        let path = self.path.clone();
        let free_space_fn = self.free_space_fn.clone();

        // `available_space` may perform a blocking syscall, so keep it off the async reactor.
        let available = tokio::task::spawn_blocking(move || free_space_fn(&path))
            .await
            .map_err(|e| internal_server_error!("Failed to query free disk space: {}", e))?
            .map_err(|e| {
                internal_server_error!("Failed to query free disk space for the data folder: {}", e)
            })?;

        if content_size > available {
            return Err(ReductError::new(
                ErrorCode::InsufficientStorage,
                &format!(
                    "Not enough free disk space in the data folder to write a record of {} bytes: only {} bytes available",
                    content_size, available
                ),
            ));
        }

        Ok(())
    }

    pub(super) async fn keep_quota_for(
        self: &Arc<Self>,
        content_size: u64,
    ) -> Result<(), ReductError> {
        let (quota_size, quota_type) = {
            let settings = self.settings.read().await?;
            (
                settings.quota_size.unwrap_or(0),
                settings.quota_type.clone().unwrap_or(QuotaType::NONE),
            )
        };

        match quota_type {
            QuotaType::NONE => Ok(()),
            QuotaType::FIFO => self.remove_oldest_block(content_size, quota_size).await,
            QuotaType::HARD => {
                let entries = self.entries.read().await?;
                let mut total_size = 0u64;
                for entry in entries.values() {
                    total_size += entry.size().await?;
                }
                if total_size + content_size as u64 > quota_size {
                    Err(bad_request!("Quota of '{}' exceeded", self.name()))
                } else {
                    Ok(())
                }
            }
        }
    }

    async fn remove_oldest_block(
        &self,
        content_size: u64,
        quota_size: u64,
    ) -> Result<(), ReductError> {
        if *self.estimate_size_lock.read().await? <= quota_size {
            return Ok(());
        }

        // Remote block deletion can take substantial time. Serialize cleanup so
        // concurrent writes do not queue stale removals for the same block.
        let mut estimate_size = self.estimate_size_lock.write().await?;

        let entries = {
            let entries = self.entries.read().await?;
            entries
                .iter()
                .map(|(name, entry)| (name.clone(), Arc::clone(entry)))
                .collect::<HashMap<_, _>>()
        };
        let mut candidates = BinaryHeap::new();
        let mut size = content_size;
        for (name, entry) in &entries {
            // Another cleanup may have changed the size while we waited.
            size += entry.size().await?;
            if entry.is_eligible_for_fifo_eviction() {
                if let Some((block_id, _)) = entry.oldest_block().await? {
                    candidates.push(Reverse((block_id, name.clone())));
                }
            }
        }

        while size > quota_size {
            let Some(Reverse((_, name))) = candidates.pop() else {
                return Err(internal_server_error!(
                    "Failed to keep quota of '{}'",
                    self.name()
                ));
            };

            let entry = entries
                .get(&name)
                .expect("FIFO eviction candidate must reference a bucket entry");
            debug!(
                "Need more space. Remove an oldest block from entry '{}'",
                name
            );

            match entry.try_remove_oldest_block().await {
                Ok(removed_size) => {
                    size = size.checked_sub(removed_size).ok_or_else(|| {
                        internal_server_error!(
                            "FIFO eviction size underflow in bucket '{}'",
                            self.name()
                        )
                    })?;

                    if let Some((block_id, _)) = entry.oldest_block().await? {
                        candidates.push(Reverse((block_id, name)));
                    }
                }
                Err(e) => {
                    debug!("Failed to remove oldest block from entry '{}': {}", name, e);
                }
            }
        }

        *estimate_size = size;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::cfg::Cfg;
    use crate::core::file_cache::FILE_CACHE;
    use crate::storage::bucket::tests::{bucket, path, read, write, write_meta};
    use crate::storage::bucket::{Bucket, FreeSpaceFn};
    use reduct_base::error::{ErrorCode, ReductError};
    use reduct_base::msg::bucket_api::{BucketSettings, QuotaType};
    use rstest::rstest;
    use std::path::PathBuf;
    use std::sync::Arc;
    /// Build a bucket whose free-space provider reports a fixed number of
    /// available bytes, so the disk-space gate can be exercised deterministically.
    async fn bucket_with_free_space(
        settings: BucketSettings,
        path: PathBuf,
        free_space_fn: FreeSpaceFn,
    ) -> Arc<Bucket> {
        FILE_CACHE.create_dir_all(&path.join("test")).await.unwrap();
        Arc::new(
            Bucket::builder()
                .name("test")
                .data_path(path)
                .settings(settings)
                .cfg(Cfg::default())
                .usage_counters(Default::default())
                .free_space_fn(free_space_fn)
                .build()
                .await
                .unwrap(),
        )
    }

    #[rstest]
    #[tokio::test]
    async fn test_fifo_quota_keeping(path: PathBuf) {
        let bucket = bucket(
            BucketSettings {
                max_block_size: Some(20),
                quota_type: Some(QuotaType::FIFO),
                quota_size: Some(119),
                max_block_records: Some(100),
            },
            path,
        )
        .await;

        let blob: &[u8] = &[0u8; 40];

        write(&bucket, "test-1", 0, blob).await.unwrap();
        assert_eq!(bucket.clone().info().await.unwrap().info.size, 44);

        write(&bucket, "test-2", 1, blob).await.unwrap();
        assert_eq!(bucket.clone().info().await.unwrap().info.size, 91);

        write(&bucket, "test-3", 2, blob).await.unwrap();
        assert_eq!(bucket.clone().info().await.unwrap().info.size, 94);

        assert_eq!(
            crate::storage::bucket::tests::read(&bucket, "test-1", 0)
                .await
                .err(),
            Some(ReductError::not_found(
                "Record 0 not found in entry test/test-1"
            ))
        );
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_fifo_estimate_can_exclude_index_metadata(path: PathBuf) {
        let bucket = bucket(
            BucketSettings {
                max_block_size: Some(20),
                quota_type: Some(QuotaType::FIFO),
                quota_size: Some(120),
                max_block_records: Some(100),
            },
            path,
        )
        .await;
        let blob: &[u8] = &[0; 40];

        write(&bucket, "test-1", 0, blob).await.unwrap();
        write(&bucket, "test-2", 1, blob).await.unwrap();
        write(&bucket, "test-3", 2, blob).await.unwrap();

        assert!(bucket.clone().info().await.unwrap().info.size > 120);
        assert!(read(&bucket, "test-1", 0).await.is_ok());
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_fifo_quota_ignores_meta_entries_for_eviction(path: PathBuf) {
        let bucket = bucket(
            BucketSettings {
                max_block_size: Some(20),
                quota_type: Some(QuotaType::FIFO),
                quota_size: Some(120),
                max_block_records: Some(100),
            },
            path,
        )
        .await;

        let blob: &[u8] = &[0u8; 40];
        write_meta(&bucket, "data-1/$meta", 0, blob).await.unwrap();
        write(&bucket, "data-1", 1, blob).await.unwrap();
        write(&bucket, "data-2", 2, blob).await.unwrap();

        assert!(crate::storage::bucket::tests::read(&bucket, "data-1", 1)
            .await
            .is_err());
        assert!(
            crate::storage::bucket::tests::read(&bucket, "data-1/$meta", 0)
                .await
                .is_ok()
        );
        assert!(crate::storage::bucket::tests::read(&bucket, "data-2", 2)
            .await
            .is_ok());
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_fifo_quota_refreshes_only_evicted_entry_candidate(path: PathBuf) {
        let bucket = bucket(
            BucketSettings {
                quota_type: Some(QuotaType::NONE),
                max_block_records: Some(1),
                ..BucketSettings::default()
            },
            path,
        )
        .await;
        let blob: &[u8] = &[0; 40];

        write(&bucket, "first", 1, blob).await.unwrap();
        write(&bucket, "second", 2, blob).await.unwrap();
        write(&bucket, "first", 3, blob).await.unwrap();

        bucket.remove_oldest_block(0, 60).await.unwrap();

        assert!(crate::storage::bucket::tests::read(&bucket, "first", 1)
            .await
            .is_err());
        assert!(crate::storage::bucket::tests::read(&bucket, "second", 2)
            .await
            .is_err());
        assert!(crate::storage::bucket::tests::read(&bucket, "first", 3)
            .await
            .is_ok());
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_fifo_quota_rechecks_size_after_waiting_for_cleanup(path: PathBuf) {
        let bucket = bucket(BucketSettings::default(), path).await;
        let blob: &[u8] = &[0; 40];
        write(&bucket, "first", 1, blob).await.unwrap();
        write(&bucket, "second", 2, blob).await.unwrap();

        let (first, second) = {
            let entries = bucket.entries.read().await.unwrap();
            (entries["first"].clone(), entries["second"].clone())
        };
        let quota = second.size().await.unwrap();
        let cleanup = bucket.estimate_size_lock.read().await.unwrap();
        let mut waiter = Box::pin(bucket.remove_oldest_block(0, quota));
        assert!(futures_util::poll!(&mut waiter).is_pending());
        first.try_remove_oldest_block().await.unwrap();
        drop(cleanup);

        waiter.await.unwrap();
        assert!(read(&bucket, "first", 1).await.is_err());
        assert!(read(&bucket, "second", 2).await.is_ok());
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_fifo_quota_refreshes_entries_after_waiting_for_cleanup(path: PathBuf) {
        let bucket = bucket(BucketSettings::default(), path).await;
        let blob: &[u8] = &[0; 40];
        write(&bucket, "first", 10, blob).await.unwrap();
        write(&bucket, "second", 20, blob).await.unwrap();

        let quota = bucket.clone().info().await.unwrap().info.size;
        // Account for the pending write so the initial hint check requires cleanup.
        *bucket.estimate_size_lock.write().await.unwrap() = quota + 1;
        let cleanup = bucket.estimate_size_lock.read().await.unwrap();
        let mut waiter = Box::pin(bucket.remove_oldest_block(1, quota));
        assert!(futures_util::poll!(&mut waiter).is_pending());

        // Create the older entry without acquiring the bucket's estimate lock.
        let entry = bucket
            .get_or_create_entry("new")
            .await
            .unwrap()
            .upgrade()
            .unwrap();
        let mut writer = entry
            .begin_write(1, blob.len() as u64, String::new(), Default::default())
            .await
            .unwrap();
        writer
            .send(Ok(Some(bytes::Bytes::from_static(blob))))
            .await
            .unwrap();
        writer.send(Ok(None)).await.unwrap();
        drop(cleanup);

        waiter.await.unwrap();
        assert!(read(&bucket, "new", 1).await.is_err());
        assert!(read(&bucket, "first", 10).await.is_err());
        assert!(read(&bucket, "second", 20).await.is_ok());
    }

    #[rstest]
    #[tokio::test]
    async fn test_hard_quota_keeping(path: PathBuf) {
        let bucket = bucket(
            BucketSettings {
                quota_type: Some(QuotaType::HARD),
                quota_size: Some(100),
                ..BucketSettings::default()
            },
            path,
        )
        .await;

        let blob: &[u8] = &[0u8; 40];
        write(&bucket, "test-1", 0, blob).await.unwrap();
        write(&bucket, "test-2", 1, blob).await.unwrap();

        let err = write(&bucket, "test-3", 2, blob).await.err().unwrap();
        assert_eq!(err, ReductError::bad_request("Quota of 'test' exceeded"));
    }

    #[rstest]
    #[tokio::test]
    async fn test_blob_bigger_than_quota(path: PathBuf) {
        let bucket = bucket(
            BucketSettings {
                max_block_size: Some(5),
                quota_type: Some(QuotaType::FIFO),
                quota_size: Some(10),
                max_block_records: Some(100),
            },
            path,
        )
        .await;

        write(&bucket, "test-1", 0, b"test").await.unwrap();
        bucket.sync_fs().await.unwrap(); // we need to sync to get the correct size
        assert_eq!(bucket.clone().info().await.unwrap().info.size, 24);

        let result = write(&bucket, "test-2", 1, b"0123456789___").await;
        assert_eq!(
            result.err(),
            Some(ReductError::internal_server_error(
                "Failed to keep quota of 'test'"
            ))
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_write_rejected_when_disk_full(path: PathBuf) {
        // Simulate a filesystem that only has 10 bytes of free space left.
        let bucket = bucket_with_free_space(
            BucketSettings {
                quota_type: Some(QuotaType::NONE),
                ..BucketSettings::default()
            },
            path,
            Arc::new(|_| Ok(10)),
        )
        .await;

        let blob: &[u8] = &[0u8; 40];
        let err = write(&bucket, "test-1", 0, blob).await.err().unwrap();

        assert_eq!(err.status, ErrorCode::InsufficientStorage);
        assert_eq!(
            err.message,
            "Not enough free disk space in the data folder to write a record of 40 bytes: only 10 bytes available"
        );

        // The write must be rejected before any data is stored.
        assert!(
            read(&bucket, "test-1", 0).await.is_err(),
            "no record should have been written when the disk is full"
        );
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_write_allowed_when_disk_has_space(path: PathBuf) {
        // Plenty of free disk space: the write must succeed as before.
        let bucket = bucket_with_free_space(
            BucketSettings {
                quota_type: Some(QuotaType::NONE),
                ..BucketSettings::default()
            },
            path,
            Arc::new(|_| Ok(1_000_000)),
        )
        .await;

        let blob: &[u8] = &[0u8; 40];
        write(&bucket, "test-1", 0, blob).await.unwrap();
        assert!(read(&bucket, "test-1", 0).await.is_ok());
    }

    #[rstest]
    #[tokio::test]
    async fn test_disk_full_error_surfaces_provider_failure(path: PathBuf) {
        // A failure while querying free space is reported as an internal error.
        let bucket = bucket_with_free_space(
            BucketSettings {
                quota_type: Some(QuotaType::NONE),
                ..BucketSettings::default()
            },
            path,
            Arc::new(|_| Err(std::io::Error::other("boom"))),
        )
        .await;

        let blob: &[u8] = &[0u8; 40];
        let err = write(&bucket, "test-1", 0, blob).await.err().unwrap();
        assert_eq!(err.status, ErrorCode::InternalServerError);
    }

    #[rstest]
    #[tokio::test]
    async fn test_fifo_quota_removes_compressed_oldest_block(path: PathBuf) {
        let bucket = bucket(
            BucketSettings {
                quota_type: Some(QuotaType::NONE),
                max_block_records: Some(1),
                ..BucketSettings::default()
            },
            path,
        )
        .await;
        let blob: &[u8] = &[0; 40];

        write(&bucket, "entry", 1, blob).await.unwrap();
        write(&bucket, "entry", 2, blob).await.unwrap();
        bucket.sync_fs().await.unwrap();
        let bucket = Arc::new(
            Bucket::builder()
                .path(bucket.path.clone())
                .cfg(Cfg::default())
                .usage_counters(Default::default())
                .restore()
                .await
                .unwrap(),
        );
        bucket
            .clone()
            .compress_blocks(Some(vec!["entry".into()]), None, Some(2))
            .await
            .unwrap();

        let compressed_data_path = bucket.path.join("entry/1.blk.zst");
        let compressed_desc_path = bucket.path.join("entry/1.meta.zst");
        assert!(compressed_data_path.exists());
        assert!(compressed_desc_path.exists());

        let size = bucket.clone().info().await.unwrap().info.size;
        bucket
            .set_settings(BucketSettings {
                quota_type: Some(QuotaType::FIFO),
                quota_size: Some(size + blob.len() as u64 - 1),
                max_block_records: Some(1),
                ..BucketSettings::default()
            })
            .await
            .unwrap();
        write(&bucket, "entry", 3, blob).await.unwrap();

        assert!(crate::storage::bucket::tests::read(&bucket, "entry", 1)
            .await
            .is_err());
        assert!(!compressed_data_path.exists());
        assert!(!compressed_desc_path.exists());
        assert!(bucket.clone().info().await.unwrap().info.size <= size + blob.len() as u64 - 1);
    }
}
