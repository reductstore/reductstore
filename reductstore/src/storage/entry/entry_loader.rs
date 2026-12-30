// Copyright 2021-2026 ReductSoftware UG
// Licensed under the Apache License, Version 2.0

use std::collections::{HashMap, HashSet};
use std::io::{Read, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use crc64fast::Digest;
use log::{debug, error, info, trace, warn};
use prost::Message;

use crate::cfg::Cfg;
use crate::cfg::InstanceRole::Replica;
use crate::core::file_cache::FileCache;
use crate::core::sync::AsyncRwLock;
use crate::storage::block_manager::block_index::BlockIndex;
use crate::storage::block_manager::compress::CompressionAlgorithm;
use crate::storage::block_manager::wal::WalEntry;
use crate::storage::block_manager::{
    BlockManager, BLOCK_INDEX_FILE, COMPRESSED_DATA_FILE_EXT, COMPRESSED_DESCRIPTOR_FILE_EXT,
    DATA_FILE_EXT, DESCRIPTOR_FILE_EXT,
};
use crate::storage::entry::strategy_for_entry;
use crate::storage::entry::{Entry, EntrySettings};
use crate::storage::in_flight::InFlightIoLimiter;
use crate::storage::proto::{ts_to_us, Block, MinimalBlock};
use crate::storage::usage::UsageCounters;
use reduct_base::error::ReductError;
use reduct_base::internal_server_error;
use reduct_base::msg::status::ResourceStatus;

pub(super) struct EntryLoader {}

impl EntryLoader {
    // Restore the entry from the given path
    #[allow(dead_code)]
    pub async fn restore_entry(
        path: PathBuf,
        options: EntrySettings,
        cfg: Arc<Cfg>,
        usage_counters: Arc<UsageCounters>,
        file_cache: Arc<FileCache>,
    ) -> Result<Option<Entry>, ReductError> {
        let io_limiter = InFlightIoLimiter::from_cfg(cfg.as_ref());
        let entry_name = path.file_name().unwrap().to_str().unwrap().to_string();
        let bucket_name = path
            .parent()
            .unwrap()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        Self::restore_entry_with_names(
            path,
            entry_name,
            bucket_name,
            options,
            cfg,
            io_limiter,
            usage_counters,
            file_cache,
        )
        .await
    }

    pub async fn restore_entry_with_names(
        path: PathBuf,
        entry_name: String,
        bucket_name: String,
        options: EntrySettings,
        cfg: Arc<Cfg>,
        io_limiter: InFlightIoLimiter,
        usage_counters: Arc<UsageCounters>,
        file_cache: Arc<FileCache>,
    ) -> Result<Option<Entry>, ReductError> {
        let start_time = Instant::now();
        let mut entry = match Self::try_restore_entry_from_index(
            path.clone(),
            entry_name.clone(),
            bucket_name.clone(),
            options.clone(),
            cfg.clone(),
            io_limiter.clone(),
            Arc::clone(&usage_counters),
            Arc::clone(&file_cache),
        )
        .await
        {
            Ok(entry) => entry,
            Err(err) => {
                if cfg.role == Replica {
                    error!(
                        "Failed to restore replica entry from block index {:?}: {}",
                        path, err.message
                    );
                    return Ok(None);
                }

                warn!(
                    "Failed to restore from block index {:?}: {}",
                    path, err.message
                );
                info!("Rebuilding the block index {:?} from blocks", path);
                Self::restore_entry_from_blocks(
                    path.clone(),
                    entry_name.clone(),
                    bucket_name.clone(),
                    options.clone(),
                    cfg.clone(),
                    io_limiter.clone(),
                    Arc::clone(&usage_counters),
                    Arc::clone(&file_cache),
                )
                .await?
            }
        };

        if cfg.role != Replica {
            Self::restore_uncommitted_changes(&path, &entry).await?;
        }

        if cfg.role != Replica && cfg.engine_config.enable_integrity_checks {
            let needs_rebuild = {
                let file_list = file_cache
                    .read_dir(&path)
                    .await?
                    .into_iter()
                    .collect::<HashSet<PathBuf>>();

                let bm = entry.block_manager.read().await?;
                Self::check_if_block_files_exist(&path, &file_list, &bm.index(), &file_cache)
                    .await
                    .is_err()
                    || Self::check_descriptor_count(&path, &file_list, &bm.index()).is_err()
            };

            if needs_rebuild {
                warn!("Block index is inconsistent. Rebuilding the block index from blocks");
                entry = Self::restore_entry_from_blocks(
                    path.clone(),
                    entry_name,
                    bucket_name,
                    options,
                    cfg.clone(),
                    io_limiter.clone(),
                    Arc::clone(&usage_counters),
                    Arc::clone(&file_cache),
                )
                .await?;
            }
        }

        {
            let bm = entry.block_manager.read().await?;
            let corrupted_blocks = bm.index().corrupted_block_ids();
            if !corrupted_blocks.is_empty() {
                warn!(
                    "Entry `{}/{}` has {} corrupted block(s): {:?}. Run diagnostics or allow FIFO quota to reclaim space.",
                    entry.bucket_name,
                    entry.name,
                    bm.index().corrupted_block_count(),
                    corrupted_blocks
                );
            }

            debug!(
                "Restored entry `{}` in {}ms: size={}, records={}",
                entry.name,
                start_time.elapsed().as_millis(),
                bm.index().size(),
                bm.index().record_count()
            );
        }

        let summary = {
            let block_manager = entry.block_manager.read().await?;
            Arc::new(block_manager.index().aggregate_stats())
        };
        entry.update_info_cache(summary);
        entry.cfg = cfg;
        entry.file_cache = file_cache;
        Ok(Some(entry))
    }

    /// Restore the entry from blocks and create a new block index
    async fn restore_entry_from_blocks(
        path: PathBuf,
        entry_name: String,
        bucket_name: String,
        options: EntrySettings,
        cfg: Arc<Cfg>,
        io_limiter: InFlightIoLimiter,
        usage_counters: Arc<UsageCounters>,
        file_cache: Arc<FileCache>,
    ) -> Result<Entry, ReductError> {
        async fn remove_block_files(
            path: &PathBuf,
            file_cache: &Arc<FileCache>,
        ) -> Result<(), ReductError> {
            warn!("Removing meta block {:?}", path);
            file_cache.remove(path).await?;

            let name = path.file_name().unwrap().to_str().unwrap();
            let data_file =
                if let Some(block_id) = name.strip_suffix(COMPRESSED_DESCRIPTOR_FILE_EXT) {
                    format!("{}{}", block_id, COMPRESSED_DATA_FILE_EXT)
                } else if let Some(block_id) = name.strip_suffix(DESCRIPTOR_FILE_EXT) {
                    format!("{}{}", block_id, DATA_FILE_EXT)
                } else {
                    return Ok(());
                };
            let data_path = path.parent().unwrap().join(data_file);
            warn!("Removing data block {:?}", data_path);
            file_cache.remove(&data_path).await?;
            Ok(())
        }

        let mut block_index = BlockIndex::new(path.join(BLOCK_INDEX_FILE), Arc::clone(&file_cache));
        for path in file_cache.read_dir(&path).await? {
            if path.is_dir() {
                continue;
            }

            let name = path.file_name().unwrap().to_str().unwrap();
            let compressed = name.ends_with(COMPRESSED_DESCRIPTOR_FILE_EXT);
            if !compressed && !name.ends_with(DESCRIPTOR_FILE_EXT) {
                continue;
            }

            let buf = {
                let mut file = file_cache.read(&path, SeekFrom::Start(0)).await?;
                let mut buf = vec![];
                file.read_to_end(&mut buf)?;
                if compressed {
                    zstd::decode_all(buf.as_slice()).map_err(|err| {
                        internal_server_error!(
                            "Failed to decompress block descriptor {:?}: {}",
                            path,
                            err
                        )
                    })?
                } else {
                    buf
                }
            };

            let mut crc = Digest::new();
            crc.write(&buf);

            let descriptor_content = Bytes::from(buf);
            let mut block = match MinimalBlock::decode(descriptor_content.clone()) {
                Ok(block) => block,
                Err(err) => {
                    error!("Failed to decode block {:?}: {}", path, err);
                    remove_block_files(&path, &file_cache).await?;
                    continue;
                }
            };

            if block.record_count == 0 {
                debug!("Record count is 0. Migrate the block");
                let mut full_block = match Block::decode(descriptor_content.clone()) {
                    Ok(block) => block,
                    Err(err) => {
                        error!("Failed to decode block {:?}: {}", path, err);
                        remove_block_files(&path, &file_cache).await?;
                        continue;
                    }
                };

                full_block.record_count = full_block.records.len() as u64;
                full_block.metadata_size = full_block.encoded_len() as u64;

                block.record_count = full_block.record_count;
                block.metadata_size = full_block.metadata_size;

                let mut file = file_cache
                    .write_or_create(&path, SeekFrom::Start(0))
                    .await?;
                file.set_len(0)?;

                let buf = full_block.encode_to_vec();
                crc = Digest::new();
                crc.write(&buf);
                file.write_all(&buf)?;
            }

            let block_id = if let Some(begin_time) = block.begin_time.as_ref() {
                ts_to_us(begin_time)
            } else {
                warn!("Block {:?} has no begin time", path);
                remove_block_files(&path, &file_cache).await?;
                continue;
            };

            block_index.insert_or_update_with_crc(block, crc.sum64());
            if compressed {
                let compressed_data_path = path
                    .parent()
                    .unwrap()
                    .join(format!("{}{}", block_id, COMPRESSED_DATA_FILE_EXT));
                if !file_cache.try_exists(&compressed_data_path).await? {
                    return Err(internal_server_error!(
                        "Data block {:?} not found",
                        compressed_data_path
                    ));
                }

                let data_size = file_cache
                    .read(&compressed_data_path, SeekFrom::Start(0))
                    .await?
                    .metadata()?
                    .len();
                let metadata_size = file_cache
                    .read(&path, SeekFrom::Start(0))
                    .await?
                    .metadata()?
                    .len();
                let index_block = block_index.get_block_mut(block_id).unwrap();
                index_block.compression = Some(i32::from(CompressionAlgorithm::Zstd));
                index_block.size = data_size;
                index_block.metadata_size = metadata_size;
            }
        }

        block_index.save().await?;
        let info_cache = Arc::new(block_index.aggregate_stats());

        Ok(Entry {
            name: entry_name.clone(),
            bucket_name: bucket_name.clone(),
            settings: AsyncRwLock::new(options),
            block_manager: Arc::new(AsyncRwLock::new(
                BlockManager::build(
                    path.clone(),
                    block_index,
                    bucket_name.clone(),
                    entry_name.clone(),
                    cfg.clone(),
                    usage_counters,
                    Arc::clone(&file_cache),
                )
                .await?,
            )),
            system_behavior: strategy_for_entry(&entry_name),
            queries: Arc::new(AsyncRwLock::new(HashMap::new())),
            status: AsyncRwLock::new(ResourceStatus::Ready),
            info_cache: AsyncRwLock::new(Some(info_cache)),
            path,
            cfg,
            io_limiter,
            file_cache,
        })
    }

    /// Try to restore the entry from the block index
    async fn try_restore_entry_from_index(
        path: PathBuf,
        entry_name: String,
        bucket_name: String,
        options: EntrySettings,
        cfg: Arc<Cfg>,
        io_limiter: InFlightIoLimiter,
        usage_counters: Arc<UsageCounters>,
        file_cache: Arc<FileCache>,
    ) -> Result<Entry, ReductError> {
        if cfg.role == Replica {
            file_cache
                .invalidate_local_cache_file(&path.join(BLOCK_INDEX_FILE))
                .await?;
        }
        let block_index =
            BlockIndex::try_load(path.join(BLOCK_INDEX_FILE), Arc::clone(&file_cache)).await?;
        let info_cache = Arc::new(block_index.aggregate_stats());

        Ok(Entry {
            name: entry_name.clone(),
            bucket_name: bucket_name.clone(),
            settings: AsyncRwLock::new(options),
            block_manager: Arc::new(AsyncRwLock::new(
                BlockManager::build(
                    path.clone(),
                    block_index,
                    bucket_name.clone(),
                    entry_name.clone(),
                    cfg.clone(),
                    usage_counters,
                    Arc::clone(&file_cache),
                )
                .await?,
            )),
            system_behavior: strategy_for_entry(&entry_name),
            queries: Arc::new(AsyncRwLock::new(HashMap::new())),
            status: AsyncRwLock::new(ResourceStatus::Ready),
            info_cache: AsyncRwLock::new(Some(info_cache)),
            path,
            cfg,
            io_limiter,
            file_cache,
        })
    }

    fn check_descriptor_count(
        path: &PathBuf,
        file_list: &HashSet<PathBuf>,
        block_index: &BlockIndex,
    ) -> Result<(), ReductError> {
        let number_of_descriptors = file_list
            .iter()
            .filter(|entry|
                // path maybe a virtual from remote storage
                entry.to_str().unwrap_or("").ends_with(DESCRIPTOR_FILE_EXT)
                    || entry
                        .to_str()
                        .unwrap_or("")
                        .ends_with(COMPRESSED_DESCRIPTOR_FILE_EXT))
            .count();

        if number_of_descriptors != block_index.block_ids().len() {
            warn!(
                "Number of descriptors {} does not match block index {} in entry {:?}",
                number_of_descriptors,
                block_index.block_ids().len(),
                path
            );

            Err(internal_server_error!(""))
        } else {
            Ok(())
        }
    }

    async fn check_if_block_files_exist(
        path: &PathBuf,
        file_list: &HashSet<PathBuf>,
        block_index: &BlockIndex,
        file_cache: &Arc<FileCache>,
    ) -> Result<(), ReductError> {
        let mut inconsistent_data = false;
        for block_id in block_index.block_ids().iter() {
            let block = block_index.get_block(*block_id).unwrap();
            let compressed = block
                .compression
                .unwrap_or(i32::from(CompressionAlgorithm::None))
                != i32::from(CompressionAlgorithm::None);

            let desc_path = if compressed {
                path.join(format!("{}{}", block_id, COMPRESSED_DESCRIPTOR_FILE_EXT))
            } else {
                path.join(format!("{}{}", block_id, DESCRIPTOR_FILE_EXT))
            };

            if file_list.contains(&desc_path) {
                let data_path = if compressed {
                    path.join(format!("{}{}", block_id, COMPRESSED_DATA_FILE_EXT))
                } else {
                    path.join(format!("{}{}", block_id, DATA_FILE_EXT))
                };
                if !file_list.contains(&data_path) {
                    warn!(
                        "Data block {:?} not found. Removing its descriptor",
                        data_path
                    );
                    file_cache.remove(&desc_path).await?;
                    inconsistent_data = true;
                }
            } else {
                warn!("Block descriptor {:?} not found", desc_path);
                inconsistent_data = true;
            }
        }

        if inconsistent_data {
            Err(internal_server_error!(""))
        } else {
            Ok(())
        }
    }

    async fn restore_uncommitted_changes(
        entry_path: &PathBuf,
        entry: &Entry,
    ) -> Result<(), ReductError> {
        let wal_blocks = entry.block_manager.read().await?.wal().list().await?;
        if !wal_blocks.is_empty() {
            warn!(
                "Recovering uncommitted changes from WALs for entry: {:?}",
                entry_path
            );

            let mut block_manager = entry.block_manager.write().await?;
            for block_id in wal_blocks {
                let wal_entries = match block_manager.wal().read(block_id).await {
                    Ok(entries) => entries,
                    Err(err) => {
                        error!("Failed to read WAL for block {}: {}", block_id, err);
                        block_manager.wal_mut().remove(block_id).await?;
                        continue;
                    }
                };

                let block_ref = if block_manager.exist(block_id).await? {
                    debug!(
                        "Loading block {}/{} from block manager",
                        entry.name, block_id
                    );
                    match block_manager.load_block(block_id).await {
                        Ok(block_ref) => block_ref,
                        Err(err) => {
                            warn!("Failed to load block {}/{}: {}", entry.name, block_id, err);
                            info!("Creating block {}/{} from WAL", entry.name, block_id);
                            Arc::new(AsyncRwLock::new(
                                crate::storage::block_manager::block::Block::new(block_id),
                            ))
                        }
                    }
                } else {
                    debug!("Creating block {}/{} from WAL", entry.name, block_id);
                    Arc::new(AsyncRwLock::new(
                        crate::storage::block_manager::block::Block::new(block_id),
                    ))
                };

                let mut block_removed = false;
                {
                    let mut block = block_ref.write().await?;
                    for wal_entry in wal_entries {
                        match wal_entry {
                            WalEntry::WriteRecord(record) => {
                                trace!(
                                    "Write record to block {}/{}: {:?}",
                                    entry.name,
                                    block_id,
                                    record
                                );
                                block.insert_or_update_record(record);
                            }
                            WalEntry::UpdateRecord(record) => {
                                trace!(
                                    "Update record to block {}/{}: {:?}",
                                    entry.name,
                                    block_id,
                                    record
                                );
                                block.insert_or_update_record(record);
                            }
                            WalEntry::RemoveBlock => {
                                debug!("Remove block {}/{}", entry.name, block_id);
                                block_removed = true;
                                break;
                            }
                            WalEntry::RemoveRecord(timestamp) => {
                                trace!(
                                    "Remove record from block {}/{}: {}",
                                    entry.name,
                                    block_id,
                                    timestamp
                                );
                                block.remove_record(timestamp);
                            }
                        }
                    }
                }

                if block_removed {
                    block_manager.remove_block(block_id).await?;
                } else {
                    block_manager.finish_block(block_ref).await?;
                }
            }

            block_manager.save_cache_on_disk().await?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use crate::backend::file::AccessMode;
    use crate::backend::{Backend, ObjectMetadata, StorageBackend};
    use crate::cfg::InstanceRole;
    use crate::storage::block_manager::wal::create_wal;
    use crate::storage::proto::{record, us_to_ts, Record};
    use async_trait::async_trait;
    use reduct_base::io::ReadRecord;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct CountingBackend {
        root: PathBuf,
        wal_lists: Arc<AtomicUsize>,
        remote_wal: Option<(PathBuf, PathBuf, Arc<AtomicUsize>)>,
    }

    #[async_trait]
    impl StorageBackend for CountingBackend {
        fn path(&self) -> &PathBuf {
            &self.root
        }
        async fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            tokio::fs::rename(from, to).await
        }
        async fn remove(&self, path: &Path) -> std::io::Result<()> {
            tokio::fs::remove_file(path).await
        }
        async fn remove_dir_all(&self, path: &Path) -> std::io::Result<()> {
            tokio::fs::remove_dir_all(path).await
        }
        async fn create_dir_all(&self, path: &Path) -> std::io::Result<()> {
            tokio::fs::create_dir_all(path).await
        }
        async fn read_dir(&self, path: &Path) -> std::io::Result<Vec<PathBuf>> {
            if path.file_name().is_some_and(|name| name == ".wal") {
                self.wal_lists.fetch_add(1, Ordering::SeqCst);
                return Ok(self
                    .remote_wal
                    .as_ref()
                    .filter(|(target, _, _)| target.parent() == Some(path))
                    .map(|(target, _, _)| vec![target.clone()])
                    .unwrap_or_default());
            }
            let mut entries = tokio::fs::read_dir(path).await?;
            let mut paths = Vec::new();
            while let Some(entry) = entries.next_entry().await? {
                paths.push(entry.path());
            }
            Ok(paths)
        }
        async fn try_exists(&self, path: &Path) -> std::io::Result<bool> {
            path.try_exists()
        }
        async fn upload(&self, _: &Path) -> std::io::Result<()> {
            Ok(())
        }
        async fn download(&self, path: &Path) -> std::io::Result<()> {
            if let Some((target, source, downloads)) = &self.remote_wal {
                if path == target {
                    tokio::fs::copy(source, target).await?;
                    downloads.fetch_add(1, Ordering::SeqCst);
                }
            }
            Ok(())
        }
        async fn update_local_cache(&self, _: &Path, _: &AccessMode) -> std::io::Result<()> {
            Ok(())
        }
        async fn invalidate_locally_cached_files(&self) -> Vec<PathBuf> {
            vec![]
        }
        async fn remove_from_local_cache_if_unused(&self, _: &Path) -> std::io::Result<bool> {
            Ok(false)
        }
        async fn get_stats(&self, _: &Path) -> std::io::Result<Option<ObjectMetadata>> {
            Ok(None)
        }
        async fn remove_from_local_cache(&self, _: &Path) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[rstest::rstest]
    #[case(InstanceRole::Primary, true)]
    #[case(InstanceRole::Primary, false)]
    #[case(InstanceRole::Replica, true)]
    #[tokio::test(flavor = "multi_thread")]
    async fn restore_discovers_wal_once_and_recovers_local_changes(
        #[case] role: InstanceRole,
        #[case] indexed: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bucket/entry");
        std::fs::create_dir_all(&path).unwrap();
        let lists = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new(FileCache::new(
            128,
            Duration::from_secs(60),
            Duration::from_secs(60),
        ));
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(CountingBackend {
                root: dir.path().to_path_buf(),
                wal_lists: lists.clone(),
                remote_wal: None,
            })))
            .await;
        if indexed {
            BlockIndex::new(path.join(BLOCK_INDEX_FILE), cache.clone())
                .save()
                .await
                .unwrap();
        }
        std::fs::write(path.join("1.blk"), b"data").unwrap();
        let mut wal = create_wal(path.clone(), cache.clone()).await.unwrap();
        wal.append(
            1,
            WalEntry::WriteRecord(Record {
                timestamp: Some(us_to_ts(&1)),
                begin: 0,
                end: 4,
                content_type: "text/plain".to_string(),
                state: record::State::Finished as i32,
                labels: vec![],
            }),
        )
        .await
        .unwrap();
        wal.append(2, WalEntry::RemoveBlock).await.unwrap();
        drop(wal);
        std::fs::write(path.join(".wal/3.wal"), b"corrupt").unwrap();
        lists.store(0, Ordering::SeqCst);
        let replica = role == Replica;
        let mut cfg = Cfg {
            role,
            ..Default::default()
        };
        cfg.engine_config.enable_integrity_checks = true;
        let restored = EntryLoader::restore_entry(
            path.clone(),
            EntrySettings {
                max_block_size: 1024,
                max_block_records: 100,
            },
            Arc::new(cfg),
            Default::default(),
            cache,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(lists.load(Ordering::SeqCst), 1);
        let bm = restored.block_manager.read().await.unwrap();
        assert_eq!(bm.index().record_count(), if replica { 0 } else { 1 });
        assert_eq!(bm.has_pending_wal().await.unwrap(), replica);
        assert_eq!(path.join(".wal/1.wal").exists(), replica);
        assert_eq!(path.join(".wal/2.wal").exists(), replica);
        assert_eq!(path.join(".wal/3.wal").exists(), replica);
        drop(bm);
        if !replica {
            let mut reader = restored.begin_read(1).await.unwrap();
            assert_eq!(reader.meta().content_length(), 4);
            assert_eq!(
                reader.read_chunk().unwrap().unwrap(),
                Bytes::from_static(b"data")
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn restore_downloads_remotely_listed_wal_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bucket/entry");
        let source = dir.path().join("remote/entry");
        std::fs::create_dir_all(&path).unwrap();
        std::fs::create_dir_all(&source).unwrap();

        let setup_cache = FileCache::with_local_backend(dir.path().to_path_buf())
            .await
            .unwrap();
        setup_cache.stop_sync_worker();
        let mut wal = create_wal(source.clone(), setup_cache.clone())
            .await
            .unwrap();
        wal.append(
            1,
            WalEntry::WriteRecord(Record {
                timestamp: Some(us_to_ts(&1)),
                begin: 0,
                end: 4,
                content_type: "text/plain".to_string(),
                state: record::State::Finished as i32,
                labels: vec![],
            }),
        )
        .await
        .unwrap();
        drop(wal);
        drop(setup_cache);

        let lists = Arc::new(AtomicUsize::new(0));
        let downloads = Arc::new(AtomicUsize::new(0));
        let target = path.join(".wal/1.wal");
        let cache = Arc::new(FileCache::new(
            128,
            Duration::from_secs(60),
            Duration::from_secs(60),
        ));
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(CountingBackend {
                root: dir.path().to_path_buf(),
                wal_lists: lists.clone(),
                remote_wal: Some((target.clone(), source.join(".wal/1.wal"), downloads.clone())),
            })))
            .await;
        BlockIndex::new(path.join(BLOCK_INDEX_FILE), cache.clone())
            .save()
            .await
            .unwrap();
        std::fs::write(path.join("1.blk"), b"data").unwrap();
        assert!(!target.exists());

        let restored = EntryLoader::restore_entry(
            path,
            EntrySettings {
                max_block_size: 1024,
                max_block_records: 100,
            },
            Arc::new(Cfg::default()),
            Default::default(),
            cache,
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(lists.load(Ordering::SeqCst), 1);
        assert_eq!(downloads.load(Ordering::SeqCst), 1);
        assert!(
            !target.exists(),
            "recovery should remove the downloaded WAL"
        );
        let bm = restored.block_manager.read().await.unwrap();
        assert_eq!(bm.index().record_count(), 1);
        assert!(!bm.has_pending_wal().await.unwrap());
        drop(bm);
        let mut reader = restored.begin_read(1).await.unwrap();
        assert_eq!(reader.meta().content_length(), 4);
        assert_eq!(
            reader.read_chunk().unwrap().unwrap(),
            Bytes::from_static(b"data")
        );
    }
}

#[cfg(all(test, any()))]
mod tests {
    use crate::storage::block_manager::wal::{create_wal, WalEntry};
    use crate::storage::entry::tests::{
        entry, entry_settings, file_cache, path, write_stub_record,
    };
    use crate::storage::proto::{
        entry_publication, record, us_to_ts, Block, BlockIndex as BlockIndexProto,
        EntryPublication, Record,
    };
    use std::fs;
    use std::io::SeekFrom;

    use super::*;

    use crate::core::file_cache::FileCache;
    use reduct_base::io::ReadRecord;
    use rstest::{fixture, rstest};
    use std::sync::Arc;

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_restore(
        entry_settings: EntrySettings,
        path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        write_stub_record(&entry, 2000010).await;

        let mut bm = entry.block_manager.write().await.unwrap();
        let records = bm
            .load_block(1)
            .await
            .unwrap()
            .read()
            .await
            .unwrap()
            .record_index()
            .clone();

        assert_eq!(records.len(), 2);
        assert_eq!(
            *records.get(&1).unwrap(),
            Record {
                timestamp: Some(us_to_ts(&1)),
                begin: 0,
                end: 10,
                content_type: "text/plain".to_string(),
                state: record::State::Finished as i32,
                labels: vec![],
            }
        );

        assert_eq!(
            *records.get(&2000010).unwrap(),
            Record {
                timestamp: Some(us_to_ts(&2000010)),
                begin: 10,
                end: 20,
                content_type: "text/plain".to_string(),
                state: record::State::Finished as i32,
                labels: vec![],
            }
        );

        drop(bm);
        entry.sync_fs().await.unwrap();
        let entry = EntryLoader::restore_entry(
            path.join(entry.name()),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();
        let info = entry.info().await.unwrap();
        assert_eq!(entry.name, "entry");
        assert_eq!(info.record_count, 2);
        assert_eq!(info.size, 90);

        let mut rec = entry.begin_read(1).await.unwrap();
        assert_eq!(rec.meta().timestamp(), 1);
        assert_eq!(rec.meta().content_length(), 10);
        assert_eq!(rec.meta().content_type(), "text/plain");

        assert_eq!(
            rec.read_chunk().unwrap().unwrap(),
            Bytes::from_static(b"0123456789")
        );

        let mut rec = entry.begin_read(2000010).await.unwrap();
        assert_eq!(rec.meta().timestamp(), 2000010);
        assert_eq!(rec.meta().content_length(), 10);
        assert_eq!(rec.meta().content_type(), "text/plain");

        assert_eq!(
            rec.read_chunk().unwrap().unwrap(),
            Bytes::from_static(b"0123456789")
        );
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_restore_replica_skips_wal_recovery(
        entry_settings: EntrySettings,
        path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        entry.sync_fs().await.unwrap();

        let entry_path = path.join(entry.name());
        let mut wal = create_wal(entry_path.clone(), file_cache.clone())
            .await
            .unwrap();
        wal.append(
            1,
            WalEntry::WriteRecord(Record {
                timestamp: Some(us_to_ts(&2)),
                begin: 10,
                end: 20,
                content_type: "text/plain".to_string(),
                state: record::State::Finished as i32,
                labels: vec![],
            }),
        )
        .await
        .unwrap();
        assert_eq!(wal.list().await.unwrap(), vec![1]);

        let mut cfg = Cfg {
            role: Replica,
            ..Default::default()
        };
        cfg.engine_config.enable_integrity_checks = true;

        let entry = EntryLoader::restore_entry(
            entry_path.clone(),
            entry_settings,
            Arc::new(cfg),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();

        let info = entry.info().await.unwrap();
        assert_eq!(info.record_count, 1);
        assert!(entry.begin_read(2).await.is_err());

        let wal = create_wal(entry_path, file_cache.clone()).await.unwrap();
        assert_eq!(wal.list().await.unwrap(), vec![1]);
    }

    #[rstest]
    #[tokio::test]
    async fn test_restore_replica_ignores_entry_when_index_fails(
        entry_settings: EntrySettings,
        path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        entry.sync_fs().await.unwrap();

        let entry_path = path.join(entry.name());
        {
            let mut block_file_index = file_cache
                .write_or_create(&entry_path.join(BLOCK_INDEX_FILE), SeekFrom::Start(0))
                .await
                .unwrap();
            block_file_index.set_len(0).unwrap();
            block_file_index.write_all(b"bad index").unwrap();
            block_file_index.sync_all().await.unwrap();
        }

        let mut cfg = Cfg {
            role: Replica,
            ..Default::default()
        };
        cfg.engine_config.enable_integrity_checks = true;

        let entry = EntryLoader::restore_entry(
            entry_path,
            entry_settings,
            Arc::new(cfg),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap();

        assert!(entry.is_none());
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn test_restore_replica_validates_published_index(
        entry_settings: EntrySettings,
        path: PathBuf,
        file_cache: Arc<FileCache>,
        #[case] matching_crc: bool,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        entry.sync_fs().await.unwrap();

        let entry_path = path.join(entry.name());
        let index = BlockIndex::try_load(entry_path.join(BLOCK_INDEX_FILE), file_cache.clone())
            .await
            .unwrap();
        let index_crc64 = if matching_crc {
            index.crc64()
        } else {
            index.crc64().wrapping_add(1)
        };
        fs::write(
            publication::path(&entry_path),
            EntryPublication {
                incarnation: "test-incarnation".to_string(),
                generation: 2,
                state: entry_publication::State::Ready as i32,
                block_index_crc64: Some(index_crc64),
            }
            .encode_to_vec(),
        )
        .unwrap();

        let cfg = Cfg {
            role: Replica,
            ..Default::default()
        };
        let restored = EntryLoader::restore_entry(
            entry_path,
            entry_settings,
            Arc::new(cfg),
            Default::default(),
            file_cache,
        )
        .await
        .unwrap();

        assert_eq!(restored.is_some(), matching_crc);
    }

    #[rstest]
    #[tokio::test]
    async fn test_restore_bad_block(
        entry_settings: EntrySettings,
        path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        fs::create_dir_all(path.join("entry")).unwrap();

        let meta_path = path.join("entry/1.meta");
        fs::write(meta_path.clone(), b"bad data").unwrap();
        let data_path = path.join("entry/1.blk");
        fs::write(data_path.clone(), b"bad data").unwrap();

        let entry = EntryLoader::restore_entry(
            path.join("entry"),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();
        let info = entry.info().await.unwrap();
        assert_eq!(info.name, "entry");
        assert_eq!(info.record_count, 0);
        assert!(!meta_path.exists(), "should remove meta block");
        assert!(!data_path.exists(), "should remove data block");
    }

    #[rstest]
    #[tokio::test]
    async fn test_migration_v18_v19(
        entry_settings: EntrySettings,
        path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.join("entry");
        file_cache.create_dir_all(&path).await.unwrap();

        let mut block_manager = BlockManager::build(
            path.clone(),
            BlockIndex::new(path.clone().join(BLOCK_INDEX_FILE), file_cache.clone()),
            "bucket".to_string(),
            "entry".to_string(),
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap();
        {
            let block_v1_8_ref = block_manager.start_new_block(1, 100).await.unwrap();
            let mut block_v1_8 = block_v1_8_ref.write().await.unwrap();
            block_v1_8.insert_or_update_record(Record {
                timestamp: Some(us_to_ts(&1)),
                begin: 0,
                end: 10,
                content_type: "text/plain".to_string(),
                state: record::State::Finished as i32,
                labels: vec![],
            });
            block_v1_8.insert_or_update_record(Record {
                timestamp: Some(us_to_ts(&2000010)),
                begin: 10,
                end: 20,
                content_type: "text/plain".to_string(),
                state: record::State::Finished as i32,
                labels: vec![],
            });
        }

        let mut block_proto: Block = block_manager
            .load_block(1)
            .await
            .unwrap()
            .read()
            .await
            .unwrap()
            .clone()
            .into();
        block_proto.record_count = 0;

        {
            let mut lock = file_cache
                .write_or_create(&path.join("1.meta"), SeekFrom::Start(0))
                .await
                .unwrap();

            lock.write_all(&block_proto.encode_to_vec()).unwrap();
        }
        block_manager.clear_cache_for_test();

        // repack the block
        let entry = EntryLoader::restore_entry(
            path.clone(),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();
        let info = entry.info().await.unwrap();

        assert_eq!(info.size, 88);
        assert_eq!(info.record_count, 2);
        assert_eq!(info.block_count, 1);
        assert_eq!(info.oldest_record, 1);
        assert_eq!(info.latest_record, 2000010);

        let block_index = BlockIndex::try_load(path.join(BLOCK_INDEX_FILE), file_cache.clone())
            .await
            .unwrap();
        let mut block_manager = BlockManager::build(
            path.clone(),
            block_index,
            "bucket".to_string(),
            "entry".to_string(),
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap();
        let block_v1_9 = block_manager
            .load_block(1)
            .await
            .unwrap()
            .read()
            .await
            .unwrap()
            .clone();
        assert_eq!(block_v1_9.record_count(), 2);
        assert_eq!(block_v1_9.size(), 20);
        assert_eq!(block_v1_9.metadata_size(), 68);
    }

    #[rstest]
    #[tokio::test]
    async fn test_empty_block_index(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        write_stub_record(&entry, 2000010).await;
        entry.sync_fs().await.unwrap(); // sync WALs

        {
            let block_file_index = path.join(&entry.name).join(BLOCK_INDEX_FILE);
            let mut file = file_cache
                .write_or_create(&block_file_index, SeekFrom::Current(0))
                .await
                .unwrap();
            file.set_len(0).unwrap();
            file.sync_all().await.unwrap();
        }

        let entry = EntryLoader::restore_entry(
            path.join(entry.name()),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();
        let info = entry.info().await.unwrap();
        assert_eq!(info.record_count, 2);
    }

    #[rstest]
    #[tokio::test]
    async fn test_create_block_index(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        write_stub_record(&entry, 2000010).await;
        entry.sync_fs().await.unwrap();

        EntryLoader::restore_entry(
            path.join(entry.name()),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();

        let block_index_path = path.join("entry").join(BLOCK_INDEX_FILE);
        assert_eq!(block_index_path.exists(), true, "should create block index");
        let block_index =
            BlockIndexProto::decode(Bytes::from(fs::read(block_index_path).unwrap())).unwrap();

        assert_eq!(block_index.blocks.len(), 1);
        assert_eq!(block_index.crc64, 14511237322380062442);
        assert_eq!(block_index.blocks[0].block_id, 1);
        assert_eq!(block_index.blocks[0].size, 20);
        assert_eq!(block_index.blocks[0].record_count, 2);
    }

    #[rstest]
    #[tokio::test]
    async fn test_restore_carries_descriptor_version_and_corrupted_flag(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        entry.sync_fs().await.unwrap();
        entry
            .block_manager
            .write()
            .await
            .unwrap()
            .save_cache_on_disk()
            .await
            .unwrap();

        let entry_path = path.join(entry.name());
        file_cache
            .remove(&entry_path.join(BLOCK_INDEX_FILE))
            .await
            .unwrap();

        let meta_path = entry_path.join("1.meta");
        let mut block = Block::decode(Bytes::from(fs::read(&meta_path).unwrap())).unwrap();
        block.version = Some(5);
        block.corrupted = Some(true);
        fs::write(&meta_path, block.encode_to_vec()).unwrap();

        EntryLoader::restore_entry(
            entry_path.clone(),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();

        let block_index = BlockIndexProto::decode(Bytes::from(
            fs::read(entry_path.join(BLOCK_INDEX_FILE)).unwrap(),
        ))
        .unwrap();
        assert_eq!(block_index.blocks[0].version, Some(5));
        assert_eq!(block_index.blocks[0].corrupted, Some(true));
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_create_block_index_with_compressed_block(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        write_stub_record(&entry, 2000010).await;
        entry.sync_fs().await.unwrap();
        {
            let mut bm = entry.block_manager.write().await.unwrap();
            bm.compress_block(1, CompressionAlgorithm::Zstd)
                .await
                .unwrap();
        }
        entry.sync_fs().await.unwrap();

        let block_index_path = path.join("entry").join(BLOCK_INDEX_FILE);
        let entry_path = path.join(entry.name());
        file_cache.remove(&block_index_path).await.unwrap();
        drop(entry);

        let entry = EntryLoader::restore_entry(
            entry_path,
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();

        let block_index =
            BlockIndexProto::decode(Bytes::from(fs::read(block_index_path).unwrap())).unwrap();
        assert_eq!(block_index.blocks.len(), 1);
        assert_eq!(block_index.blocks[0].block_id, 1);
        assert_eq!(block_index.blocks[0].record_count, 2);
        assert_eq!(
            block_index.blocks[0].compression,
            Some(i32::from(CompressionAlgorithm::Zstd))
        );

        let mut rec = entry.begin_read(2000010).await.unwrap();
        assert_eq!(rec.meta().timestamp(), 2000010);
        assert_eq!(
            rec.read_chunk().unwrap().unwrap(),
            Bytes::from_static(b"0123456789")
        );
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_restore_compressed_block_missing_data(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        entry.sync_fs().await.unwrap();
        {
            let mut bm = entry.block_manager.write().await.unwrap();
            bm.compress_block(1, CompressionAlgorithm::Zstd)
                .await
                .unwrap();
        }

        let block_index_path = path.join("entry").join(BLOCK_INDEX_FILE);
        file_cache.remove(&block_index_path).await.unwrap();
        let compressed_data_path = path
            .join("entry")
            .join(format!("1{}", COMPRESSED_DATA_FILE_EXT));
        file_cache.remove(&compressed_data_path).await.unwrap();
        drop(entry);

        let err = match EntryLoader::restore_entry(
            path.join("entry"),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        {
            Ok(_) => panic!("restore should fail when compressed data file is missing"),
            Err(err) => err,
        };

        assert_eq!(
            err.status(),
            reduct_base::error::ErrorCode::InternalServerError
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_integrity_check_compressed_block_missing_data(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        entry.sync_fs().await.unwrap();
        {
            let mut bm = entry.block_manager.write().await.unwrap();
            bm.compress_block(1, CompressionAlgorithm::Zstd)
                .await
                .unwrap();
        }

        let compressed_data_path = path
            .join("entry")
            .join(format!("1{}", COMPRESSED_DATA_FILE_EXT));
        file_cache.remove(&compressed_data_path).await.unwrap();
        drop(entry);

        let entry = EntryLoader::restore_entry(
            path.join("entry"),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(entry.info().await.unwrap().record_count, 0);
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_restore_compressed_block_with_corrupted_descriptor(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        entry.sync_fs().await.unwrap();
        {
            let mut bm = entry.block_manager.write().await.unwrap();
            bm.save_cache_on_disk().await.unwrap();
            bm.compress_block(1, CompressionAlgorithm::Zstd)
                .await
                .unwrap();
        }

        file_cache
            .remove(&path.join("entry").join(BLOCK_INDEX_FILE))
            .await
            .unwrap();
        fs::write(
            path.join("entry")
                .join(format!("1{}", COMPRESSED_DESCRIPTOR_FILE_EXT)),
            b"not valid zstd",
        )
        .unwrap();

        let err = match EntryLoader::restore_entry(
            path.join("entry"),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        {
            Ok(_) => panic!("restore should fail when descriptor is corrupted"),
            Err(err) => err,
        };

        assert_eq!(
            err.status(),
            reduct_base::error::ErrorCode::InternalServerError
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_restore_block_without_begin_time(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry_path = path.join("entry");
        file_cache.create_dir_all(&entry_path).await.unwrap();
        let block = MinimalBlock {
            begin_time: None,
            latest_record_time: None,
            size: 1,
            record_count: 1,
            metadata_size: 0,
            version: None,
            corrupted: None,
        };
        fs::write(entry_path.join("1.meta"), block.encode_to_vec()).unwrap();
        fs::write(entry_path.join("1.blk"), b"a").unwrap();

        let entry = EntryLoader::restore_entry(
            entry_path.clone(),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(entry.info().await.unwrap().record_count, 0);
        assert!(!entry_path.join("1.meta").exists());
        assert!(!entry_path.join("1.blk").exists());
    }

    #[rstest]
    #[tokio::test]
    async fn test_rebuilt_block_index_survives_restart(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        write_stub_record(&entry, 2000010).await;
        entry.sync_fs().await.unwrap();

        EntryLoader::restore_entry(
            path.join(entry.name.clone()),
            entry_settings.clone(),
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();

        let block_index_path = path.join("entry").join(BLOCK_INDEX_FILE);
        assert_eq!(block_index_path.exists(), true, "should create block index");
        let mut block_index =
            BlockIndexProto::decode(Bytes::from(fs::read(block_index_path.clone()).unwrap()))
                .unwrap();

        assert_eq!(block_index.blocks[0].size, 20);

        block_index.blocks[0].size = 30;
        let mut file = fs::File::create(block_index_path.clone()).unwrap();
        file.write_all(&block_index.encode_to_vec()).unwrap();
        file.sync_all().unwrap();

        let restored_entry = EntryLoader::restore_entry(
            path.join(entry.name()),
            entry_settings.clone(),
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();

        let rebuilt_index = fs::read(&block_index_path).unwrap();
        let block_index = BlockIndexProto::decode(Bytes::from(rebuilt_index.clone())).unwrap();
        assert_eq!(
            block_index.blocks[0].size, 20,
            "should restore the block index from the blocks"
        );

        let info = restored_entry.info().await.unwrap();
        assert_eq!(info.record_count, 2);
        drop(restored_entry);

        // A clean restart must be able to restore the entry from the persisted
        // rebuilt index without changing it or losing access to its records.
        let restarted_entry = EntryLoader::restore_entry(
            path.join(entry.name()),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(fs::read(&block_index_path).unwrap(), rebuilt_index);
        let info = restarted_entry.info().await.unwrap();
        assert_eq!(info.record_count, 2);
        assert!(restarted_entry.begin_read(1).await.is_ok());
        assert!(restarted_entry.begin_read(2000010).await.is_ok());
    }

    #[rstest]
    #[tokio::test]
    async fn test_missed_descriptor(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        entry.sync_fs().await.unwrap();

        let entry = EntryLoader::restore_entry(
            path.join(entry.name.clone()),
            entry_settings.clone(),
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            entry
                .block_manager
                .write()
                .await
                .unwrap()
                .load_block(1)
                .await
                .is_ok(),
            "should restore the block index from the blocks"
        );

        fs::remove_file(path.join("entry/1.meta")).unwrap();
        fs::remove_file(path.join("entry/1.blk")).unwrap();

        EntryLoader::restore_entry(
            path.join(entry.name()),
            entry_settings,
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap();

        let block_index_path = path.join("entry").join(BLOCK_INDEX_FILE);
        let buf = fs::read(block_index_path).unwrap();
        let block_index = BlockIndexProto::decode(Bytes::from(buf)).unwrap();
        assert!(
            block_index.blocks.is_empty(),
            "should restore the block index from the blocks"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_recovery_with_orphan_block(
        path: PathBuf,
        entry_settings: EntrySettings,
        file_cache: Arc<FileCache>,
    ) {
        let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
        write_stub_record(&entry, 1).await;
        entry.sync_fs().await.unwrap();

        // Create a new block but don't add it to the index
        let mut bm = entry.block_manager.write().await.unwrap();
        bm.start_new_block(2, 100).await.unwrap();
        bm.save_cache_on_disk().await.unwrap();
        bm.index_mut().remove_block(2);
        bm.index_mut().save().await.unwrap();

        // Restore the entry
        let entry = EntryLoader::restore_entry(
            path.join(entry.name.clone()),
            entry.settings().await.unwrap(),
            Cfg::default().into(),
            Default::default(),
            file_cache.clone(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            entry
                .block_manager
                .read()
                .await
                .unwrap()
                .index()
                .block_ids()
                .len(),
            2,
            "should rebuild index and add the block"
        );
    }

    mod wal_recovery {
        use crate::storage::proto::Record;
        use reduct_base::error::ErrorCode::InternalServerError;
        use std::fs;
        use std::fs::File;

        use super::*;

        #[rstest]
        #[tokio::test]
        async fn test_new_block(
            #[future] entry_fix: (Arc<Entry>, PathBuf),
            record2: Record,
            file_cache: Arc<FileCache>,
        ) {
            let (entry, path) = entry_fix.await;
            let mut wal = create_wal(path.clone(), file_cache.clone()).await.unwrap();
            // Block #3 was created
            wal.append(3, WalEntry::WriteRecord(record2.clone()))
                .await
                .unwrap();

            let mut record3 = record2.clone();
            record3.timestamp = Some(us_to_ts(&3));
            wal.append(3, WalEntry::WriteRecord(record3.clone()))
                .await
                .unwrap();

            let entry = EntryLoader::restore_entry(
                path.clone(),
                entry.settings().await.unwrap(),
                Cfg::default().into(),
                Default::default(),
                file_cache.clone(),
            )
            .await
            .unwrap()
            .unwrap();

            let block_ref = entry
                .block_manager
                .write()
                .await
                .unwrap()
                .load_block(3)
                .await
                .unwrap()
                .clone();
            let block = block_ref.read().await.unwrap();
            assert_eq!(block.get_record(2), Some(&record2));
            assert_eq!(block.get_record(3), Some(&record3));

            let file = File::open(path.join("3.blk")).unwrap();
            assert_eq!(
                file.metadata().unwrap().len(),
                block.size(),
                "should save and truncate the block"
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_update_block(
            #[future] entry_fix: (Arc<Entry>, PathBuf),
            mut record2: Record,
            file_cache: Arc<FileCache>,
        ) {
            let (entry, path) = entry_fix.await;
            let mut wal = create_wal(path.clone(), file_cache.clone()).await.unwrap();

            // Block #1 was updated
            wal.append(1, WalEntry::WriteRecord(record2.clone()))
                .await
                .unwrap();
            record2.end = 20; //size 20
            wal.append(1, WalEntry::UpdateRecord(record2.clone()))
                .await
                .unwrap();

            let entry = EntryLoader::restore_entry(
                path.clone(),
                entry.settings().await.unwrap(),
                Cfg::default().into(),
                Default::default(),
                file_cache.clone(),
            )
            .await
            .unwrap()
            .unwrap();

            let block_ref = entry
                .block_manager
                .write()
                .await
                .unwrap()
                .load_block(1)
                .await
                .unwrap();

            let block = block_ref.read().await.unwrap();
            assert_eq!(block.get_record(2), Some(&record2));

            let file = File::open(path.join("1.blk")).unwrap();
            assert_eq!(
                file.metadata().unwrap().len(),
                block.size(),
                "should save and truncate the block"
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_remove_record(
            #[future] entry_fix: (Arc<Entry>, PathBuf),
            file_cache: Arc<FileCache>,
        ) {
            let (entry, path) = entry_fix.await;
            let mut wal = create_wal(path.clone(), file_cache.clone()).await.unwrap();

            // Record #1 was removed
            wal.append(1, WalEntry::RemoveRecord(0)).await.unwrap();

            let entry = EntryLoader::restore_entry(
                path,
                entry.settings().await.unwrap(),
                Cfg::default().into(),
                Default::default(),
                file_cache.clone(),
            )
            .await
            .unwrap()
            .unwrap();

            let block = entry
                .block_manager
                .write()
                .await
                .unwrap()
                .load_block(1)
                .await
                .unwrap();
            let block = block.read().await.unwrap();
            assert_eq!(block.record_count(), 1);
            assert!(block.get_record(0).is_none());
            assert!(block.get_record(1).is_some());
        }

        #[rstest]
        #[tokio::test]
        async fn test_remove_block(
            #[future] entry_fix: (Arc<Entry>, PathBuf),
            file_cache: Arc<FileCache>,
        ) {
            let (entry, path) = entry_fix.await;
            let mut wal = create_wal(path.clone(), file_cache.clone()).await.unwrap();

            // Block #1 was removed
            wal.append(1, WalEntry::RemoveBlock).await.unwrap();
            let entry = EntryLoader::restore_entry(
                path,
                entry.settings().await.unwrap(),
                Cfg::default().into(),
                Default::default(),
                file_cache.clone(),
            )
            .await
            .unwrap()
            .unwrap();

            let block = entry
                .block_manager
                .write()
                .await
                .unwrap()
                .load_block(1)
                .await
                .clone();
            assert_eq!(block.err().unwrap().status, InternalServerError,);
        }

        #[rstest]
        #[tokio::test]
        async fn test_corrupted_wal(
            #[future] entry_fix: (Arc<Entry>, PathBuf),
            file_cache: Arc<FileCache>,
        ) {
            let (entry, path) = entry_fix.await;

            fs::write(path.join(".wal/1.wal"), b"bad data").unwrap();
            let entry = EntryLoader::restore_entry(
                path.clone(),
                entry.settings().await.unwrap(),
                Cfg::default().into(),
                Default::default(),
                file_cache.clone(),
            )
            .await;
            assert!(entry.is_ok());
            assert!(
                !path.join(".wal/1.wal").exists(),
                "should remove corrupted wal"
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_recovery_without_index(
            #[future] entry_fix: (Arc<Entry>, PathBuf),
            file_cache: Arc<FileCache>,
        ) {
            let (entry, path) = entry_fix.await;
            let mut wal = create_wal(path.clone(), file_cache.clone()).await.unwrap();

            // Block #1 was appended to the WAL
            wal.append(
                1,
                WalEntry::WriteRecord(Record {
                    timestamp: Some(us_to_ts(&1)),
                    begin: 0,
                    end: 10,
                    content_type: "text/plain".to_string(),
                    state: record::State::Finished as i32,
                    labels: vec![],
                }),
            )
            .await
            .unwrap();

            // Create a new block but don't add it to the index
            let mut bm = entry.block_manager.write().await.unwrap();
            bm.start_new_block(1, 100).await.unwrap();
            bm.index_mut().remove_block(1);
            bm.index_mut().save().await.unwrap();

            // Restore the entry
            let entry = EntryLoader::restore_entry(
                path.clone(),
                entry.settings().await.unwrap(),
                Cfg::default().into(),
                Default::default(),
                file_cache.clone(),
            )
            .await
            .unwrap()
            .unwrap();
            let block = entry
                .block_manager
                .write()
                .await
                .unwrap()
                .load_block(1)
                .await
                .unwrap();
            let block = block.read().await.unwrap();

            assert_eq!(block.record_count(), 1);
        }

        #[fixture]
        fn record2() -> Record {
            Record {
                timestamp: Some(us_to_ts(&2)),
                begin: 0,
                end: 10,
                content_type: "text/plain".to_string(),
                state: record::State::Finished as i32,
                labels: vec![],
            }
        }

        #[fixture]
        async fn entry_fix(
            path: PathBuf,
            entry_settings: EntrySettings,
            file_cache: Arc<FileCache>,
        ) -> (Arc<Entry>, PathBuf) {
            let entry = entry(entry_settings.clone(), path.clone(), file_cache.clone()).await;
            let name = entry.name().to_string();
            {
                let mut block_manager = entry.block_manager.write().await.unwrap();

                {
                    let block_ref = block_manager.start_new_block(1, 10).await.unwrap();
                    let mut block = block_ref.write().await.unwrap();
                    block.insert_or_update_record(Record {
                        timestamp: Some(us_to_ts(&0)),
                        begin: 0,
                        end: 10,
                        content_type: "text/plain".to_string(),
                        state: record::State::Finished as i32,
                        labels: vec![],
                    });

                    block.insert_or_update_record(Record {
                        timestamp: Some(us_to_ts(&1)),
                        begin: 0,
                        end: 10,
                        content_type: "text/plain".to_string(),
                        state: record::State::Finished as i32,
                        labels: vec![],
                    });
                }

                block_manager.start_new_block(2, 10).await.unwrap();
                block_manager.save_cache_on_disk().await.unwrap();
            }

            (entry, path.join(name))
        }
    }
}
