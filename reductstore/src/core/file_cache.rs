// Copyright 2021-2026 ReductSoftware UG
// Licensed under the Apache License, Version 2.0

use crate::backend::file::{AccessMode, File};
use crate::backend::{Backend, ObjectMetadata};
use crate::core::cache::Cache;
use crate::core::sync::{AsyncRwLock, RwLock};
use futures::{stream, StreamExt};
use log::{debug, warn};
use reduct_base::error::ReductError;
use reduct_base::internal_server_error;
use std::collections::HashMap;
use std::fs;
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::OwnedRwLockWriteGuard;
use tokio::time::sleep;

pub(crate) const FILE_CACHE_MAX_SIZE: usize = 512;
pub(crate) const FILE_CACHE_TIME_TO_LIVE: Duration = Duration::from_secs(60);

pub(crate) const FILE_CACHE_SYNC_INTERVAL: Duration = Duration::from_millis(10);
const FILE_CACHE_SYNC_BATCH_SIZE: usize = 16;
const FILE_CACHE_SYNC_CONCURRENCY: usize = 4;

pub(crate) type FileLock = Arc<AsyncRwLock<File>>;
pub(crate) type FileGuard = OwnedRwLockWriteGuard<File>;

struct PathAccessGuard {
    path: PathBuf,
    pending_accesses: Arc<Mutex<HashMap<PathBuf, usize>>>,
}

struct PathInvalidationGuard {
    path: PathBuf,
    locks: Arc<AsyncRwLock<HashMap<PathBuf, std::sync::Weak<AsyncRwLock<()>>>>>,
    path_lock: Option<Arc<AsyncRwLock<()>>>,
    lock: Option<OwnedRwLockWriteGuard<()>>,
}

impl Drop for PathInvalidationGuard {
    fn drop(&mut self) {
        self.lock.take();
        self.path_lock.take();

        if let Some(mut locks) = self.locks.try_write() {
            if locks
                .get(&self.path)
                .is_some_and(|lock| lock.strong_count() == 0)
            {
                locks.remove(&self.path);
            }
        }
    }
}

impl Drop for PathAccessGuard {
    fn drop(&mut self) {
        if let Ok(mut pending_accesses) = self.pending_accesses.lock() {
            if let Some(count) = pending_accesses.get_mut(&self.path) {
                *count -= 1;
                if *count == 0 {
                    pending_accesses.remove(&self.path);
                }
            }
        }
    }
}

/// A cache to keep file descriptors open
///
/// This optimization is needed for network file systems because opening
/// and closing files for writing causes synchronization overhead.
///
/// Additionally, it periodically syncs files to disk to ensure data integrity.
pub(crate) struct FileCache {
    cache: Arc<AsyncRwLock<Cache<PathBuf, FileLock>>>,
    stop_sync_worker: Arc<AtomicBool>,
    backend: Arc<AsyncRwLock<Backend>>,
    pending_accesses: Arc<Mutex<HashMap<PathBuf, usize>>>,
    invalidating_paths: Arc<AsyncRwLock<HashMap<PathBuf, std::sync::Weak<AsyncRwLock<()>>>>>,
    sync_interval: Arc<RwLock<Duration>>,
    read_only: Arc<AtomicBool>,
}

impl FileCache {
    /// Create a file cache backed by the local filesystem at `data_path`.
    pub(crate) async fn with_local_backend(data_path: PathBuf) -> Result<Arc<Self>, ReductError> {
        let cache = Arc::new(Self::new(
            FILE_CACHE_MAX_SIZE,
            FILE_CACHE_TIME_TO_LIVE,
            FILE_CACHE_SYNC_INTERVAL,
        ));
        let backend = Backend::builder()
            .local_data_path(data_path)
            .try_build()
            .await?;
        cache.set_storage_backend(backend).await;
        Ok(cache)
    }

    /// Create a new file cache
    ///
    /// # Arguments
    ///
    /// * `max_size` - The maximum number of file descriptors to keep open
    /// * `ttl` - The time to live for a file descriptor
    /// * `sync_interval` - The interval to sync files from cache to disk
    pub(crate) fn new(max_size: usize, ttl: Duration, sync_interval: Duration) -> Self {
        let cache = Arc::new(AsyncRwLock::new(Cache::<PathBuf, FileLock>::new(
            max_size, ttl,
        )));
        let cache_clone = Arc::clone(&cache);
        let stop_sync_worker = Arc::new(AtomicBool::new(false));
        let stop_sync_worker_clone = Arc::clone(&stop_sync_worker);
        let backpack = Arc::new(AsyncRwLock::new(Backend::default()));
        let backpack_clone = Arc::clone(&backpack);
        let pending_accesses = Arc::new(Mutex::new(HashMap::new()));
        let pending_accesses_clone = Arc::clone(&pending_accesses);
        let invalidating_paths = Arc::new(AsyncRwLock::new(HashMap::new()));
        let sync_interval = Arc::new(RwLock::new(sync_interval));
        let sync_interval_clone = Some(Arc::clone(&sync_interval));
        let read_only = Arc::new(AtomicBool::new(false));
        let read_only_clone = Arc::clone(&read_only);

        tokio::spawn(async move {
            // Periodically sync files from cache to disk
            while !stop_sync_worker.load(Ordering::Relaxed) {
                sleep(Duration::from_millis(100)).await;

                if let Err(err) = Self::sync_rw_and_unused_files(
                    &read_only_clone,
                    &backpack_clone,
                    &cache,
                    &pending_accesses_clone,
                    &sync_interval_clone,
                )
                .await
                {
                    warn!(
                        "Failed to sync files from descriptor cache to disk: {}",
                        err
                    );
                }
            }
        });

        FileCache {
            cache: cache_clone,
            stop_sync_worker: stop_sync_worker_clone,
            backend: backpack,
            pending_accesses,
            invalidating_paths,
            sync_interval,
            read_only,
        }
    }

    async fn sync_rw_and_unused_files(
        read_only: &Arc<AtomicBool>,
        backend: &Arc<AsyncRwLock<Backend>>,
        cache: &Arc<AsyncRwLock<Cache<PathBuf, FileLock>>>,
        pending_accesses: &Arc<Mutex<HashMap<PathBuf, usize>>>,
        sync_interval: &Option<Arc<RwLock<Duration>>>,
    ) -> Result<(), ReductError> {
        if read_only.load(Ordering::Relaxed) {
            return Ok(());
        }

        let force = sync_interval.is_none();
        let sync_interval = sync_interval
            .as_ref()
            .map_or(FILE_CACHE_SYNC_INTERVAL, |si| *si.read_blocking());
        let invalidated_files = backend
            .read()
            .await?
            .invalidate_locally_cached_files()
            .await;
        for path in invalidated_files {
            let mut cache = cache.write().await?;
            if Self::has_pending_access(pending_accesses, &path)? {
                continue;
            }
            if let Some(file) = cache.remove(&path) {
                // Do not wait for an active caller: it may write to the descriptor after this
                // worker unlinks the path. The access/opening reservation above closes the gap
                // before the caller acquires this lock.
                let Some(mut file_lock) = file.try_write_owned() else {
                    cache.insert(path, file);
                    continue;
                };
                if let Err(err) = file_lock.sync_all().await {
                    warn!("Failed to sync invalidated file {:?}: {}", path, err);
                }
            }

            if backend
                .read()
                .await?
                .remove_from_local_cache_if_unused(&path)
                .await?
            {
                debug!("Removed invalidated file {:?} from cache and storage", path);
            }
        }

        let mut files_to_sync = vec![];
        {
            let cache = cache.read().await?;
            for (path, file) in cache.iter() {
                let file_lock = if force {
                    file.read().await?
                } else {
                    let Some(file) = file.try_read() else {
                        continue;
                    };
                    file
                };

                if file_lock.mode() != &AccessMode::ReadWrite
                    || file_lock.is_synced()
                    || (!force && file_lock.last_synced().elapsed() < sync_interval)
                {
                    continue;
                }

                files_to_sync.push((path.clone(), file.clone(), file_lock.last_synced()));
            }
        }

        // For scheduled synchronization, sync only the most overdue batch.
        if !force {
            files_to_sync.sort_by(|a, b| a.2.cmp(&b.2));
            files_to_sync.truncate(FILE_CACHE_SYNC_BATCH_SIZE);
        }

        let mut syncs = stream::iter(files_to_sync.into_iter().map(|(path, file, _)| async move {
            let mut file_lock = if force {
                file.write().await?
            } else {
                let Some(file) = file.try_write() else {
                    return Ok(());
                };
                file
            };

            if let Err(err) = file_lock.sync_all().await {
                if err.kind() != std::io::ErrorKind::NotFound {
                    debug!("Failed to sync file {}: {}", path.display(), err);
                }
            }
            Ok::<(), ReductError>(())
        }))
        .buffer_unordered(FILE_CACHE_SYNC_CONCURRENCY);
        // Finish all candidates before reporting the first lock failure, so an error
        // does not cancel other in-flight uploads. Upload errors remain best-effort.
        let mut first_error = None;
        while let Some(result) = syncs.next().await {
            if let Err(err) = result {
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
        }
        if let Some(err) = first_error {
            return Err(err);
        }

        Ok(())
    }

    async fn open_read_file(&self, path: &PathBuf) -> Result<Arc<AsyncRwLock<File>>, ReductError> {
        let file = self
            .backend
            .read()
            .await?
            .open_options()
            .read(true)
            .ignore_write(self.read_only.load(Ordering::Relaxed))
            .open(path)
            .await?;
        let arc = Arc::new(AsyncRwLock::new(file));
        Ok(arc)
    }

    async fn open_write_file(
        &self,
        path: &PathBuf,
        create: bool,
    ) -> Result<Arc<AsyncRwLock<File>>, ReductError> {
        let file = self
            .backend
            .read()
            .await?
            .open_options()
            .create(create)
            .write(true)
            .ignore_write(self.read_only.load(Ordering::Relaxed))
            .read(true)
            .open(path)
            .await?;
        let arc = Arc::new(AsyncRwLock::new(file));
        Ok(arc)
    }

    async fn insert_file_cached(
        &self,
        path: &PathBuf,
        file: Arc<AsyncRwLock<File>>,
    ) -> Result<(usize, usize), ReductError> {
        let discarded = self
            .cache
            .write()
            .await?
            .insert(path.clone(), Arc::clone(&file));

        let mut synced_count = 0usize;
        let mut discarded_count = 0usize;
        for (path, file) in discarded {
            if let Some(mut lock) = file.try_write_owned() {
                discarded_count += 1;
                if lock.mode() == &AccessMode::ReadWrite && !lock.is_synced() {
                    lock.sync_all().await.unwrap_or_else(|err| {
                        debug!("Failed to sync discarded file {:?}: {}", path, err);
                    });
                    synced_count += 1;
                }
            } else {
                // return the file to the cache if it is still in use
                self.cache.write().await?.insert(path, Arc::clone(&file));
                continue;
            }
        }

        Ok((discarded_count, synced_count))
    }

    /// Set the storage backend
    pub async fn set_storage_backend(&self, backpack: Backend) {
        let mut backend = self.backend.write().await.unwrap();
        *backend = backpack;
    }

    /// Set sync interval
    pub fn set_sync_interval(&self, interval: Duration) {
        *self.sync_interval.write_blocking() = interval;
    }

    /// Set read-only mode
    pub fn set_read_only(&self, read_only: bool) {
        self.read_only.store(read_only, Ordering::Relaxed);
    }

    /// Get a file descriptor for reading
    ///
    /// If the file is not in the cache, it will be opened and added to the cache.
    ///
    /// # Arguments
    ///
    /// * `path` - The path to the file
    /// * `pos` - The position to read from
    ///
    /// # Returns
    ///
    /// A file reference
    pub async fn read(&self, path: &PathBuf, pos: SeekFrom) -> Result<FileGuard, ReductError> {
        Ok(self.read_inner(path, pos, false).await?.unwrap())
    }

    /// Read a file, returning None only when the file or remote object is absent.
    pub async fn read_if_exists(
        &self,
        path: &PathBuf,
        pos: SeekFrom,
    ) -> Result<Option<FileGuard>, ReductError> {
        self.read_inner(path, pos, true).await
    }

    async fn read_inner(
        &self,
        path: &PathBuf,
        pos: SeekFrom,
        missing_is_none: bool,
    ) -> Result<Option<FileGuard>, ReductError> {
        let _invalidation_guard = self.lock_path(path).await?;
        let cache = self.cache.read().await?;
        let _access_guard = Self::reserve_access(&self.pending_accesses, path)?;
        let cached_file = cache.get(path).cloned();
        drop(cache);
        let file = if let Some(file) = cached_file {
            file
        } else {
            let file = if missing_is_none {
                let backend = self.backend.read().await?;
                let Some(file) = backend
                    .open_options()
                    .read(true)
                    .ignore_write(self.read_only.load(Ordering::Relaxed))
                    .open_if_exists(path)
                    .await?
                else {
                    return Ok(None);
                };
                Arc::new(AsyncRwLock::new(file))
            } else {
                self.open_read_file(path).await?
            };
            self.insert_file_cached(path, file.clone()).await?;
            file
        };

        let mut lock = file.write_owned().await?;
        if pos != SeekFrom::Current(0) {
            lock.seek(pos)?;
        }

        lock.access().await?;
        Ok(Some(lock))
    }

    /// Get a file descriptor for writing
    ///
    /// If the file is not in the cache, it will be opened or created and added to the cache.
    ///
    /// # Arguments
    ///
    /// * `path` - The path to the file
    /// * `pos` - The position to write to
    ///
    ///
    /// # Returns
    ///
    /// A file reference
    pub async fn write_or_create(
        &self,
        path: &PathBuf,
        pos: SeekFrom,
    ) -> Result<FileGuard, ReductError> {
        let _invalidation_guard = self.lock_path(path).await?;
        let cache = self.cache.read().await?;
        let _access_guard = Self::reserve_access(&self.pending_accesses, path)?;
        let cached_file = cache.get(path).cloned();
        drop(cache);
        let file = if let Some(file) = cached_file {
            let Ok(lock) = file.read().await else {
                Err(internal_server_error!(
                    "Failed to acquire read lock for file {}",
                    path.display()
                ))?
            };
            if lock.mode() == &AccessMode::ReadWrite {
                Arc::clone(&file)
            } else {
                drop(lock);
                let file = self.open_write_file(path, false).await?;
                self.insert_file_cached(path, file.clone()).await?;
                file
            }
        } else {
            let file = self.open_write_file(path, true).await?;
            self.insert_file_cached(path, file.clone()).await?;
            file
        };

        let mut lock = file.write_owned().await?;
        if pos != SeekFrom::Current(0) {
            lock.seek(pos)?;
        }

        lock.access().await?;
        Ok(lock)
    }

    /// Removes a cached descriptor without syncing it or modifying the backend.
    pub async fn evict(&self, path: &PathBuf) -> Result<(), ReductError> {
        self.cache.write().await?.remove(path);
        Ok(())
    }

    /// Removes a file from the file system and the cache.
    ///
    /// This function attempts to remove a file at the specified path from the file system.
    /// If the file exists and is successfully removed, it also removes the file descriptor
    /// from the cache.
    ///
    /// # Arguments
    ///
    /// * `path` - The path to the file to be removed.
    ///
    /// # Returns
    ///
    /// A `Result` which is `Ok` if the file was successfully removed, or an `Err` containing
    /// a `ReductError` if an error occurred.
    ///
    /// # Errors
    ///
    /// This function will return an error if the file does not exist or if there is an issue
    /// removing the file from the file system.
    pub async fn remove(&self, path: &PathBuf) -> Result<(), ReductError> {
        if self.read_only.load(Ordering::Relaxed) {
            return Ok(());
        }

        // We hold the lock to ensure that no other operations are being performed on the file
        let cache = self.cache.read().await?;
        if let Some(file) = cache.get(path).cloned() {
            drop(cache);
            match file.write().await {
                Ok(_) => {
                    self.cache.write().await?.remove(path);
                    let backend = self.backend.read().await?.clone();
                    backend.remove(path).await?;
                }
                Err(_) => {
                    return Err(internal_server_error!(
                        "Cannot remove file {} because it is in use",
                        path.display()
                    ))
                }
            }
        } else {
            let backend = self.backend.read().await?.clone();
            backend.remove(path).await?;
        }

        Ok(())
    }

    pub async fn remove_dir(&self, path: &PathBuf) -> Result<(), ReductError> {
        if self.read_only.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.discard_recursive_with_locked_cache(path).await?;
        if path.try_exists()? {
            let backend = self.backend.read().await?.clone();
            backend.remove_dir_all(path).await?;
        }

        Ok(())
    }

    /// Discards all files in the cache that are under the specified path.
    ///
    /// This function iterates through the cache and removes all file descriptors
    /// whose paths start with the specified `path`. If a file is in read-write mode
    /// and has not been synced, it attempts to sync the file before removing it from the cache.
    ///
    pub async fn discard_recursive(&self, path: &PathBuf) -> Result<(), ReductError> {
        self.discard_recursive_with_locked_cache(path).await
    }

    /// Evicts paths one at a time so waits for an active descriptor do not block unrelated cache reads.
    async fn discard_recursive_with_locked_cache(&self, path: &PathBuf) -> Result<(), ReductError> {
        let normalized_path = fs::canonicalize(path).unwrap_or_else(|_| path.clone());
        let files_to_remove = {
            let cache = self.cache.read().await?;
            cache
                .keys()
                .iter()
                .filter(|file_path| {
                    file_path.starts_with(path)
                        || fs::canonicalize(file_path)
                            .map(|p| p.starts_with(&normalized_path))
                            .unwrap_or(false)
                })
                .map(|file_path| (*file_path).clone())
                .collect::<Vec<PathBuf>>()
        };

        for file_path in files_to_remove {
            let _invalidation_guard = self.lock_path(&file_path).await?;
            let file = self.cache.write().await?.remove(&file_path);
            if let Some(file) = file {
                let mut lock = file.write_owned().await?;
                if lock.mode() == &AccessMode::ReadWrite && !lock.is_synced() {
                    if let Err(err) = lock.sync_all().await {
                        warn!("Failed to sync file {}: {}", file_path.display(), err);
                    }
                }
            }

            self.backend
                .write()
                .await?
                .remove_from_local_cache(&file_path)
                .await?;
        }

        Ok(())
    }

    /// Renames a file in the file system and updates the cache.
    ///
    /// This function attempts to rename a file at the specified old path to the new path.
    /// If the file exists and is successfully renamed, it removes the old path from the cache.
    ///
    /// # Arguments
    ///
    /// * `old_path` - The old path to the file to be renamed.
    /// * `new_path` - The new path to the file.
    ///
    /// # Returns
    ///
    /// A `Result` which is `Ok` if the file was successfully renamed, or an `Err` containing
    pub async fn rename(&self, old_path: &PathBuf, new_path: &PathBuf) -> Result<(), ReductError> {
        if self.read_only.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.discard_recursive_with_locked_cache(old_path).await?;

        let backend = self.backend.read().await?.clone();
        backend.rename(old_path, new_path).await?;
        Ok(())
    }

    pub async fn try_exists(&self, path: &PathBuf) -> Result<bool, ReductError> {
        let backpack = self.backend.read().await?;
        Ok(backpack.try_exists(path).await?)
    }

    pub async fn get_stats(&self, path: &PathBuf) -> Result<Option<ObjectMetadata>, ReductError> {
        let backpack = self.backend.read().await?;
        Ok(backpack.get_stats(path).await?)
    }

    pub async fn force_sync_all(&self) -> Result<(), ReductError> {
        Self::sync_rw_and_unused_files(
            &self.read_only,
            &self.backend,
            &self.cache,
            &self.pending_accesses,
            &None,
        )
        .await
    }

    pub async fn create_dir_all(&self, path: &PathBuf) -> Result<(), ReductError> {
        if self.read_only.load(Ordering::Relaxed) {
            return Ok(());
        }

        self.backend.read().await?.create_dir_all(path).await?;
        Ok(())
    }

    pub async fn read_dir(&self, path: &PathBuf) -> Result<Vec<PathBuf>, ReductError> {
        Ok(self.backend.read().await?.read_dir(path).await?)
    }

    /// Remove a file from the backend's local cache, if any.
    pub async fn invalidate_local_cache_file(&self, path: &PathBuf) -> Result<(), ReductError> {
        self.discard_recursive(path).await?;
        self.backend
            .read()
            .await?
            .remove_from_local_cache(path)
            .await?;
        Ok(())
    }

    pub fn stop_sync_worker(&self) {
        self.stop_sync_worker.store(true, Ordering::Relaxed);
    }

    fn reserve_access(
        pending_accesses: &Arc<Mutex<HashMap<PathBuf, usize>>>,
        path: &Path,
    ) -> Result<PathAccessGuard, ReductError> {
        let mut accesses = pending_accesses
            .lock()
            .map_err(|err| internal_server_error!("Failed to lock pending accesses: {}", err))?;
        *accesses.entry(path.to_path_buf()).or_default() += 1;
        Ok(PathAccessGuard {
            path: path.to_path_buf(),
            pending_accesses: Arc::clone(pending_accesses),
        })
    }

    fn has_pending_access(
        pending_accesses: &Arc<Mutex<HashMap<PathBuf, usize>>>,
        path: &Path,
    ) -> Result<bool, ReductError> {
        Ok(pending_accesses
            .lock()
            .map_err(|err| internal_server_error!("Failed to lock pending accesses: {}", err))?
            .contains_key(path))
    }

    async fn lock_path(&self, path: &PathBuf) -> Result<PathInvalidationGuard, ReductError> {
        let lock = {
            let mut locks = self.invalidating_paths.write().await?;
            locks
                .entry(path.clone())
                .or_insert_with(std::sync::Weak::new)
                .upgrade()
                .unwrap_or_else(|| {
                    let lock = Arc::new(AsyncRwLock::new(()));
                    locks.insert(path.clone(), Arc::downgrade(&lock));
                    lock
                })
        };

        Ok(PathInvalidationGuard {
            path: path.clone(),
            locks: Arc::clone(&self.invalidating_paths),
            path_lock: Some(Arc::clone(&lock)),
            lock: Some(lock.write_owned().await?),
        })
    }
}
impl Drop for FileCache {
    fn drop(&mut self) {
        self.stop_sync_worker.store(true, Ordering::Relaxed);
    }
}

#[cfg(test)]
pub(crate) fn build_test_file_cache() -> Arc<FileCache> {
    use futures::executor;

    let temp_dir = tempfile::tempdir()
        .expect("Failed to create temporary directory for test FileCache")
        .keep();
    let cache = FileCache::new(
        FILE_CACHE_MAX_SIZE,
        FILE_CACHE_TIME_TO_LIVE,
        FILE_CACHE_SYNC_INTERVAL,
    );
    executor::block_on(async {
        let backend = (Backend::builder().local_data_path(temp_dir).try_build())
            .await
            .expect("Failed to initialise test FileCache backend");
        cache.set_storage_backend(backend).await;
    });
    Arc::new(cache)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    use futures::executor;
    use mockall::mock;
    use std::fs;
    use std::io::Write;

    use rstest::*;
    use std::io::Read;

    mock! {
        pub StorageBackend {}

        #[async_trait::async_trait]
        impl crate::backend::StorageBackend for StorageBackend {
            fn path(&self) -> &PathBuf;
            async fn rename(&self, from: &std::path::Path, to: &std::path::Path) -> std::io::Result<()>;
            async fn remove(&self, path: &std::path::Path) -> std::io::Result<()>;
            async fn remove_dir_all(&self, path: &std::path::Path) -> std::io::Result<()>;
            async fn create_dir_all(&self, path: &std::path::Path) -> std::io::Result<()>;
            async fn read_dir(&self, path: &std::path::Path) -> std::io::Result<Vec<PathBuf>>;
            async fn try_exists(&self, path: &std::path::Path) -> std::io::Result<bool>;
            async fn upload(&self, path: &std::path::Path) -> std::io::Result<()>;
            async fn download(&self, path: &std::path::Path) -> std::io::Result<()>;
            async fn update_local_cache(&self, path: &std::path::Path, mode: &AccessMode) -> std::io::Result<()>;
            async fn invalidate_locally_cached_files(&self) -> Vec<PathBuf>;
            async fn remove_from_local_cache_if_unused(&self, path: &std::path::Path) -> std::io::Result<bool>;
            async fn get_stats(&self, path: &std::path::Path) -> std::io::Result<Option<crate::backend::ObjectMetadata>>;
            async fn remove_from_local_cache(&self, path: &std::path::Path) -> std::io::Result<()>;
        }
    }

    fn build_backend(configure: impl FnOnce(&mut MockStorageBackend)) -> Backend {
        let mut backend = MockStorageBackend::new();
        configure(&mut backend);
        Backend::from_backend(Box::new(backend))
    }

    fn expect_path(mock: &mut MockStorageBackend, root: &PathBuf, times: usize) {
        mock.expect_path().return_const(root.clone()).times(times);
    }

    fn expect_missing_download(mock: &mut MockStorageBackend, path: &PathBuf, times: usize) {
        let expected = path.clone();
        mock.expect_download()
            .withf(move |path| path == expected.as_path())
            .returning(|_| Err(crate::backend::remote_object_not_found("test object")))
            .times(times);
    }

    fn expect_upload(mock: &mut MockStorageBackend, path: &PathBuf, times: usize) {
        let expected = path.clone();
        mock.expect_upload()
            .withf(move |path| path == expected.as_path())
            .returning(|_| Ok(()))
            .times(times);
    }

    fn expect_update_local_cache(
        mock: &mut MockStorageBackend,
        path: &PathBuf,
        mode: AccessMode,
        times: usize,
    ) {
        let expected = path.clone();
        mock.expect_update_local_cache()
            .withf(move |path, mode_arg| path == expected.as_path() && mode_arg == &mode)
            .returning(|_, _| Ok(()))
            .times(times);
    }

    fn expect_remove(mock: &mut MockStorageBackend, path: &PathBuf, times: usize) {
        let expected = path.clone();
        mock.expect_remove()
            .withf(move |path| path == expected.as_path())
            .returning(|path| std::fs::remove_file(path))
            .times(times);
    }

    fn expect_remove_dir_all(mock: &mut MockStorageBackend, path: &PathBuf, times: usize) {
        let expected = path.clone();
        mock.expect_remove_dir_all()
            .withf(move |path| path == expected.as_path())
            .returning(|path| std::fs::remove_dir_all(path))
            .times(times);
    }

    fn expect_remove_from_local_cache(mock: &mut MockStorageBackend, path: &PathBuf, times: usize) {
        let expected = path.clone();
        mock.expect_remove_from_local_cache()
            .withf(move |path| path == expected.as_path())
            .returning(|_| Ok(()))
            .times(times);
    }

    fn build_cache(backend: Backend) -> FileCache {
        let cache = FileCache::new(2, Duration::from_millis(100), Duration::from_millis(100));
        executor::block_on(async {
            cache.set_storage_backend(backend).await;
        });
        cache.stop_sync_worker.store(true, Ordering::Relaxed);
        cache
    }

    #[rstest]
    #[tokio::test]
    async fn discarding_busy_file_does_not_block_unrelated_reads(tmp_dir: PathBuf) {
        let cache = FileCache::with_local_backend(tmp_dir.clone())
            .await
            .unwrap();
        let busy_path = tmp_dir.join("busy.blk");
        let unrelated_path = tmp_dir.join("tokens.json");

        {
            let mut file = cache
                .write_or_create(&busy_path, SeekFrom::Start(0))
                .await
                .unwrap();
            file.write_all(b"block data").unwrap();
        }

        let busy_guard = cache.read(&busy_path, SeekFrom::Start(0)).await.unwrap();
        let discard_cache = Arc::clone(&cache);
        let discard =
            tokio::spawn(async move { discard_cache.discard_recursive(&busy_path).await });

        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(!discard.is_finished());

        tokio::time::timeout(Duration::from_millis(100), async {
            cache
                .write_or_create(&unrelated_path, SeekFrom::Start(0))
                .await
        })
        .await
        .expect("unrelated cache reads must not wait for invalidation")
        .unwrap();

        drop(busy_guard);
        discard.await.unwrap().unwrap();
    }

    #[rstest]
    #[tokio::test]
    async fn evict_removes_cached_descriptor_without_removing_file(tmp_dir: PathBuf) {
        let cache = FileCache::with_local_backend(tmp_dir.clone())
            .await
            .unwrap();
        let path = tmp_dir.join("replacement.blk");
        {
            let mut file = cache
                .write_or_create(&path, SeekFrom::Start(0))
                .await
                .unwrap();
            file.write_all(b"replacement").unwrap();
        }

        cache.evict(&path).await.unwrap();

        assert!(path.exists());
        assert!(cache.cache.read().await.unwrap().get(&path).is_none());
    }

    #[cfg(any())]
    mod removed_batch_tests {
        use super::*;

        #[rstest]
        #[tokio::test]
        async fn batch_locally_syncs_before_explicit_publication(tmp_dir: PathBuf) {
            let scope = tmp_dir.join("entry");
            let file_path = scope.join("blocks.idx");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                mock.expect_create_dir_all().returning(|path| {
                    fs::create_dir_all(path)?;
                    Ok(())
                });
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                mock.expect_invalidate_locally_cached_files()
                    .returning(Vec::new)
                    .times(1);
                expect_upload(mock, &file_path, 1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();
            {
                let mut file = cache
                    .write_or_create_in_batch(&token, &file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file.write_all(b"index").unwrap();
            }

            cache.force_sync_all().await.unwrap();
            assert!(!cache
                .cache
                .read()
                .await
                .unwrap()
                .get(&file_path)
                .unwrap()
                .read()
                .await
                .unwrap()
                .is_synced());

            assert!(cache
                .cache
                .read()
                .await
                .unwrap()
                .get(&file_path)
                .unwrap()
                .read()
                .await
                .unwrap()
                .is_locally_synced());

            assert_eq!(
                cache
                    .cache
                    .read()
                    .await
                    .unwrap()
                    .get(&file_path)
                    .unwrap()
                    .write()
                    .await
                    .unwrap()
                    .sync_all()
                    .await
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::PermissionDenied
            );
            batch.sync_file(&file_path).await.unwrap();
            assert!(cache
                .cache
                .read()
                .await
                .unwrap()
                .get(&file_path)
                .unwrap()
                .read()
                .await
                .unwrap()
                .is_synced());
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn batch_defers_remote_delete_until_sync_all(tmp_dir: PathBuf) {
            let scope = tmp_dir.join("entry");
            let file_path = scope.join("old.blk");
            fs::create_dir_all(&scope).unwrap();
            fs::write(&file_path, b"old").unwrap();
            let backend = build_backend(|mock| {
                let expected = file_path.clone();
                mock.expect_remove()
                    .withf(move |path| path == expected.as_path())
                    .returning(|_| Ok(()))
                    .times(1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();

            cache.remove_in_batch(&token, &file_path).await.unwrap();
            assert!(!file_path.exists());

            batch.sync_all().await.unwrap();
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn batch_rejects_directory_operations_affecting_owned_files(tmp_dir: PathBuf) {
            let scope = tmp_dir.join("entry");
            let file_path = scope.join("blocks.idx");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                mock.expect_create_dir_all().returning(|path| {
                    fs::create_dir_all(path)?;
                    Ok(())
                });
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();
            drop(
                cache
                    .write_or_create_in_batch(&token, &file_path, SeekFrom::Start(0))
                    .await
                    .unwrap(),
            );

            let err = cache.remove_dir(&scope).await.unwrap_err();
            assert_eq!(
                err,
                internal_server_error!(
                    "Cannot modify {} because it affects an active file batch",
                    scope.display()
                )
            );
            batch.sync_all().await.unwrap();
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn batch_rejects_commit_with_pending_upload(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("blocks.idx");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();

            drop(
                cache
                    .write_or_create_in_batch(&token, &file_path, SeekFrom::Start(0))
                    .await
                    .unwrap(),
            );

            assert_eq!(
                batch.commit().await.unwrap_err(),
                internal_server_error!("Cannot commit file batch with pending remote mutations")
            );
            batch.sync_all().await.unwrap();
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn failed_batch_upload_blocks_commit(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("blocks.idx");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                mock.expect_upload()
                    .returning(|_| Err(std::io::Error::from(ErrorKind::Other)))
                    .times(1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();
            {
                let mut file = cache
                    .write_or_create_in_batch(&token, &file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file.write_all(b"index").unwrap();
            }

            assert_eq!(
                batch.sync_file(&file_path).await.err().unwrap(),
                internal_server_error!("other error")
            );
            assert_eq!(
                batch.commit().await.unwrap_err(),
                internal_server_error!(
                    "Cannot commit failed file batch; retry synchronization first"
                )
            );
        }

        #[rstest]
        #[tokio::test]
        async fn batch_rejects_path_owned_by_competing_batch(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("blocks.idx");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
            });
            let cache = build_cache(backend);
            let first_batch = cache.begin_batch().await.unwrap();
            let second_batch = cache.begin_batch().await.unwrap();

            drop(
                cache
                    .write_or_create_in_batch(&first_batch.token(), &file_path, SeekFrom::Start(0))
                    .await
                    .unwrap(),
            );

            assert_eq!(
                cache
                    .write_or_create_in_batch(&second_batch.token(), &file_path, SeekFrom::Start(0))
                    .await
                    .err()
                    .unwrap(),
                internal_server_error!(
                    "File {} is owned by another active file batch",
                    file_path.display()
                )
            );
        }

        #[rstest]
        #[tokio::test]
        async fn batch_rejects_stale_token(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("blocks.idx");
            let cache = build_cache(build_backend(|_mock| {}));
            let mut batch = cache.begin_batch().await.unwrap();
            let stale_token = batch.token();
            batch.commit().await.unwrap();

            assert_eq!(
                cache
                    .write_or_create_in_batch(&stale_token, &file_path, SeekFrom::Start(0))
                    .await
                    .err()
                    .unwrap(),
                internal_server_error!("File batch is no longer active")
            );
        }

        #[rstest]
        #[tokio::test]
        async fn batch_syncs_dirty_file_evicted_from_cache(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("blocks.idx");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 2);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                expect_upload(mock, &file_path, 1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();
            {
                let mut file = cache
                    .write_or_create_in_batch(&token, &file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file.write_all(b"index").unwrap();
            }
            cache.cache.write().await.unwrap().remove(&file_path);

            batch.sync_file(&file_path).await.unwrap();
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn batch_sync_releases_cache_lock_while_waiting_for_file(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("blocks.idx");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                expect_upload(mock, &file_path, 1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();
            let mut file = cache
                .write_or_create_in_batch(&token, &file_path, SeekFrom::Start(0))
                .await
                .unwrap();
            file.write_all(b"index").unwrap();

            let sync = tokio::spawn({
                let file_path = file_path.clone();
                async move {
                    batch.sync_file(&file_path).await.unwrap();
                    batch
                }
            });
            tokio::task::yield_now().await;

            let cache_guard = tokio::time::timeout(Duration::from_millis(100), cache.cache.write())
                .await
                .expect("file synchronization retained the cache read lock")
                .unwrap();
            drop(cache_guard);

            drop(file);
            let mut batch = sync.await.unwrap();
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn batch_ignores_missing_file_from_stale_upload_snapshot(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("stale.wal");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 2);
                expect_missing_download(mock, &file_path, 2);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                expect_remove(mock, &file_path, 1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();
            drop(
                cache
                    .write_or_create_in_batch(&token, &file_path, SeekFrom::Start(0))
                    .await
                    .unwrap(),
            );
            let stale_version = cache
                .batches
                .read()
                .await
                .unwrap()
                .active
                .get(&token.id)
                .unwrap()
                .dirty_files[&file_path];

            cache.remove_in_batch(&token, &file_path).await.unwrap();

            batch
                .sync_path(&file_path, Some(stale_version))
                .await
                .unwrap();
            batch.sync_deletes().await.unwrap();
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn batch_ignores_not_found_for_deferred_delete(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("old.blk");
            fs::write(&file_path, b"old").unwrap();
            let backend = build_backend(|mock| {
                mock.expect_remove()
                    .returning(|_| Err(std::io::Error::from(ErrorKind::NotFound)))
                    .times(1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();

            cache.remove_in_batch(&token, &file_path).await.unwrap();
            batch.sync_all().await.unwrap();
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn failed_deferred_delete_blocks_commit(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("old.blk");
            fs::write(&file_path, b"old").unwrap();
            let backend = build_backend(|mock| {
                mock.expect_remove()
                    .returning(|_| Err(std::io::Error::from(ErrorKind::PermissionDenied)))
                    .times(1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();

            cache.remove_in_batch(&token, &file_path).await.unwrap();
            assert_eq!(
                batch.sync_all().await.err().unwrap(),
                internal_server_error!("permission denied")
            );
            assert_eq!(
                batch.commit().await.unwrap_err(),
                internal_server_error!(
                    "Cannot commit failed file batch; retry synchronization first"
                )
            );
        }

        #[rstest]
        #[tokio::test]
        async fn batch_releases_claim_after_failed_file_open(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("missing").join("blocks.idx");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                mock.expect_create_dir_all()
                    .returning(|_| Err(std::io::Error::from(ErrorKind::PermissionDenied)))
                    .times(1);
            });
            let cache = build_cache(backend);
            let batch = cache.begin_batch().await.unwrap();

            assert_eq!(
                cache
                    .write_or_create_in_batch(&batch.token(), &file_path, SeekFrom::Start(0))
                    .await
                    .err()
                    .unwrap(),
                internal_server_error!("permission denied")
            );
            assert!(!cache
                .batches
                .read()
                .await
                .unwrap()
                .path_owners
                .contains_key(&file_path));
        }

        #[rstest]
        #[tokio::test]
        async fn batch_keeps_pending_delete_after_local_delete_failure(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("not-a-file.blk");
            fs::create_dir(&file_path).unwrap();
            let backend = build_backend(|mock| {
                let expected = file_path.clone();
                mock.expect_remove()
                    .withf(move |path| path == expected.as_path())
                    .returning(|_| Ok(()))
                    .times(1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();

            let err = cache.remove_in_batch(&token, &file_path).await.unwrap_err();
            assert_eq!(
                err.status(),
                reduct_base::error::ErrorCode::InternalServerError
            );
            assert!(cache
                .batches
                .read()
                .await
                .unwrap()
                .active
                .get(&token.id)
                .unwrap()
                .pending_deletes
                .contains(&file_path));

            batch.sync_all().await.unwrap();
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn batch_deletes_remote_object_when_local_copy_is_missing(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("evicted.wal");
            let backend = build_backend(|mock| {
                expect_remove(mock, &file_path, 1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();

            cache.remove_in_batch(&token, &file_path).await.unwrap();
            assert!(cache
                .batches
                .read()
                .await
                .unwrap()
                .active
                .get(&token.id)
                .unwrap()
                .pending_deletes
                .contains(&file_path));

            batch.sync_all().await.unwrap();
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn batch_sync_all_retries_failed_upload_and_clears_failed_state(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("blocks.idx");
            let first_upload = Arc::new(AtomicBool::new(true));
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                let first_upload = Arc::clone(&first_upload);
                mock.expect_upload().returning(move |_| {
                    if first_upload.swap(false, Ordering::Relaxed) {
                        Err(std::io::Error::from(ErrorKind::Other))
                    } else {
                        Ok(())
                    }
                });
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();
            {
                let mut file = cache
                    .write_or_create_in_batch(&token, &file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file.write_all(b"index").unwrap();
            }

            assert_eq!(
                batch.sync_all().await.unwrap_err(),
                internal_server_error!("other error")
            );
            assert!(matches!(
                cache
                    .batches
                    .read()
                    .await
                    .unwrap()
                    .active
                    .get(&token.id)
                    .unwrap()
                    .state,
                BatchState::Failed
            ));

            batch.sync_all().await.unwrap();
            assert!(matches!(
                cache
                    .batches
                    .read()
                    .await
                    .unwrap()
                    .active
                    .get(&token.id)
                    .unwrap()
                    .state,
                BatchState::Active
            ));
            batch.commit().await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn batch_commit_releases_cached_file_owner(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("blocks.idx");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                expect_upload(mock, &file_path, 1);
            });
            let cache = build_cache(backend);
            let mut batch = cache.begin_batch().await.unwrap();
            let token = batch.token();
            {
                let mut file = cache
                    .write_or_create_in_batch(&token, &file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file.write_all(b"index").unwrap();
            }

            batch.sync_all().await.unwrap();
            batch.commit().await.unwrap();

            cache
                .cache
                .read()
                .await
                .unwrap()
                .get(&file_path)
                .unwrap()
                .write()
                .await
                .unwrap()
                .sync_all()
                .await
                .unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn batch_sync_file_rejects_stale_and_foreign_paths(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("blocks.idx");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
            });
            let cache = build_cache(backend);

            let mut batch = cache.begin_batch().await.unwrap();
            let mut stale_batch = FileBatch {
                token: batch.token(),
                cache: Arc::clone(&cache.cache),
                backend: Arc::clone(&cache.backend),
                batches: Arc::clone(&cache.batches),
            };
            batch.commit().await.unwrap();
            assert_eq!(
                stale_batch.sync_file(&file_path).await.unwrap_err(),
                internal_server_error!("File batch is no longer active")
            );
            assert_eq!(
                stale_batch.sync_all().await.unwrap_err(),
                internal_server_error!("File batch is no longer active")
            );

            let first_batch = cache.begin_batch().await.unwrap();
            let mut foreign_batch = cache.begin_batch().await.unwrap();
            drop(
                cache
                    .write_or_create_in_batch(&first_batch.token(), &file_path, SeekFrom::Start(0))
                    .await
                    .unwrap(),
            );
            assert_eq!(
                foreign_batch.sync_file(&file_path).await.unwrap_err(),
                internal_server_error!(
                    "File {} is not owned by this file batch",
                    file_path.display()
                )
            );
        }
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_read(tmp_dir: PathBuf) {
        let file_path = tmp_dir.join("test_read.txt");
        let backend = build_backend(|mock| {
            expect_path(mock, &tmp_dir, 1);
            expect_update_local_cache(mock, &file_path, AccessMode::Read, 2);
        });
        let cache = build_cache(backend);
        let mut file = fs::File::create(&file_path).unwrap();
        file.write_all(b"test").unwrap();
        file.sync_all().unwrap();
        drop(file);

        {
            let mut file_ref = cache.read(&file_path, SeekFrom::Start(0)).await.unwrap();
            let mut data = String::new();
            file_ref.read_to_string(&mut data).unwrap();
            assert_eq!(data, "test", "should read from beginning");
        }

        let mut file_ref = cache.read(&file_path, SeekFrom::End(-2)).await.unwrap();
        let mut data = String::new();
        file_ref.read_to_string(&mut data).unwrap();
        assert_eq!(data, "st", "should read last 2 bytes");
    }

    #[rstest]
    #[tokio::test]
    async fn test_write_or_create(tmp_dir: PathBuf) {
        let file_path = tmp_dir.join("test_write_or_create.txt");
        let backend = build_backend(|mock| {
            expect_path(mock, &tmp_dir, 1);
            expect_missing_download(mock, &file_path, 1);
            expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 2);
            expect_upload(mock, &file_path, 2);
        });
        let cache = build_cache(backend);

        {
            let mut file_ref = cache
                .write_or_create(&file_path, SeekFrom::Start(0))
                .await
                .unwrap();
            file_ref.write_all(b"test").unwrap();
            file_ref.sync_all().await.unwrap();
        }

        assert_eq!(
            fs::read(&file_path).unwrap(),
            b"test",
            "should write to file"
        );

        let mut file_ref = cache
            .write_or_create(&file_path, SeekFrom::End(-2))
            .await
            .unwrap();
        file_ref.write_all(b"xx").unwrap();
        file_ref.sync_all().await.unwrap();

        assert_eq!(
            fs::read(&file_path).unwrap(),
            b"texx",
            "should override last 2 bytes"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_remove(tmp_dir: PathBuf) {
        let file_path = tmp_dir.join("test_remove.txt");
        let backend = build_backend(|mock| {
            expect_remove(mock, &file_path, 1);
        });
        let cache = build_cache(backend);
        let mut file = fs::File::create(&file_path).unwrap();
        file.write_all(b"test").unwrap();
        file.sync_all().unwrap();
        drop(file);

        cache.remove(&file_path).await.unwrap();
        assert_eq!(file_path.exists(), false);
    }

    #[rstest]
    #[tokio::test]
    async fn test_remove_used(tmp_dir: PathBuf) {
        let file_path = tmp_dir.join("test_remove_used.txt");
        let backend = build_backend(|mock| {
            expect_path(mock, &tmp_dir, 1);
            expect_missing_download(mock, &file_path, 1);
            expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
        });
        let cache = build_cache(backend);
        let file_path = tmp_dir.join("test_remove_used.txt");
        let _file_guard = cache
            .write_or_create(&file_path, SeekFrom::Start(0))
            .await
            .unwrap();

        let err = cache.remove(&file_path).await.unwrap_err();
        assert_eq!(
            err,
            internal_server_error!(
                "Cannot remove file {} because it is in use",
                file_path.display()
            )
        );

        assert!(file_path.exists());
    }

    #[rstest]
    #[tokio::test]
    async fn test_cache_max_size(tmp_dir: PathBuf) {
        let file_path1 = tmp_dir.join("test_cache_max_size1.txt");
        let file_path2 = tmp_dir.join("test_cache_max_size2.txt");
        let file_path3 = tmp_dir.join("test_cache_max_size3.txt");
        let backend = build_backend(|mock| {
            expect_path(mock, &tmp_dir, 3);
            expect_missing_download(mock, &file_path1, 1);
            expect_missing_download(mock, &file_path2, 1);
            expect_missing_download(mock, &file_path3, 1);
            expect_update_local_cache(mock, &file_path1, AccessMode::ReadWrite, 1);
            expect_update_local_cache(mock, &file_path2, AccessMode::ReadWrite, 1);
            expect_update_local_cache(mock, &file_path3, AccessMode::ReadWrite, 1);
        });
        let cache = build_cache(backend);

        cache
            .write_or_create(&file_path1, SeekFrom::Start(0))
            .await
            .unwrap();
        cache
            .write_or_create(&file_path2, SeekFrom::Start(0))
            .await
            .unwrap();
        cache
            .write_or_create(&file_path3, SeekFrom::Start(0))
            .await
            .unwrap();

        let inner_cache = cache.cache.write().await.unwrap();
        let has_file1 = inner_cache.get(&file_path1).is_some();
        drop(inner_cache);
        assert!(!has_file1);
    }

    #[rstest]
    #[tokio::test]
    async fn test_cache_keeps_entries_with_weak_refs(tmp_dir: PathBuf) {
        let cache = {
            let cache = FileCache::new(1, Duration::from_secs(60), Duration::from_millis(100));
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 2);
                expect_missing_download(mock, &tmp_dir.join("test_cache_keep_weak1.txt"), 1);
                expect_missing_download(mock, &tmp_dir.join("test_cache_keep_weak2.txt"), 1);
                expect_update_local_cache(
                    mock,
                    &tmp_dir.join("test_cache_keep_weak1.txt"),
                    AccessMode::ReadWrite,
                    1,
                );
                expect_update_local_cache(
                    mock,
                    &tmp_dir.join("test_cache_keep_weak2.txt"),
                    AccessMode::ReadWrite,
                    1,
                );
            });
            cache.set_storage_backend(backend).await;
            cache.stop_sync_worker.store(true, Ordering::Relaxed);
            cache
        };

        let file_path1 = tmp_dir.join("test_cache_keep_weak1.txt");
        let weak_ref = cache
            .write_or_create(&file_path1, SeekFrom::Start(0))
            .await
            .unwrap();

        let file_path2 = tmp_dir.join("test_cache_keep_weak2.txt");
        cache
            .write_or_create(&file_path2, SeekFrom::Start(0))
            .await
            .unwrap();

        assert_eq!(cache.cache.read().await.unwrap().len(), 1);
        drop(weak_ref);
    }

    #[rstest]
    #[tokio::test]
    async fn test_cache_ttl(tmp_dir: PathBuf) {
        let file_path1 = tmp_dir.join("test_cache_max_size1.txt");
        let file_path2 = tmp_dir.join("test_cache_max_size2.txt");
        let file_path3 = tmp_dir.join("test_cache_max_size3.txt");
        let backend = build_backend(|mock| {
            expect_path(mock, &tmp_dir, 3);
            expect_missing_download(mock, &file_path1, 1);
            expect_missing_download(mock, &file_path2, 1);
            expect_missing_download(mock, &file_path3, 1);
            expect_update_local_cache(mock, &file_path1, AccessMode::ReadWrite, 1);
            expect_update_local_cache(mock, &file_path2, AccessMode::ReadWrite, 1);
            expect_update_local_cache(mock, &file_path3, AccessMode::ReadWrite, 1);
        });
        let cache = build_cache(backend);

        cache
            .write_or_create(&file_path1, SeekFrom::Start(0))
            .await
            .unwrap();
        cache
            .write_or_create(&file_path2, SeekFrom::Start(0))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(200)).await;

        cache
            .write_or_create(&file_path3, SeekFrom::Start(0))
            .await
            .unwrap(); // should remove the file_path1 descriptor

        let inner_cache = cache.cache.write().await.unwrap();
        assert_eq!(inner_cache.len(), 1);
        assert!(inner_cache.get(&file_path1).is_none());
    }

    #[rstest]
    #[tokio::test]
    async fn test_remove_dir(tmp_dir: PathBuf) {
        let file_path1 = tmp_dir.join("test_remove_dir1.txt");
        let file_path2 = tmp_dir.join("test_remove_dir2.txt");
        let backend = build_backend(|mock| {
            expect_path(mock, &tmp_dir, 2);
            expect_missing_download(mock, &file_path1, 1);
            expect_missing_download(mock, &file_path2, 1);
            expect_update_local_cache(mock, &file_path1, AccessMode::ReadWrite, 1);
            expect_update_local_cache(mock, &file_path2, AccessMode::ReadWrite, 1);
            expect_remove_from_local_cache(mock, &file_path1, 1);
            expect_remove_from_local_cache(mock, &file_path2, 1);
            expect_remove_dir_all(mock, &tmp_dir, 1);
        });
        let cache = build_cache(backend);
        cache
            .write_or_create(&file_path1, SeekFrom::Start(0))
            .await
            .unwrap();
        cache
            .write_or_create(&file_path2, SeekFrom::Start(0))
            .await
            .unwrap();

        cache.remove_dir(&tmp_dir).await.unwrap();

        assert!(!tmp_dir.exists());
    }

    mod insert_file_cached {
        use super::*;

        #[rstest]
        #[tokio::test]
        async fn test_insert_file_cached_file_in_use(
            tmp_dir: PathBuf,
            file_path_1: PathBuf,
            file_path_2: PathBuf,
        ) {
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 2);
            });
            let small_cache = build_small_cache(backend);
            let file = small_cache
                .open_write_file(&file_path_1, false)
                .await
                .unwrap();
            let _guard = file.read().await.unwrap();
            small_cache
                .insert_file_cached(&file_path_1, Arc::clone(&file))
                .await
                .unwrap();

            let file2 = small_cache
                .open_write_file(&file_path_2, false)
                .await
                .unwrap();
            let (discarded, synced) = small_cache
                .insert_file_cached(&file_path_2, file2)
                .await
                .unwrap();

            assert_eq!((discarded, synced), (0, 0));
        }

        #[rstest]
        #[tokio::test]
        async fn test_insert_file_cached_missing_on_disk(
            tmp_dir: PathBuf,
            file_path_1: PathBuf,
            file_path_2: PathBuf,
        ) {
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 2);
            });
            let small_cache = build_small_cache(backend);
            let file = small_cache
                .open_write_file(&file_path_1, false)
                .await
                .unwrap();
            small_cache
                .insert_file_cached(&file_path_1, file)
                .await
                .unwrap();
            fs::remove_file(&file_path_1).unwrap();
            assert!(!file_path_1.exists());

            let file2 = small_cache
                .open_write_file(&file_path_2, false)
                .await
                .unwrap();
            let (discarded, synced) = small_cache
                .insert_file_cached(&file_path_2, file2)
                .await
                .unwrap();

            assert_eq!((discarded, synced), (1, 0));
        }

        #[rstest]
        #[tokio::test]
        async fn test_insert_file_cached_no_sync_needed(
            tmp_dir: PathBuf,
            file_path_1: PathBuf,
            file_path_2: PathBuf,
        ) {
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 2);
            });
            let small_cache = build_small_cache(backend);
            let file = small_cache
                .open_write_file(&file_path_1, false)
                .await
                .unwrap();
            small_cache
                .insert_file_cached(&file_path_1, file)
                .await
                .unwrap();

            let file2 = small_cache
                .open_write_file(&file_path_2, false)
                .await
                .unwrap();
            let (discarded, synced) = small_cache
                .insert_file_cached(&file_path_2, file2)
                .await
                .unwrap();

            assert_eq!((discarded, synced), (1, 0));
        }

        #[rstest]
        #[tokio::test]
        async fn test_insert_file_cached_read_mode(
            tmp_dir: PathBuf,
            file_path_1: PathBuf,
            file_path_2: PathBuf,
        ) {
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 2);
            });
            let small_cache = build_small_cache(backend);
            let file = small_cache.open_read_file(&file_path_1).await.unwrap();
            small_cache
                .insert_file_cached(&file_path_1, file)
                .await
                .unwrap();

            let file2 = small_cache
                .open_write_file(&file_path_2, false)
                .await
                .unwrap();
            let (discarded, synced) = small_cache
                .insert_file_cached(&file_path_2, file2)
                .await
                .unwrap();

            assert_eq!((discarded, synced), (1, 0));
        }

        #[rstest]
        #[tokio::test]
        async fn test_insert_file_cached_sync_unsynced_file(
            tmp_dir: PathBuf,
            file_path_1: PathBuf,
            file_path_2: PathBuf,
        ) {
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 2);
                expect_upload(mock, &file_path_1, 1);
            });
            let small_cache = build_small_cache(backend);
            let file = small_cache
                .open_write_file(&file_path_1, false)
                .await
                .unwrap();
            // Write to the file to make it unsynced
            file.write().await.unwrap().write_all(b"new data").unwrap();
            small_cache
                .insert_file_cached(&file_path_1, file)
                .await
                .unwrap();

            let file2 = small_cache
                .open_write_file(&file_path_2, false)
                .await
                .unwrap();
            let (discarded, synced) = small_cache
                .insert_file_cached(&file_path_2, file2)
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;

            assert_eq!((discarded, synced), (1, 1));
        }

        fn build_small_cache(backend: Backend) -> FileCache {
            let cache = FileCache::new(1, Duration::from_secs(60), Duration::from_secs(60));
            executor::block_on(async {
                cache.set_storage_backend(backend).await;
            });
            cache.stop_sync_worker.store(true, Ordering::Relaxed);
            cache
        }

        #[fixture]
        fn file_path_1(tmp_dir: PathBuf) -> PathBuf {
            let path = tmp_dir.join("test_file_1.txt");
            fs::write(&path, b"test").unwrap();
            path
        }

        #[fixture]
        fn file_path_2(tmp_dir: PathBuf) -> PathBuf {
            let path = tmp_dir.join("test_file_2.txt");
            fs::write(&path, b"test").unwrap();
            path
        }
    }

    mod sync_rw_and_unused_files {
        use super::*;
        use std::io::ErrorKind;

        struct GatedUploadBackend {
            path: PathBuf,
            started: tokio::sync::mpsc::UnboundedSender<PathBuf>,
            permits: Arc<tokio::sync::Semaphore>,
            first: AtomicBool,
        }

        #[async_trait::async_trait]
        impl crate::backend::StorageBackend for GatedUploadBackend {
            fn path(&self) -> &PathBuf {
                &self.path
            }

            async fn upload(&self, path: &Path) -> std::io::Result<()> {
                let fail = self.first.swap(false, Ordering::SeqCst);
                self.started.send(path.to_path_buf()).unwrap();
                self.permits.acquire().await.unwrap().forget();
                if fail {
                    Err(std::io::Error::from(ErrorKind::PermissionDenied))
                } else {
                    Ok(())
                }
            }

            async fn update_local_cache(&self, _: &Path, _: &AccessMode) -> std::io::Result<()> {
                Ok(())
            }

            async fn invalidate_locally_cached_files(&self) -> Vec<PathBuf> {
                Vec::new()
            }

            async fn rename(&self, _: &Path, _: &Path) -> std::io::Result<()> {
                unreachable!()
            }
            async fn remove(&self, _: &Path) -> std::io::Result<()> {
                unreachable!()
            }
            async fn remove_dir_all(&self, _: &Path) -> std::io::Result<()> {
                unreachable!()
            }
            async fn create_dir_all(&self, _: &Path) -> std::io::Result<()> {
                unreachable!()
            }
            async fn read_dir(&self, _: &Path) -> std::io::Result<Vec<PathBuf>> {
                unreachable!()
            }
            async fn try_exists(&self, _: &Path) -> std::io::Result<bool> {
                unreachable!()
            }
            async fn download(&self, _: &Path) -> std::io::Result<()> {
                unreachable!()
            }
            async fn remove_from_local_cache_if_unused(&self, _: &Path) -> std::io::Result<bool> {
                unreachable!()
            }
            async fn get_stats(&self, _: &Path) -> std::io::Result<Option<ObjectMetadata>> {
                unreachable!()
            }
            async fn remove_from_local_cache(&self, _: &Path) -> std::io::Result<()> {
                unreachable!()
            }
        }

        #[rstest]
        #[tokio::test]
        async fn scheduled_sync_limits_concurrent_uploads_and_drains_after_failure(
            tmp_dir: PathBuf,
        ) {
            use std::task::Poll;

            let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
            let permits = Arc::new(tokio::sync::Semaphore::new(0));
            let backend = Backend::from_backend(Box::new(GatedUploadBackend {
                path: tmp_dir.clone(),
                started: started_tx,
                permits: Arc::clone(&permits),
                first: AtomicBool::new(true),
            }));
            let cache = FileCache::new(8, Duration::from_secs(60), Duration::from_secs(60));
            cache.stop_sync_worker();
            cache.set_storage_backend(backend).await;
            let paths: Vec<_> = (0..6).map(|i| tmp_dir.join(format!("{i}.txt"))).collect();
            for path in &paths {
                fs::write(path, b"existing").unwrap();
                cache
                    .write_or_create(path, SeekFrom::Start(0))
                    .await
                    .unwrap()
                    .write_all(b"dirty")
                    .unwrap();
            }

            let interval = Some(Arc::new(RwLock::new(Duration::ZERO)));
            let sync = FileCache::sync_rw_and_unused_files(
                &cache.read_only,
                &cache.backend,
                &cache.cache,
                &cache.pending_accesses,
                &interval,
            );
            futures::pin_mut!(sync);
            assert!(matches!(futures::poll!(sync.as_mut()), Poll::Pending));
            let first = started_rx.try_recv().unwrap();
            for _ in 1..4 {
                started_rx.try_recv().expect("four uploads must start");
            }
            assert!(started_rx.try_recv().is_err(), "fifth upload started early");

            permits.add_permits(1);
            assert!(matches!(futures::poll!(sync.as_mut()), Poll::Pending));
            started_rx
                .try_recv()
                .expect("fifth upload must start after failure");
            assert!(started_rx.try_recv().is_err(), "sixth upload started early");

            permits.add_permits(5);
            sync.await.unwrap();
            started_rx.try_recv().expect("sixth upload must start");
            assert!(started_rx.try_recv().is_err());
            for path in paths {
                let file = cache
                    .cache
                    .read()
                    .await
                    .unwrap()
                    .get(&path)
                    .unwrap()
                    .clone();
                assert_eq!(file.read().await.unwrap().is_synced(), path != first);
            }
        }

        #[rstest]
        #[tokio::test]
        async fn force_sync_limits_concurrency_and_drains_all_candidates_after_failure(
            tmp_dir: PathBuf,
        ) {
            use std::task::Poll;

            let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
            let permits = Arc::new(tokio::sync::Semaphore::new(0));
            let backend = Backend::from_backend(Box::new(GatedUploadBackend {
                path: tmp_dir.clone(),
                started: started_tx,
                permits: Arc::clone(&permits),
                first: AtomicBool::new(true),
            }));
            let count = FILE_CACHE_SYNC_BATCH_SIZE + 3;
            let cache = FileCache::new(count, Duration::from_secs(60), Duration::from_secs(60));
            cache.stop_sync_worker();
            cache.set_storage_backend(backend).await;
            let paths: Vec<_> = (0..count)
                .map(|i| tmp_dir.join(format!("{i}.txt")))
                .collect();
            for path in &paths {
                fs::write(path, b"existing").unwrap();
                cache
                    .write_or_create(path, SeekFrom::Start(0))
                    .await
                    .unwrap()
                    .write_all(b"dirty")
                    .unwrap();
            }

            let sync = cache.force_sync_all();
            futures::pin_mut!(sync);
            tokio::task::yield_now().await;
            assert!(matches!(futures::poll!(sync.as_mut()), Poll::Pending));
            let failed = started_rx.try_recv().unwrap();
            for _ in 1..FILE_CACHE_SYNC_CONCURRENCY {
                started_rx
                    .try_recv()
                    .expect("uploads must reach the concurrency limit");
            }
            assert!(
                started_rx.try_recv().is_err(),
                "upload exceeded the concurrency limit"
            );

            permits.add_permits(1);
            assert!(matches!(futures::poll!(sync.as_mut()), Poll::Pending));
            started_rx
                .try_recv()
                .expect("another upload must start after failure");
            assert!(
                started_rx.try_recv().is_err(),
                "upload exceeded the concurrency limit"
            );

            permits.add_permits(count - 1);
            sync.await.unwrap();
            for _ in (FILE_CACHE_SYNC_CONCURRENCY + 1)..count {
                started_rx
                    .try_recv()
                    .expect("every candidate must be attempted");
            }
            assert!(started_rx.try_recv().is_err());
            for path in paths {
                let file = cache
                    .cache
                    .read()
                    .await
                    .unwrap()
                    .get(&path)
                    .unwrap()
                    .clone();
                assert_eq!(file.read().await.unwrap().is_synced(), path != failed);
            }
        }

        #[rstest]
        #[tokio::test]
        async fn force_sync_waits_for_busy_file(tmp_dir: PathBuf) {
            use std::task::Poll;

            let path = tmp_dir.join("busy.txt");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_update_local_cache(mock, &path, AccessMode::ReadWrite, 1);
                mock.expect_invalidate_locally_cached_files()
                    .returning(Vec::new)
                    .times(1);
                expect_upload(mock, &path, 1);
            });
            fs::write(&path, b"existing").unwrap();
            let cache = build_cache(backend);
            let mut file = cache
                .write_or_create(&path, SeekFrom::Start(0))
                .await
                .unwrap();
            file.write_all(b"dirty").unwrap();

            let sync = cache.force_sync_all();
            futures::pin_mut!(sync);
            assert!(matches!(futures::poll!(sync.as_mut()), Poll::Pending));
            assert!(!file.is_synced());
            drop(file);
            sync.await.unwrap();
            let file = cache
                .cache
                .read()
                .await
                .unwrap()
                .get(&path)
                .unwrap()
                .clone();
            assert!(file.read().await.unwrap().is_synced());
        }

        #[rstest]
        #[tokio::test]
        async fn test_sync_unused_files(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("test_sync_rw_and_unused_files.txt");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                mock.expect_invalidate_locally_cached_files()
                    .returning(Vec::new)
                    .times(1);
                expect_upload(mock, &file_path, 1);
            });
            let cache = build_cache(backend);
            {
                let mut file_ref = cache
                    .write_or_create(&file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file_ref.write_all(b"test").unwrap();
            }

            cache.force_sync_all().await.unwrap();
            assert!(cache.cache.write().await.unwrap().get(&file_path).is_some());
        }

        #[rstest]
        #[tokio::test]
        async fn sync_continues_after_upload_failure(tmp_dir: PathBuf) {
            let paths = [tmp_dir.join("failed.txt"), tmp_dir.join("success.txt")];
            for path in &paths {
                fs::write(path, b"existing").unwrap();
            }
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, paths.len());
                for path in &paths {
                    expect_update_local_cache(mock, path, AccessMode::ReadWrite, 1);
                }
                mock.expect_invalidate_locally_cached_files()
                    .returning(Vec::new)
                    .times(1);
                let failed = paths[0].clone();
                mock.expect_upload().times(2).returning(move |path| {
                    if path == failed {
                        Err(std::io::Error::from(ErrorKind::PermissionDenied))
                    } else {
                        Ok(())
                    }
                });
            });
            let cache = build_cache(backend);
            for path in &paths {
                cache
                    .write_or_create(path, SeekFrom::Start(0))
                    .await
                    .unwrap()
                    .write_all(b"dirty")
                    .unwrap();
            }

            cache.force_sync_all().await.unwrap();

            for (path, expected) in paths.iter().zip([false, true]) {
                let file = cache.cache.read().await.unwrap().get(path).unwrap().clone();
                assert_eq!(file.read().await.unwrap().is_synced(), expected);
            }
        }

        #[rstest]
        #[tokio::test(flavor = "multi_thread")]
        async fn test_not_sync_used_files(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("test_not_sync_unused_files.txt");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
            });
            let cache = build_cache(backend);
            {
                let mut file_ref = cache
                    .write_or_create(&file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file_ref.write_all(b"test").unwrap();
            }

            assert!(!cache
                .cache
                .write()
                .await
                .unwrap()
                .get(&file_path)
                .unwrap()
                .read()
                .await
                .unwrap()
                .is_synced());
        }

        #[rstest]
        #[tokio::test]
        async fn skips_file_locked_for_write_when_collecting_sync_candidates(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("test_locked_write_sync_candidate.txt");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                mock.expect_invalidate_locally_cached_files()
                    .returning(Vec::new)
                    .times(1);
            });
            let cache = build_cache(backend);
            {
                let mut file_ref = cache
                    .write_or_create(&file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file_ref.write_all(b"test").unwrap();
            }

            let file = cache
                .cache
                .read()
                .await
                .unwrap()
                .get(&file_path)
                .unwrap()
                .clone();
            let _write_guard = file.write().await.unwrap();
            let sync_interval = Some(Arc::new(RwLock::new(Duration::from_millis(0))));

            FileCache::sync_rw_and_unused_files(
                &cache.read_only,
                &cache.backend,
                &cache.cache,
                &cache.pending_accesses,
                &sync_interval,
            )
            .await
            .unwrap();

            drop(_write_guard);
            assert!(!file.read().await.unwrap().is_synced());
        }

        #[rstest]
        #[tokio::test]
        async fn skips_file_locked_for_read_when_syncing_candidates(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("test_locked_read_sync_candidate.txt");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                mock.expect_invalidate_locally_cached_files()
                    .returning(Vec::new)
                    .times(1);
            });
            let cache = build_cache(backend);
            {
                let mut file_ref = cache
                    .write_or_create(&file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file_ref.write_all(b"test").unwrap();
            }

            let file = cache
                .cache
                .read()
                .await
                .unwrap()
                .get(&file_path)
                .unwrap()
                .clone();
            let _read_guard = file.read().await.unwrap();
            let sync_interval = Some(Arc::new(RwLock::new(Duration::from_millis(0))));

            FileCache::sync_rw_and_unused_files(
                &cache.read_only,
                &cache.backend,
                &cache.cache,
                &cache.pending_accesses,
                &sync_interval,
            )
            .await
            .unwrap();

            drop(_read_guard);
            assert!(!file.read().await.unwrap().is_synced());
        }

        #[rstest]
        #[tokio::test]
        async fn test_remove_invalidated_files(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("test_invalidated_file.txt");
            let backend = build_backend(|mock| {
                let invalidated_path = file_path.clone();
                mock.expect_invalidate_locally_cached_files()
                    .returning(move || vec![invalidated_path.clone()])
                    .times(1);
                let removed_path = file_path.clone();
                mock.expect_remove_from_local_cache_if_unused()
                    .withf(move |path| path == removed_path.as_path())
                    .returning(|path| {
                        std::fs::remove_file(path)?;
                        Ok(true)
                    })
                    .times(1);
            });
            let cache = build_cache(backend);
            fs::write(&file_path, b"test").unwrap();

            cache.force_sync_all().await.unwrap();
            assert!(!file_path.exists(), "invalidated file should be removed");
        }

        #[rstest]
        #[tokio::test]
        async fn continues_after_invalidated_file_sync_fails(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("invalidated_unsynced_file.txt");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                let invalidated_path = file_path.clone();
                mock.expect_invalidate_locally_cached_files()
                    .returning(move || vec![invalidated_path.clone()])
                    .times(1);
                let upload_path = file_path.clone();
                mock.expect_upload()
                    .withf(move |path| path == upload_path.as_path())
                    .returning(|_| Err(std::io::Error::from(ErrorKind::PermissionDenied)))
                    .times(1);
                let retained_path = file_path.clone();
                mock.expect_remove_from_local_cache_if_unused()
                    .withf(move |path| path == retained_path.as_path())
                    .returning(|_| Ok(false))
                    .times(1);
            });
            let cache = build_cache(backend);
            {
                let mut file = cache
                    .write_or_create(&file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file.write_all(b"dirty").unwrap();
            }

            cache.force_sync_all().await.unwrap();

            assert!(file_path.exists());
        }

        #[rstest]
        #[tokio::test]
        async fn keeps_invalidated_file_while_descriptor_is_in_use(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("active_invalidated_file.txt");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_missing_download(mock, &file_path, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::ReadWrite, 1);
                let invalidated_path = file_path.clone();
                mock.expect_invalidate_locally_cached_files()
                    .returning(move || vec![invalidated_path.clone()])
                    .times(1);
            });
            let cache = build_cache(backend);
            let guard = cache
                .write_or_create(&file_path, SeekFrom::Start(0))
                .await
                .unwrap();
            let sync_interval = Some(Arc::new(RwLock::new(Duration::from_millis(0))));

            FileCache::sync_rw_and_unused_files(
                &cache.read_only,
                &cache.backend,
                &cache.cache,
                &cache.pending_accesses,
                &sync_interval,
            )
            .await
            .unwrap();

            assert!(file_path.exists());
            assert!(cache.cache.read().await.unwrap().get(&file_path).is_some());
            drop(guard);
        }

        #[rstest]
        #[tokio::test]
        async fn keeps_invalidated_file_while_descriptor_is_opening(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("opening_invalidated_file.txt");
            fs::write(&file_path, b"test").unwrap();
            let backend = build_backend(|mock| {
                let invalidated_path = file_path.clone();
                mock.expect_invalidate_locally_cached_files()
                    .returning(move || vec![invalidated_path.clone()])
                    .times(1);
            });
            let cache = build_cache(backend);
            let _access_guard =
                FileCache::reserve_access(&cache.pending_accesses, &file_path).unwrap();
            let sync_interval = Some(Arc::new(RwLock::new(Duration::from_millis(0))));

            FileCache::sync_rw_and_unused_files(
                &cache.read_only,
                &cache.backend,
                &cache.cache,
                &cache.pending_accesses,
                &sync_interval,
            )
            .await
            .unwrap();

            assert!(file_path.exists());
        }

        #[rstest]
        #[tokio::test]
        async fn scheduled_sync_processes_only_batch_size(tmp_dir: PathBuf) {
            let file_count = FILE_CACHE_SYNC_BATCH_SIZE + 1;
            let oldest_subset = 10;
            let file_paths: Vec<PathBuf> = (0..file_count)
                .map(|i| tmp_dir.join(format!("test_scheduled_sync_batch_{i}.txt")))
                .collect();

            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, file_count);
                for file_path in &file_paths {
                    expect_missing_download(mock, file_path, 1);
                    expect_update_local_cache(mock, file_path, AccessMode::ReadWrite, 1);
                }
                mock.expect_invalidate_locally_cached_files()
                    .returning(Vec::new)
                    .times(1);
                mock.expect_upload()
                    .returning(|_| Ok(()))
                    .times(FILE_CACHE_SYNC_BATCH_SIZE);
            });

            let cache = FileCache::new(
                file_count + 1,
                Duration::from_secs(60),
                Duration::from_secs(60),
            );
            cache.set_storage_backend(backend).await;
            cache.stop_sync_worker.store(true, Ordering::Relaxed);
            for file_path in &file_paths {
                let mut file_ref = cache
                    .write_or_create(file_path, SeekFrom::Start(0))
                    .await
                    .unwrap();
                file_ref.write_all(b"test").unwrap();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }

            let sync_interval = Some(Arc::new(RwLock::new(Duration::from_millis(0))));
            FileCache::sync_rw_and_unused_files(
                &cache.read_only,
                &cache.backend,
                &cache.cache,
                &cache.pending_accesses,
                &sync_interval,
            )
            .await
            .unwrap();

            for file_path in &file_paths[..oldest_subset] {
                let file = cache
                    .cache
                    .read()
                    .await
                    .unwrap()
                    .get(file_path)
                    .unwrap()
                    .clone();
                assert!(file.read().await.unwrap().is_synced());
            }
        }
    }

    mod test_read_only {
        use super::*;

        #[rstest]
        #[tokio::test]
        async fn test_write(tmp_dir: PathBuf) {
            let file_path = tmp_dir.join("test_read_only_mode.txt");
            let backend = build_backend(|mock| {
                expect_path(mock, &tmp_dir, 1);
                expect_update_local_cache(mock, &file_path, AccessMode::Read, 1);
            });
            let read_only_cache = build_cache(backend);
            read_only_cache.set_read_only(true);
            fs::write(&file_path, b"test").unwrap();

            let mut file = read_only_cache
                .read(&file_path, SeekFrom::Start(0))
                .await
                .unwrap();
            let mut data = String::new();
            file.read_to_string(&mut data).unwrap();
            assert_eq!(data, "test");

            file.write_all(b"new data").unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn test_remove(tmp_dir: PathBuf) {
            let backend = build_backend(|_mock| {});
            let read_only_cache = build_cache(backend);
            read_only_cache.set_read_only(true);
            let file_path = tmp_dir.join("test_remove_in_read_only_mode.txt");
            fs::write(&file_path, b"test").unwrap();

            read_only_cache.remove(&file_path).await.unwrap();

            assert_eq!(
                file_path.exists(),
                true,
                "file should not be removed in read-only mode"
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_rename(tmp_dir: PathBuf) {
            let backend = build_backend(|_mock| {});
            let read_only_cache = build_cache(backend);
            read_only_cache.set_read_only(true);
            let old_file_path = tmp_dir.join("test_rename_in_read_only_mode_old.txt");
            let new_file_path = tmp_dir.join("test_rename_in_read_only_mode_new.txt");

            fs::write(&old_file_path, b"test").unwrap();

            read_only_cache
                .rename(&old_file_path, &new_file_path)
                .await
                .unwrap();

            assert_eq!(
                old_file_path.exists(),
                true,
                "old file should not be renamed in read-only mode"
            );
            assert_eq!(
                new_file_path.exists(),
                false,
                "new file should not be created in read-only mode"
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_create_dir(tmp_dir: PathBuf) {
            let backend = build_backend(|_mock| {});
            let read_only_cache = build_cache(backend);
            read_only_cache.set_read_only(true);
            let dir_path = tmp_dir.join("test_create_dir_in_read_only_mode");

            read_only_cache.create_dir_all(&dir_path).await.unwrap();

            assert_eq!(
                dir_path.exists(),
                false,
                "directory should not be created in read-only mode"
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_remove_dir(tmp_dir: PathBuf) {
            let backend = build_backend(|_mock| {});
            let read_only_cache = build_cache(backend);
            read_only_cache.set_read_only(true);
            let dir_path = tmp_dir.join("test_remove_dir_in_read_only_mode");
            fs::create_dir_all(&dir_path).unwrap();

            read_only_cache.remove_dir(&dir_path).await.unwrap();

            assert_eq!(
                dir_path.exists(),
                true,
                "directory should not be removed in read-only mode"
            );
        }
    }

    #[fixture]
    fn tmp_dir() -> PathBuf {
        tempfile::tempdir().unwrap().keep()
    }
}
