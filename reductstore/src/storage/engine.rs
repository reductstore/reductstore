// Copyright 2021-2026 ReductSoftware UG
// Licensed under the Apache License, Version 2.0
mod read_only;
use crate::cfg::Cfg;
use crate::cfg::InstanceRole;
use crate::core::file_cache::FileCache;
use crate::core::sync::AsyncRwLock;
use crate::core::weak::Weak;
use crate::storage::bucket::Bucket;
use crate::storage::folder_keeper::{DiscoveryDepth, FolderKeeper};
use crate::storage::in_flight::InFlightIoLimiter;
use crate::storage::usage::{BucketSnapshot, UsageCounters, UsageSnapshot};
use futures_util::future::try_join_all;
use log::{debug, error, info, warn};
use reduct_base::error::{ErrorCode, ReductError};
use reduct_base::io::WriteRecord;
use reduct_base::msg::bucket_api::BucketSettings;
use reduct_base::msg::server_api::{BucketInfoList, Defaults, License, ServerInfo};
use reduct_base::{
    conflict, forbidden, internal_server_error, not_found, unprocessable_entity, Labels,
};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::OwnedRwLockWriteGuard;
use tokio::time::sleep;

pub(crate) const MAX_IO_BUFFER_SIZE: usize = 1024 * 512;
pub(crate) const CHANNEL_BUFFER_SIZE: usize = 16;
const BUCKET_DELETION_MAX_ATTEMPTS: usize = 5;
const BUCKET_DELETION_RETRY_BASE_DELAY: Duration = Duration::from_millis(20);
const BUCKET_DELETION_RETRY_MAX_DELAY: Duration = Duration::from_millis(160);

pub struct StorageEngineBuilder {
    cfg: Option<Cfg>,
    license: Option<License>,
    data_path: Option<PathBuf>,
    usage_counters: Option<Arc<UsageCounters>>,
    file_cache: Option<Arc<FileCache>>,
}

impl StorageEngineBuilder {
    pub fn with_cfg(mut self, cfg: Cfg) -> Self {
        self.cfg = Some(cfg);
        self
    }

    /// Share the usage traffic counters with the engine. The same `Arc` is
    /// drained by the usage statistics aggregator. When unset (e.g. in tests),
    /// the engine creates its own counters that nothing drains.
    pub(crate) fn with_usage_counters(mut self, usage_counters: Arc<UsageCounters>) -> Self {
        self.usage_counters = Some(usage_counters);
        self
    }

    pub fn with_license(mut self, license: License) -> Self {
        self.license = Some(license);
        self
    }

    pub fn with_data_path(mut self, data_path: PathBuf) -> Self {
        self.data_path = Some(data_path);
        self
    }

    pub(crate) fn with_file_cache(mut self, file_cache: Arc<FileCache>) -> Self {
        self.file_cache = Some(file_cache);
        self
    }

    pub async fn build(self) -> StorageEngine {
        let cfg = self.cfg.expect("Config must be set");
        let data_path = self.data_path.expect("Data path must be set");
        let io_limiter = InFlightIoLimiter::from_cfg(&cfg);
        let usage_counters = self
            .usage_counters
            .unwrap_or_else(|| Arc::new(UsageCounters::default()));

        let file_cache = match self.file_cache {
            Some(file_cache) => file_cache,
            None => FileCache::with_local_backend(data_path.clone())
                .await
                .expect("Failed to initialize default storage backend"),
        };

        if !file_cache.try_exists(&data_path).await.unwrap_or(false) {
            info!("Folder {:?} doesn't exist. Create it.", data_path);
            file_cache.create_dir_all(&data_path).await.unwrap();
        }

        let data_path = data_path.canonicalize().unwrap();

        // restore buckets
        let time = Instant::now();
        let mut buckets = BTreeMap::new();
        let folder_keeper = FolderKeeper::new_with_depth(
            data_path.clone(),
            &cfg,
            DiscoveryDepth::FirstLevel,
            Arc::clone(&file_cache),
        )
        .await
        .expect("Failed to load folder map");
        for path in folder_keeper
            .list_folders()
            .await
            .expect("Failed to list folders")
        {
            match Bucket::builder()
                .path(path.clone())
                .cfg(cfg.clone())
                .io_limiter(io_limiter.clone())
                .usage_counters(Arc::clone(&usage_counters))
                .file_cache(Arc::clone(&file_cache))
                .restore()
                .await
            {
                Ok(bucket) => {
                    let bucket = Arc::new(bucket);
                    buckets.insert(bucket.name().to_string(), bucket);
                }
                Err(e) => {
                    panic!("Failed to load bucket from {:?}: {}", path, e);
                }
            }
        }

        info!("Load {} bucket(s) in {:?}", buckets.len(), time.elapsed());

        StorageEngine {
            data_path,
            start_time: Instant::now(),
            buckets: Arc::new(AsyncRwLock::new(buckets)),
            license: Arc::new(AsyncRwLock::new(self.license)),
            cfg,
            folder_keeper: Arc::new(folder_keeper),
            io_limiter,
            usage_counters,
            file_cache,
        }
    }
}

/// Storage is the main entry point for the storage service.
pub struct StorageEngine {
    data_path: PathBuf,
    start_time: Instant,
    buckets: Arc<AsyncRwLock<BTreeMap<String, Arc<Bucket>>>>,
    license: Arc<AsyncRwLock<Option<License>>>,
    cfg: Cfg,
    folder_keeper: Arc<FolderKeeper>,
    io_limiter: InFlightIoLimiter,
    /// Usage traffic counters owned by the engine and shared with the usage
    /// statistics logger, which drains them periodically.
    usage_counters: Arc<UsageCounters>,
    pub(crate) file_cache: Arc<FileCache>,
}

#[derive(Copy, Clone, Eq, PartialEq)]
enum BucketMaintenanceMode {
    Compact,
    SyncFs,
}

impl StorageEngine {
    pub fn builder() -> StorageEngineBuilder {
        StorageEngineBuilder {
            cfg: None,
            license: None,
            data_path: None,
            usage_counters: None,
            file_cache: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn cfg(&self) -> &Cfg {
        &self.cfg
    }

    pub(crate) fn file_cache(&self) -> &Arc<FileCache> {
        &self.file_cache
    }

    #[cfg(test)]
    pub(crate) fn usage_counters(&self) -> &Arc<UsageCounters> {
        &self.usage_counters
    }

    async fn reload(&self) -> Result<(), ReductError> {
        // Replica reloading is driven by the launcher background task.
        Ok(())
    }

    /// Update license information reported by the server at runtime.
    pub async fn set_runtime_license(&self, license: License) -> Result<(), ReductError> {
        *self.license.write().await? = Some(license);
        Ok(())
    }

    fn check_mode(&self) -> Result<(), ReductError> {
        if self.cfg.role == InstanceRole::Replica {
            return Err(forbidden!(
                "Cannot perform this operation in read-only mode"
            ));
        }

        Ok(())
    }

    /// Get the reductstore info.
    ///
    /// # Returns
    ///
    /// * `ServerInfo` - The reductstore info or an HTTPError
    ///
    pub async fn info(&self) -> Result<ServerInfo, ReductError> {
        self.reload().await?;

        let mut usage = 0u64;
        let mut oldest_record = u64::MAX;
        let mut latest_record = 0u64;

        let buckets_guard = self.buckets.read().await?;
        let buckets = buckets_guard.values().cloned().collect::<Vec<_>>();
        drop(buckets_guard);
        let bucket_count = buckets.len() as u64;
        let infos = try_join_all(buckets.into_iter().map(|bucket| bucket.info())).await?;

        for info in infos {
            let bucket = info.info;
            usage += bucket.size;
            if bucket.oldest_record != u64::MAX {
                oldest_record = oldest_record.min(bucket.oldest_record);
                latest_record = latest_record.max(bucket.latest_record);
            }
        }

        Ok(ServerInfo {
            version: option_env!("CARGO_PKG_VERSION")
                .unwrap_or("unknown")
                .to_string(),
            instance_name: self.cfg.instance_name.clone(),
            instance_role: self.cfg.role.as_str().to_string(),
            bucket_count,
            usage,
            uptime: self.start_time.elapsed().as_secs(),
            oldest_record,
            latest_record,
            defaults: Defaults {
                bucket: self.cfg.bucket_defaults.clone(),
            },
            license: self.license.read().await?.clone(),
        })
    }

    pub(crate) async fn begin_write(
        &self,
        bucket_name: &str,
        entry_name: &str,
        time: u64,
        content_size: u64,
        content_type: String,
        labels: Labels,
    ) -> Result<Box<dyn WriteRecord + Sync + Send>, ReductError> {
        self.ensure_storage_limit(content_size).await?;
        let bucket = self.get_bucket(bucket_name).await?.upgrade()?;
        // Write traffic is counted at `RecordWriter` creation, alongside reads
        // at `RecordReader` creation.
        let writer = bucket
            .begin_write(entry_name, time, content_size, content_type, labels)
            .await?;
        Ok(writer)
    }

    /// Collect point-in-time usage totals in a single walk over all buckets,
    /// returning the instance aggregate and a per-bucket breakdown.
    pub(crate) async fn usage_snapshot(
        &self,
    ) -> Result<(UsageSnapshot, HashMap<String, BucketSnapshot>), ReductError> {
        let infos = {
            let buckets = self.buckets.read().await?;
            buckets
                .values()
                .map(|bucket| (bucket.name().to_string(), bucket.clone().info()))
                .collect::<Vec<_>>()
        };

        let mut snapshot = UsageSnapshot {
            bucket_count: infos.len() as u64,
            ..UsageSnapshot::default()
        };
        let mut bucket_snapshots = HashMap::new();
        for (name, task) in infos {
            let bucket = task.await?;
            let block_count = bucket
                .entries
                .iter()
                .map(|entry| entry.block_count)
                .sum::<u64>();
            let record_count = bucket
                .entries
                .iter()
                .map(|entry| entry.record_count)
                .sum::<u64>();

            snapshot.storage_bytes += bucket.info.size;
            snapshot.entry_count += bucket.info.entry_count;
            snapshot.block_count += block_count;
            snapshot.record_count += record_count;

            bucket_snapshots.insert(
                name,
                BucketSnapshot {
                    storage_bytes: bucket.info.size,
                    entry_count: bucket.info.entry_count,
                    block_count,
                    record_count,
                },
            );
        }

        Ok((snapshot, bucket_snapshots))
    }

    async fn total_usage(&self) -> Result<u64, ReductError> {
        let buckets = self.buckets.read().await?;
        let infos = buckets
            .values()
            .map(|bucket| bucket.clone().info())
            .collect::<Vec<_>>();

        let mut usage = 0u64;
        for task in infos {
            usage += task.await?.info.size;
        }

        Ok(usage)
    }

    pub(crate) async fn ensure_storage_limit(
        &self,
        incoming_bytes: u64,
    ) -> Result<(), ReductError> {
        let Some(limit) = self.cfg.engine_config.max_storage_size else {
            return Ok(());
        };

        let usage = self.total_usage().await?;
        if usage.saturating_add(incoming_bytes) > limit {
            return Err(internal_server_error!("storage limit exceeded"));
        }

        Ok(())
    }

    /// Creat a new bucket.
    pub(crate) async fn create_bucket(
        &self,
        name: &str,
        settings: BucketSettings,
    ) -> Result<Weak<Bucket>, ReductError> {
        self.check_mode()?;

        check_name_convention(name)?;
        self.create_bucket_internal(name, settings).await
    }

    pub(crate) async fn create_system_bucket(
        &self,
        name: &str,
        settings: BucketSettings,
    ) -> Result<Weak<Bucket>, ReductError> {
        self.check_mode()?;
        self.create_bucket_internal(name, settings).await
    }

    async fn create_bucket_internal(
        &self,
        name: &str,
        settings: BucketSettings,
    ) -> Result<Weak<Bucket>, ReductError> {
        let mut buckets = self.buckets.write().await?;
        if buckets.contains_key(name) {
            return Err(conflict!("Bucket '{}' already exists", name));
        }

        self.folder_keeper.add_folder(name).await?;
        let bucket = Arc::new(
            Bucket::builder()
                .name(name)
                .data_path(self.data_path.clone())
                .settings(settings)
                .cfg(self.cfg.clone())
                .io_limiter(self.io_limiter.clone())
                .usage_counters(Arc::clone(&self.usage_counters))
                .file_cache(Arc::clone(&self.file_cache))
                .build()
                .await?,
        );
        buckets.insert(name.to_string(), Arc::clone(&bucket));

        Ok(bucket.into())
    }

    /// Get a bucket by name
    ///
    /// # Arguments
    ///
    /// * `name` - The name of the bucket
    ///
    /// # Returns
    ///
    /// * `Bucket` - The bucket or an HTTPError
    pub(crate) async fn get_bucket(&self, name: &str) -> Result<Weak<Bucket>, ReductError> {
        self.reload().await?;
        let buckets = self.buckets.read().await?;
        match buckets.get(name) {
            Some(bucket) => {
                bucket.ensure_not_deleting().await?;
                Ok(Arc::clone(bucket).into())
            }
            None => Err(not_found!("Bucket '{}' is not found", name)),
        }
    }

    /// Remove a bucket by name.
    ///
    /// # Arguments
    ///
    /// * `name` - The name of the bucket
    ///
    /// # Returns
    ///
    /// * HTTPError - An error if the bucket doesn't exist
    pub(crate) async fn remove_bucket(&self, name: &str) -> Result<(), ReductError> {
        self.check_mode()?;

        let bucket = {
            let buckets = self.buckets.read().await?;
            buckets
                .get(name)
                .cloned()
                .ok_or_else(|| not_found!("Bucket '{}' is not found", name))?
        };

        if bucket.is_provisioned() {
            return Err(conflict!(
                "Can't remove provisioned bucket '{}'",
                bucket.name()
            ));
        }

        let worker_buckets = Arc::clone(&self.buckets);
        let folder_keeper = Arc::clone(&self.folder_keeper);
        bucket
            .admit_deletion(&self.buckets, name, move |bucket, admission| {
                tokio::spawn(Self::run_bucket_deletion(
                    bucket,
                    Arc::clone(&worker_buckets),
                    Arc::clone(&folder_keeper),
                    admission,
                ))
            })
            .await
    }

    async fn run_bucket_deletion(
        bucket: Arc<Bucket>,
        buckets: Arc<AsyncRwLock<BTreeMap<String, Arc<Bucket>>>>,
        folder_keeper: Arc<FolderKeeper>,
        _maintenance_admission: OwnedRwLockWriteGuard<()>,
    ) -> Result<(), ReductError> {
        let mut retry_delay = BUCKET_DELETION_RETRY_BASE_DELAY;

        for attempt in 1..=BUCKET_DELETION_MAX_ATTEMPTS {
            #[cfg(test)]
            let attempt_result = {
                let injected =
                    if let Some(hook) = bucket.deletion_attempt_hook.read().await?.clone() {
                        hook(attempt).await
                    } else {
                        Ok(())
                    };
                match injected {
                    Ok(()) => Self::remove_bucket_once(&bucket, &buckets, &folder_keeper).await,
                    Err(err) => Err(err),
                }
            };
            #[cfg(not(test))]
            let attempt_result = Self::remove_bucket_once(&bucket, &buckets, &folder_keeper).await;

            match attempt_result {
                Ok(()) => {
                    debug!("Bucket '{}' deletion finished", bucket.name());
                    return Ok(());
                }
                Err(err)
                    if attempt < BUCKET_DELETION_MAX_ATTEMPTS
                        && is_retryable_bucket_deletion_error(&err) =>
                {
                    warn!(
                        "Failed to delete bucket '{}' on attempt {}/{}; retrying in {:?}: {}",
                        bucket.name(),
                        attempt,
                        BUCKET_DELETION_MAX_ATTEMPTS,
                        retry_delay,
                        err
                    );
                    sleep(retry_delay).await;
                    retry_delay = (retry_delay * 2).min(BUCKET_DELETION_RETRY_MAX_DELAY);
                }
                Err(err) => {
                    error!(
                        "Failed to delete bucket '{}' on attempt {}/{}; the bucket remains DELETING and a repeated DELETE can resume cleanup: {}",
                        bucket.name(),
                        attempt,
                        BUCKET_DELETION_MAX_ATTEMPTS,
                        err
                    );
                    return Err(err);
                }
            }
        }

        unreachable!("bucket deletion loop must return on the final attempt")
    }

    async fn remove_bucket_once(
        bucket: &Arc<Bucket>,
        buckets: &Arc<AsyncRwLock<BTreeMap<String, Arc<Bucket>>>>,
        folder_keeper: &Arc<FolderKeeper>,
    ) -> Result<(), ReductError> {
        let name = bucket.name().to_string();
        let path = bucket.path().clone();

        bucket.remove_entries_for_bucket_removal().await?;
        folder_keeper.remove_folder(&name).await?;
        debug!("Bucket '{}' and folder {:?} are removed", name, path);

        let mut buckets = buckets.write().await?;
        if buckets
            .get(&name)
            .is_some_and(|current| Arc::ptr_eq(current, bucket))
        {
            buckets.remove(&name);
        }
        Ok(())
    }

    pub(crate) async fn rename_bucket(
        &self,
        old_name: String,
        new_name: String,
    ) -> Result<(), ReductError> {
        self.check_mode()?;
        check_name_convention(&new_name)?;
        {
            let buckets = self.buckets.read().await?;
            if let Some(bucket) = buckets.get(&new_name) {
                return Err(conflict!("Bucket '{}' already exists", bucket.name()));
            }

            if let Some(bucket) = buckets.get(&old_name) {
                if bucket.is_provisioned() {
                    return Err(conflict!(
                        "Can't rename provisioned bucket '{}'",
                        bucket.name()
                    ));
                }

                bucket.ensure_not_deleting().await?;
                bucket.sync_fs().await?;
            } else {
                Err(not_found!("Bucket '{}' is not found", old_name))?;
            }
        }

        let new_path = self.data_path.join(&new_name);
        let cfg = self.cfg.clone();
        let folder_keeper = self.folder_keeper.clone();

        let mut buckets = self.buckets.write().await?;

        folder_keeper.rename_folder(&old_name, &new_name).await?;

        buckets.remove(&old_name);
        let bucket = Bucket::builder()
            .path(new_path)
            .cfg(cfg)
            .io_limiter(self.io_limiter.clone())
            .usage_counters(Arc::clone(&self.usage_counters))
            .file_cache(Arc::clone(&self.file_cache))
            .restore()
            .await?;
        buckets.insert(new_name.to_string(), Arc::new(bucket));
        debug!("Bucket '{}' is renamed to '{}'", old_name, new_name);
        Ok(())
    }

    pub(crate) async fn get_bucket_list(&self) -> Result<BucketInfoList, ReductError> {
        self.reload().await?;
        let mut buckets = Vec::new();

        let infos = {
            let buckets = self.buckets.read().await?;
            buckets
                .iter()
                .map(|(_, bucket)| bucket.clone().info())
                .collect::<Vec<_>>()
        };

        for task in infos {
            let bucket = task.await?.info;
            buckets.push(bucket);
        }

        Ok(BucketInfoList { buckets })
    }

    #[cfg(test)]
    pub(crate) async fn bucket_list_snapshot(&self) -> Result<Vec<Arc<Bucket>>, ReductError> {
        let buckets = self.buckets.read().await?;
        Ok(buckets.values().cloned().collect())
    }

    pub async fn sync_fs(&self) -> Result<(), ReductError> {
        self.run_bucket_maintenance(BucketMaintenanceMode::SyncFs)
            .await?;
        self.file_cache.force_sync_all().await?;
        Ok(())
    }

    /// Update index from WALs and remove them
    pub async fn compact(&self) -> Result<(), ReductError> {
        self.run_bucket_maintenance(BucketMaintenanceMode::Compact)
            .await
    }

    async fn run_bucket_maintenance(&self, mode: BucketMaintenanceMode) -> Result<(), ReductError> {
        if self.cfg.role == InstanceRole::Replica {
            return Ok(());
        }

        let mut handlers = vec![];
        let buckets = self
            .buckets
            .read()
            .await?
            .values()
            .map(|bucket| Arc::clone(bucket))
            .collect::<Vec<_>>();
        for bucket in buckets {
            handlers.push(tokio::spawn(async move {
                match mode {
                    BucketMaintenanceMode::Compact => bucket.compact().await,
                    BucketMaintenanceMode::SyncFs => bucket.sync_fs().await,
                }
            }));
        }

        let mut first_error = None;
        for handler in handlers {
            match handler.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    let action = match mode {
                        BucketMaintenanceMode::Compact => "compact",
                        BucketMaintenanceMode::SyncFs => "sync",
                    };
                    error!("Failed to {} bucket: {}", action, e);
                    if mode == BucketMaintenanceMode::SyncFs && first_error.is_none() {
                        first_error = Some(e);
                    }
                }
                Err(e) => {
                    error!("Bucket maintenance task did not join cleanly: {}", e);
                    if mode == BucketMaintenanceMode::SyncFs && first_error.is_none() {
                        first_error = Some(internal_server_error!(
                            "Bucket sync task did not join cleanly: {}",
                            e
                        ));
                    }
                }
            }
        }
        if let Some(err) = first_error {
            Err(err)
        } else {
            Ok(())
        }
    }

    pub fn data_path(&self) -> &PathBuf {
        &self.data_path
    }
}

static NAME_CONVENTION_REGEX: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"^[A-Za-z0-9_-]*$").unwrap());

pub(crate) fn check_name_convention(name: &str) -> Result<(), ReductError> {
    if !NAME_CONVENTION_REGEX.is_match(name) {
        return Err(unprocessable_entity!(
            "Bucket or entry name can contain only letters, digests and [-,_] symbols",
        ));
    }
    Ok(())
}

pub(super) fn check_entry_name_convention(name: &str) -> Result<(), ReductError> {
    if name.is_empty()
        || name.starts_with('/')
        || name.ends_with('/')
        || name.split('/').any(|segment| segment.is_empty())
    {
        return Err(unprocessable_entity!(
            "Entry name must be non-empty and must not contain empty path segments",
        ));
    }

    let regex = regex::Regex::new(r"^[A-Za-z0-9_/-]*$").unwrap();
    if regex.is_match(name) {
        return Ok(());
    }

    // Allow system attachment entries that end with `/$meta`.
    if name == "$meta" {
        return Ok(());
    }
    if let Some(parent) = name.strip_suffix("/$meta") {
        if regex.is_match(parent) {
            return Ok(());
        }
    }

    Err(unprocessable_entity!(
        "Entry name can contain only letters, digits and [-,_,/] symbols or end with '/$meta'",
    ))
}

fn is_retryable_bucket_deletion_error(err: &ReductError) -> bool {
    matches!(
        err.status(),
        ErrorCode::ConnectionError | ErrorCode::Timeout | ErrorCode::TooManyRequests
    ) || (err.status() as i16) >= 500
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytes::Bytes;
    use reduct_base::io::ReadRecord;
    use reduct_base::msg::bucket_api::QuotaType;
    use reduct_base::Labels;
    use rstest::{fixture, rstest};
    use std::time::Duration;
    use tempfile::tempdir;

    #[test]
    fn test_check_entry_name_convention_with_meta() {
        assert!(check_entry_name_convention("entry").is_ok());
        assert!(check_entry_name_convention("entry/$meta").is_ok());
        assert!(check_entry_name_convention("x/y/$meta").is_ok());
        assert!(check_entry_name_convention("").is_err());
        assert!(check_entry_name_convention("/entry").is_err());
        assert!(check_entry_name_convention("entry/").is_err());
        assert!(check_entry_name_convention("entry//child").is_err());
        assert!(check_entry_name_convention("entry/$other").is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn test_create_folder() {
        let path = tempdir().unwrap().keep().join("data_path");
        let cfg = Cfg {
            data_path: path.clone(),
            ..Cfg::default()
        };

        assert!(!path.exists());
        let _ = StorageEngine::builder()
            .with_data_path(cfg.data_path.clone())
            .with_cfg(cfg)
            .build()
            .await;
        assert!(path.exists(), "Engine creates a folder if it doesn't exist");
    }

    #[rstest]
    #[tokio::test]
    async fn test_info(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        tokio::time::sleep(Duration::from_secs(1)).await; // uptime is 1 second

        let info = storage.info().await.unwrap();
        assert_eq!(
            info,
            ServerInfo {
                version: env!("CARGO_PKG_VERSION").to_string(),
                instance_name: "unknown".to_string(),
                instance_role: "PRIMARY".to_string(),
                bucket_count: 0,
                usage: 0,
                uptime: 1,
                oldest_record: u64::MAX,
                latest_record: 0,
                defaults: Defaults {
                    bucket: Bucket::defaults(),
                },
                license: None,
            }
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_info_reports_instance_identity(cfg: Cfg) {
        let cfg = Cfg {
            instance_name: "edge-a".to_string(),
            role: InstanceRole::Replica,
            ..cfg
        };
        let storage = StorageEngine::builder()
            .with_data_path(cfg.data_path.clone())
            .with_cfg(cfg)
            .build()
            .await;

        let info = storage.info().await.unwrap();
        assert_eq!(info.instance_name, "edge-a");
        assert_eq!(info.instance_role, "REPLICA");
    }

    #[rstest]
    #[tokio::test]
    async fn test_info_reports_bucket_defaults(cfg: Cfg) {
        let bucket_defaults = BucketSettings {
            max_block_size: Some(1_000_000),
            quota_type: Some(QuotaType::FIFO),
            quota_size: Some(10_000_000),
            max_block_records: Some(10),
        };
        let cfg = Cfg {
            bucket_defaults: bucket_defaults.clone(),
            ..cfg
        };
        let storage = StorageEngine::builder()
            .with_data_path(cfg.data_path.clone())
            .with_cfg(cfg)
            .build()
            .await;

        assert_eq!(
            storage.info().await.unwrap().defaults.bucket,
            bucket_defaults
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_storage_limit_exceeded(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        let bucket = storage
            .create_bucket("test-limit", BucketSettings::default())
            .await
            .unwrap()
            .upgrade_and_unwrap();

        let mut writer = bucket
            .begin_write("entry", 1, 10, "text/plain".to_string(), Labels::new())
            .await
            .unwrap();
        writer
            .send(Ok(Some(Bytes::from("0123456789"))))
            .await
            .unwrap();
        writer.send(Ok(None)).await.unwrap();

        let mut cfg = storage.cfg.clone();
        cfg.engine_config.max_storage_size = Some(1);
        let limited = Arc::new(
            StorageEngine::builder()
                .with_data_path(storage.data_path.clone())
                .with_cfg(cfg)
                .build()
                .await,
        );

        let err = limited
            .begin_write(
                "test-limit",
                "entry-2",
                2,
                1,
                "text/plain".to_string(),
                Labels::new(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(
            err.status(),
            reduct_base::error::ErrorCode::InternalServerError
        );
        assert_eq!(err.message, "storage limit exceeded");

        let record = limited
            .get_bucket("test-limit")
            .await
            .unwrap()
            .upgrade_and_unwrap()
            .begin_read("entry", 1)
            .await
            .unwrap();
        assert_eq!(record.meta().content_length(), 10);
    }

    #[rstest]
    #[tokio::test]
    async fn test_info_ignores_empty_parent_entries_for_oldest_record(
        #[future] storage: Arc<StorageEngine>,
    ) {
        let storage = storage.await;
        let bucket = storage
            .create_bucket("test", BucketSettings::default())
            .await
            .unwrap()
            .upgrade_and_unwrap();
        bucket.get_or_create_entry("a").await.unwrap();

        let mut writer = bucket
            .begin_write("a/b", 1000, 4, "text/plain".to_string(), Labels::new())
            .await
            .unwrap();
        writer.send(Ok(Some(Bytes::from("data")))).await.unwrap();
        writer.send(Ok(None)).await.unwrap();

        let info = storage.info().await.unwrap();
        assert_eq!(info.oldest_record, 1000);
        assert_eq!(info.latest_record, 1000);
        assert_eq!(info.bucket_count, 1);
    }

    #[rstest]
    #[tokio::test]
    async fn test_license_info(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        let license = License {
            licensee: "ReductSoftware UG".to_string(),
            invoice: "2021-0001".to_string(),
            expiry_date: chrono::Utc::now(),
            plan: "Enterprise".to_string(),
            device_number: 100,
            disk_quota: 100,
            fingerprint: "fingerprint".to_string(),
        };

        let cfg = Cfg {
            data_path: storage.data_path.clone(),
            ..Cfg::default()
        };
        let storage = Arc::new(
            StorageEngine::builder()
                .with_data_path(cfg.data_path.clone())
                .with_cfg(cfg)
                .with_license(license.clone())
                .build()
                .await,
        );
        assert_eq!(storage.info().await.unwrap().license, Some(license));

        let subscription_license = License {
            licensee: "Subscription".to_string(),
            invoice: "lic-123".to_string(),
            expiry_date: chrono::Utc::now(),
            plan: "Unlimited".to_string(),
            device_number: 0,
            disk_quota: 0,
            fingerprint: String::new(),
        };
        storage
            .set_runtime_license(subscription_license.clone())
            .await
            .unwrap();
        assert_eq!(
            storage.info().await.unwrap().license,
            Some(subscription_license)
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_usage_snapshot(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        for bucket_name in ["snap-1", "snap-2"] {
            let bucket = storage
                .create_bucket(bucket_name, BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            let mut writer = bucket
                .begin_write("entry", 1, 10, "text/plain".to_string(), Labels::new())
                .await
                .unwrap();
            writer
                .send(Ok(Some(Bytes::from("0123456789"))))
                .await
                .unwrap();
            writer.send(Ok(None)).await.unwrap();
        }

        let (snapshot, bucket_snapshots) = storage.usage_snapshot().await.unwrap();
        assert_eq!(snapshot.bucket_count, 2);
        assert_eq!(snapshot.entry_count, 2);
        assert_eq!(snapshot.block_count, 2);
        assert_eq!(snapshot.record_count, 2);
        assert!(snapshot.storage_bytes > 0);

        assert_eq!(bucket_snapshots.len(), 2);
        let snap_1 = bucket_snapshots.get("snap-1").unwrap();
        assert_eq!(snap_1.entry_count, 1);
        assert_eq!(snap_1.block_count, 1);
        assert_eq!(snap_1.record_count, 1);
        assert!(snap_1.storage_bytes > 0);
    }

    #[rstest]
    #[tokio::test]
    async fn test_usage_counters_track_writes_and_reads(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        storage
            .create_bucket("test", BucketSettings::default())
            .await
            .unwrap();

        let mut writer = storage
            .begin_write(
                "test",
                "entry",
                1,
                10,
                "text/plain".to_string(),
                Labels::new(),
            )
            .await
            .unwrap();
        writer
            .send(Ok(Some(Bytes::from("0123456789"))))
            .await
            .unwrap();
        writer.send(Ok(None)).await.unwrap();

        let drained = storage.usage_counters().drain().await.unwrap();
        assert_eq!(drained.total.write_bytes, 10);
        assert_eq!(drained.total.records_written, 1);
        assert_eq!(drained.total.records_read, 0);
        assert_eq!(drained.total.written_entries, 1);
        assert_eq!(drained.buckets.get("test").unwrap().write_bytes, 10);

        let _reader = storage
            .get_bucket("test")
            .await
            .unwrap()
            .upgrade_and_unwrap()
            .begin_read("entry", 1)
            .await
            .unwrap();

        let drained = storage.usage_counters().drain().await.unwrap();
        assert_eq!(drained.total.read_bytes, 10);
        assert_eq!(drained.total.records_read, 1);
        assert_eq!(drained.total.records_written, 0);
        assert_eq!(drained.total.read_entries, 1);
        assert_eq!(drained.buckets.get("test").unwrap().read_bytes, 10);
    }

    mod recovery {
        use super::*;
        use crate::storage::bucket::settings::SETTINGS_NAME;
        use reduct_base::io::ReadRecord;
        #[rstest]
        #[tokio::test]
        async fn test_recover_from_fs(#[future] storage: Arc<StorageEngine>) {
            let storage = storage.await;
            let bucket_settings = BucketSettings {
                quota_size: Some(100),
                quota_type: Some(QuotaType::FIFO),
                ..Bucket::defaults()
            };
            let bucket = storage
                .create_bucket("test", bucket_settings.clone())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            assert_eq!(bucket.name(), "test");

            macro_rules! write_entry {
                ($bucket:expr, $entry_name:expr, $record_ts:expr) => {
                    let entry = $bucket
                        .get_or_create_entry($entry_name)
                        .await
                        .unwrap()
                        .upgrade_and_unwrap();
                    let mut sender = entry
                        .begin_write($record_ts, 10, "text/plain".to_string(), Labels::new())
                        .await
                        .unwrap();
                    sender
                        .send(Ok(Some(Bytes::from("0123456789"))))
                        .await
                        .unwrap();

                    sender.send(Ok(None)).await.unwrap();
                };
            }

            write_entry!(bucket, "entry-1", 1000);
            write_entry!(bucket, "entry-2", 2000);
            write_entry!(bucket, "entry-2", 5000);

            tokio::time::sleep(Duration::from_millis(10)).await; // to make sure that write tasks are completed
            storage.sync_fs().await.unwrap();
            let cfg = Cfg {
                data_path: storage.data_path.clone(),
                ..Cfg::default()
            };
            let storage = Arc::new(
                StorageEngine::builder()
                    .with_data_path(cfg.data_path.clone())
                    .with_cfg(cfg)
                    .build()
                    .await,
            );
            assert_eq!(
                storage.info().await.unwrap(),
                ServerInfo {
                    version: env!("CARGO_PKG_VERSION").to_string(),
                    instance_name: "unknown".to_string(),
                    instance_role: "PRIMARY".to_string(),
                    bucket_count: 1,
                    usage: 146,
                    uptime: 0,
                    oldest_record: 1000,
                    latest_record: 5000,
                    defaults: Defaults {
                        bucket: Bucket::defaults(),
                    },
                    license: None,
                }
            );

            let bucket = storage
                .get_bucket("test")
                .await
                .unwrap()
                .upgrade_and_unwrap();
            assert_eq!(bucket.name(), "test");
            assert_eq!(bucket.settings().await.unwrap(), bucket_settings);
        }

        #[rstest]
        #[tokio::test]
        async fn test_recover_nested_entry_tree(#[future] storage: Arc<StorageEngine>) {
            let storage = storage.await;
            let bucket = storage
                .create_bucket("tree-bucket", Bucket::defaults())
                .await
                .unwrap()
                .upgrade_and_unwrap();

            for (entry_name, ts, payload) in [
                ("part-1/a/b/c", 1000u64, "aaaa"),
                ("part-1/a/b/d", 1010u64, "bbbb"),
                ("part-2/x/y/z", 1020u64, "cccc"),
            ] {
                let entry = bucket
                    .get_or_create_entry(entry_name)
                    .await
                    .unwrap()
                    .upgrade_and_unwrap();
                let mut sender = entry
                    .begin_write(
                        ts,
                        payload.len() as u64,
                        "text/plain".to_string(),
                        Labels::new(),
                    )
                    .await
                    .unwrap();
                sender.send(Ok(Some(Bytes::from(payload)))).await.unwrap();
                sender.send(Ok(None)).await.unwrap();
            }

            tokio::time::sleep(Duration::from_millis(10)).await;
            storage.sync_fs().await.unwrap();

            let cfg = Cfg {
                data_path: storage.data_path.clone(),
                ..Cfg::default()
            };
            let storage = Arc::new(
                StorageEngine::builder()
                    .with_data_path(cfg.data_path.clone())
                    .with_cfg(cfg)
                    .build()
                    .await,
            );

            let bucket = storage
                .get_bucket("tree-bucket")
                .await
                .unwrap()
                .upgrade_and_unwrap();

            let info = bucket.clone().info().await.unwrap();
            let mut names = info
                .entries
                .iter()
                .map(|entry| entry.name.clone())
                .collect::<Vec<_>>();
            names.sort();
            assert_eq!(
                names,
                vec![
                    "part-1".to_string(),
                    "part-1/a".to_string(),
                    "part-1/a/b".to_string(),
                    "part-1/a/b/c".to_string(),
                    "part-1/a/b/d".to_string(),
                    "part-2".to_string(),
                    "part-2/x".to_string(),
                    "part-2/x/y".to_string(),
                    "part-2/x/y/z".to_string(),
                ]
            );

            let rec = bucket.begin_read("part-1/a/b/c", 1000).await.unwrap();
            assert_eq!(rec.meta().entry_name(), "part-1/a/b/c");
            let rec = bucket.begin_read("part-1/a/b/d", 1010).await.unwrap();
            assert_eq!(rec.meta().entry_name(), "part-1/a/b/d");
            let rec = bucket.begin_read("part-2/x/y/z", 1020).await.unwrap();
            assert_eq!(rec.meta().entry_name(), "part-2/x/y/z");
        }

        #[rstest]
        #[tokio::test]
        #[should_panic(expected = "Failed to load bucket from")]
        async fn test_broken_bucket(#[future] storage: Arc<StorageEngine>) {
            let storage = storage.await;
            let bucket_settings = BucketSettings {
                quota_size: Some(100),
                quota_type: Some(QuotaType::FIFO),
                ..Bucket::defaults()
            };

            let bucket = storage
                .create_bucket("test", bucket_settings.clone())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            assert_eq!(bucket.name(), "test");

            let path = storage.data_path.join("test");
            let settings_path = path.join(SETTINGS_NAME);
            storage.file_cache().remove(&settings_path).await.unwrap();
            let cfg = Cfg {
                data_path: storage.data_path.clone(),
                ..Cfg::default()
            };
            let storage = Arc::new(
                StorageEngine::builder()
                    .with_data_path(cfg.data_path.clone())
                    .with_cfg(cfg)
                    .build()
                    .await,
            );
            assert_eq!(
                storage.info().await.unwrap(),
                ServerInfo {
                    version: env!("CARGO_PKG_VERSION").to_string(),
                    instance_name: "unknown".to_string(),
                    instance_role: "PRIMARY".to_string(),
                    bucket_count: 0,
                    usage: 0,
                    uptime: 0,
                    oldest_record: u64::MAX,
                    latest_record: 0,
                    defaults: Defaults {
                        bucket: Bucket::defaults(),
                    },
                    license: None,
                }
            );
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_create_bucket(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        let bucket = storage
            .create_bucket("test", BucketSettings::default())
            .await
            .unwrap()
            .upgrade_and_unwrap();
        assert_eq!(bucket.name(), "test");
    }

    #[rstest]
    #[tokio::test]
    async fn test_create_bucket_uses_configured_defaults(cfg: Cfg) {
        let bucket_defaults = BucketSettings {
            max_block_size: Some(1_000_000),
            quota_type: Some(QuotaType::FIFO),
            quota_size: Some(10_000_000),
            max_block_records: Some(10),
        };
        let cfg = Cfg {
            bucket_defaults: bucket_defaults.clone(),
            ..cfg
        };
        let storage = StorageEngine::builder()
            .with_data_path(cfg.data_path.clone())
            .with_cfg(cfg)
            .build()
            .await;

        let bucket = storage
            .create_bucket("test", BucketSettings::default())
            .await
            .unwrap()
            .upgrade_and_unwrap();

        assert_eq!(bucket.settings().await.unwrap(), bucket_defaults);
    }

    #[rstest]
    #[tokio::test]
    async fn test_create_bucket_fills_partial_settings_from_configured_defaults(cfg: Cfg) {
        let bucket_defaults = BucketSettings {
            max_block_size: Some(1_000_000),
            quota_type: Some(QuotaType::FIFO),
            quota_size: Some(10_000_000),
            max_block_records: Some(10),
        };
        let cfg = Cfg {
            bucket_defaults: bucket_defaults.clone(),
            ..cfg
        };
        let storage = StorageEngine::builder()
            .with_data_path(cfg.data_path.clone())
            .with_cfg(cfg)
            .build()
            .await;

        let bucket = storage
            .create_bucket(
                "test",
                BucketSettings {
                    max_block_size: Some(2_000_000),
                    ..BucketSettings::default()
                },
            )
            .await
            .unwrap()
            .upgrade_and_unwrap();

        assert_eq!(
            bucket.settings().await.unwrap(),
            BucketSettings {
                max_block_size: Some(2_000_000),
                ..bucket_defaults
            }
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_create_bucket_with_invalid_name(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        let result = storage
            .create_bucket("test$", BucketSettings::default())
            .await;
        assert_eq!(
            result.err(),
            Some(unprocessable_entity!(
                "Bucket or entry name can contain only letters, digests and [-,_] symbols"
            ))
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_create_bucket_with_existing_name(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        let bucket = storage
            .create_bucket("test", BucketSettings::default())
            .await
            .unwrap()
            .upgrade_and_unwrap();
        assert_eq!(bucket.name(), "test");

        let result = storage
            .create_bucket("test", BucketSettings::default())
            .await;
        assert_eq!(
            result.err(),
            Some(conflict!("Bucket 'test' already exists"))
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_create_system_bucket_allows_system_name(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        let bucket = storage
            .create_system_bucket("$audit", BucketSettings::default())
            .await
            .unwrap()
            .upgrade_and_unwrap();
        assert_eq!(bucket.name(), "$audit");
    }

    #[rstest]
    #[tokio::test]
    async fn test_create_system_bucket_conflicts_with_existing_name(
        #[future] storage: Arc<StorageEngine>,
    ) {
        let storage = storage.await;
        storage
            .create_system_bucket("$audit", BucketSettings::default())
            .await
            .unwrap()
            .upgrade_and_unwrap();

        let result = storage
            .create_system_bucket("$audit", BucketSettings::default())
            .await;
        assert_eq!(
            result.err(),
            Some(conflict!("Bucket '$audit' already exists"))
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_get_bucket(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        let bucket = storage
            .create_bucket("test", BucketSettings::default())
            .await
            .unwrap()
            .upgrade_and_unwrap();
        assert_eq!(bucket.name(), "test");

        let bucket = storage
            .get_bucket("test")
            .await
            .unwrap()
            .upgrade_and_unwrap();
        assert_eq!(bucket.name(), "test");
    }

    #[rstest]
    #[tokio::test]
    async fn test_get_bucket_with_non_existing_name(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        let result = storage.get_bucket("test").await;
        assert_eq!(result.err(), Some(not_found!("Bucket 'test' is not found")));
    }

    mod remove_bucket {
        use super::*;
        use crate::storage::bucket::DeletionAttemptHook;
        use reduct_base::msg::status::ResourceStatus;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;
        use tokio::time::timeout;

        async fn wait_for_bucket_removal(storage: &Arc<StorageEngine>, name: &str) {
            timeout(Duration::from_secs(5), async {
                while storage.buckets.read().await.unwrap().contains_key(name) {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("bucket was not removed");
        }

        async fn wait_for_finished_deletion(bucket: &Arc<Bucket>) {
            timeout(Duration::from_secs(5), async {
                while !bucket.has_finished_deletion_task().await {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("deletion worker did not finish");
        }

        async fn write_test_record(
            storage: &Arc<StorageEngine>,
            entry: &str,
            time: u64,
            content: &'static [u8],
        ) {
            let mut writer = storage
                .begin_write(
                    "test",
                    entry,
                    time,
                    content.len() as u64,
                    "text/plain".to_string(),
                    Labels::new(),
                )
                .await
                .unwrap();
            writer
                .send(Ok(Some(Bytes::from_static(content))))
                .await
                .unwrap();
            writer.send(Ok(None)).await.unwrap();
        }

        #[rstest]
        #[tokio::test]
        async fn test_remove_bucket(#[future] storage: Arc<StorageEngine>) {
            let storage = storage.await;
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            assert_eq!(bucket.name(), "test");

            let result = storage.remove_bucket("test").await;
            assert_eq!(result, Ok(()));

            wait_for_bucket_removal(&storage, "test").await;
            assert_eq!(
                storage.remove_bucket("test").await,
                Err(not_found!("Bucket 'test' is not found"))
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_remove_bucket_with_non_existing_name(#[future] storage: Arc<StorageEngine>) {
            let storage = storage.await;
            let result = storage.remove_bucket("test").await;
            assert_eq!(result, Err(not_found!("Bucket 'test' is not found")));
        }

        #[rstest]
        #[tokio::test]
        async fn remove_bucket_returns_ok_when_bucket_is_already_deleting(
            #[future] storage: Arc<StorageEngine>,
        ) {
            let storage = storage.await;
            storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();

            let bucket = storage
                .buckets
                .read()
                .await
                .unwrap()
                .get("test")
                .unwrap()
                .clone();
            bucket.mark_deleting().await.unwrap();

            assert_eq!(storage.remove_bucket("test").await, Ok(()));
            wait_for_bucket_removal(&storage, "test").await;
        }

        #[rstest]
        #[tokio::test]
        async fn test_remove_bucket_persistent(cfg: Cfg, #[future] storage: Arc<StorageEngine>) {
            let storage = storage.await;
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            assert_eq!(bucket.name(), "test");

            let result = storage.remove_bucket("test").await;
            assert_eq!(result, Ok(()));
            wait_for_bucket_removal(&storage, "test").await;

            let storage = Arc::new(
                StorageEngine::builder()
                    .with_data_path(cfg.data_path.clone())
                    .with_cfg(cfg)
                    .build()
                    .await,
            );

            let result = storage.get_bucket("test").await;
            assert_eq!(result.err(), Some(not_found!("Bucket 'test' is not found")));
        }

        #[rstest]
        #[tokio::test(flavor = "multi_thread")]
        async fn concurrent_remove_bucket_requests_start_one_worker(
            #[future] storage: Arc<StorageEngine>,
        ) {
            let storage = storage.await;
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();

            let attempts = Arc::new(AtomicUsize::new(0));
            let release = Arc::new(Notify::new());
            let hook_attempts = Arc::clone(&attempts);
            let hook_release = Arc::clone(&release);
            let hook: DeletionAttemptHook = Arc::new(
                move |attempt| -> futures_util::future::BoxFuture<'static, Result<(), ReductError>> {
                    let attempts = Arc::clone(&hook_attempts);
                    let release = Arc::clone(&hook_release);
                    Box::pin(async move {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        if attempt == 1 {
                            release.notified().await;
                        }
                        Ok(())
                    })
                },
            );
            bucket.set_deletion_attempt_hook(Some(hook)).await;

            let (first, second) =
                tokio::join!(storage.remove_bucket("test"), storage.remove_bucket("test"));
            assert_eq!(first, Ok(()));
            assert_eq!(second, Ok(()));

            release.notify_one();
            wait_for_bucket_removal(&storage, "test").await;
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
        }

        #[rstest]
        #[tokio::test]
        async fn remove_bucket_completes_when_entry_is_already_deleting(
            #[future] storage: Arc<StorageEngine>,
        ) {
            let storage = storage.await;
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            write_test_record(&storage, "entry", 1, b"data").await;
            let entry = bucket.get_entry("entry").await.unwrap().upgrade().unwrap();
            entry.mark_deleting().await.unwrap();

            assert_eq!(storage.remove_bucket("test").await, Ok(()));
            wait_for_bucket_removal(&storage, "test").await;
        }

        #[rstest]
        #[tokio::test]
        async fn remove_bucket_retries_transient_failure(#[future] storage: Arc<StorageEngine>) {
            let storage = storage.await;
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();

            let attempts = Arc::new(AtomicUsize::new(0));
            let hook_attempts = Arc::clone(&attempts);
            let hook: DeletionAttemptHook = Arc::new(
                move |attempt| -> futures_util::future::BoxFuture<'static, Result<(), ReductError>> {
                    let attempts = Arc::clone(&hook_attempts);
                    Box::pin(async move {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        if attempt == 1 {
                            Err(internal_server_error!("injected transient deletion failure"))
                        } else {
                            Ok(())
                        }
                    })
                },
            );
            bucket.set_deletion_attempt_hook(Some(hook)).await;

            assert_eq!(storage.remove_bucket("test").await, Ok(()));
            wait_for_bucket_removal(&storage, "test").await;
            assert_eq!(attempts.load(Ordering::SeqCst), 2);
        }

        #[rstest]
        #[tokio::test]
        async fn remove_bucket_repeated_delete_resumes_after_retry_exhaustion(
            #[future] storage: Arc<StorageEngine>,
        ) {
            let storage = storage.await;
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();

            let attempts = Arc::new(AtomicUsize::new(0));
            let failures = Arc::new(AtomicUsize::new(BUCKET_DELETION_MAX_ATTEMPTS));
            let hook_attempts = Arc::clone(&attempts);
            let hook_failures = Arc::clone(&failures);
            let hook: DeletionAttemptHook = Arc::new(
                move |attempt| -> futures_util::future::BoxFuture<'static, Result<(), ReductError>> {
                    let attempts = Arc::clone(&hook_attempts);
                    let failures = Arc::clone(&hook_failures);
                    Box::pin(async move {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        if attempt <= failures.load(Ordering::SeqCst) {
                            Err(internal_server_error!("injected transient deletion failure"))
                        } else {
                            Ok(())
                        }
                    })
                },
            );
            bucket.set_deletion_attempt_hook(Some(hook)).await;

            assert_eq!(storage.remove_bucket("test").await, Ok(()));
            wait_for_finished_deletion(&bucket).await;
            assert_eq!(bucket.status().await.unwrap(), ResourceStatus::Deleting);
            assert!(storage.buckets.read().await.unwrap().contains_key("test"));

            failures.store(0, Ordering::SeqCst);
            assert_eq!(storage.remove_bucket("test").await, Ok(()));
            wait_for_bucket_removal(&storage, "test").await;
            assert_eq!(
                attempts.load(Ordering::SeqCst),
                BUCKET_DELETION_MAX_ATTEMPTS + 1
            );
        }

        #[rstest]
        #[tokio::test]
        async fn remove_bucket_repeated_delete_restarts_panicked_worker(
            #[future] storage: Arc<StorageEngine>,
        ) {
            let storage = storage.await;
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();

            let hook: DeletionAttemptHook = Arc::new(
                move |_attempt| -> futures_util::future::BoxFuture<'static, Result<(), ReductError>> {
                    Box::pin(async move {
                        panic!("injected deletion worker panic");
                    })
                },
            );
            bucket.set_deletion_attempt_hook(Some(hook)).await;

            assert_eq!(storage.remove_bucket("test").await, Ok(()));
            wait_for_finished_deletion(&bucket).await;
            assert_eq!(bucket.status().await.unwrap(), ResourceStatus::Deleting);
            assert!(storage.buckets.read().await.unwrap().contains_key("test"));

            bucket.set_deletion_attempt_hook(None).await;
            assert_eq!(storage.remove_bucket("test").await, Ok(()));
            wait_for_bucket_removal(&storage, "test").await;
        }

        #[rstest]
        #[tokio::test]
        async fn remove_bucket_does_not_delete_replacement_bucket_with_same_name(
            #[future] storage: Arc<StorageEngine>,
        ) {
            let storage = storage.await;
            let old_bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();

            assert_eq!(storage.remove_bucket("test").await, Ok(()));
            wait_for_bucket_removal(&storage, "test").await;

            let new_bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();

            let spawned = Arc::new(AtomicUsize::new(0));
            let delayed_request = old_bucket.admit_deletion(&storage.buckets, "test", {
                let spawned = Arc::clone(&spawned);
                move |_bucket, admission| {
                    spawned.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(async move {
                        drop(admission);
                        Ok::<(), ReductError>(())
                    })
                }
            });
            delayed_request.await.unwrap();

            assert_eq!(spawned.load(Ordering::SeqCst), 0);
            let current_bucket = storage
                .buckets
                .read()
                .await
                .unwrap()
                .get("test")
                .unwrap()
                .clone();
            assert!(Arc::ptr_eq(&current_bucket, &new_bucket));
            assert_eq!(new_bucket.status().await.unwrap(), ResourceStatus::Ready);
        }
    }

    mod rename_bucket {
        use super::*;
        use crate::core::sync::{
            reset_rwlock_config, set_rwlock_failure_action, set_rwlock_timeout, RwLockFailureAction,
        };
        use reduct_base::io::ReadRecord;
        use reduct_base::logger::Logger;
        use serial_test::serial;

        struct ResetGuard;
        impl Drop for ResetGuard {
            fn drop(&mut self) {
                reset_rwlock_config();
            }
        }

        fn relax_locks() -> ResetGuard {
            set_rwlock_timeout(Duration::from_secs(2));
            set_rwlock_failure_action(RwLockFailureAction::Error);
            ResetGuard
        }

        #[rstest]
        #[tokio::test(flavor = "multi_thread")]
        #[serial]
        async fn test_rename_bucket(#[future] storage: Arc<StorageEngine>) {
            let _reset = relax_locks();
            let storage = storage.await;
            Logger::init("TRACE");
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            assert_eq!(bucket.name(), "test");

            let mut writer = bucket
                .begin_write("entry-1", 0, 10, "text/plain".to_string(), Labels::new())
                .await
                .unwrap();
            writer
                .send(Ok(Some(Bytes::from("0123456789"))))
                .await
                .unwrap();
            writer.send(Ok(None)).await.unwrap();
            // Ensure writer is dropped before renaming so Windows can release file handles
            drop(writer);

            let result = storage
                .rename_bucket("test".to_string(), "new".to_string())
                .await;
            assert_eq!(result, Ok(()));

            let result = storage.get_bucket("test").await;
            assert_eq!(result.err(), Some(not_found!("Bucket 'test' is not found")));

            let bucket = storage
                .get_bucket("new")
                .await
                .unwrap()
                .upgrade_and_unwrap();
            assert_eq!(bucket.name(), "new");

            let mut reader = bucket.begin_read("entry-1", 0).await.unwrap();
            let record = reader.read_chunk().unwrap().unwrap();
            assert_eq!(record, Bytes::from("0123456789"));
        }

        #[rstest]
        #[tokio::test(flavor = "multi_thread")]
        #[serial]
        async fn test_rename_bucket_with_non_existing_name(#[future] storage: Arc<StorageEngine>) {
            let _reset = relax_locks();
            let storage = storage.await;
            let result = storage
                .rename_bucket("test".to_string(), "new".to_string())
                .await;
            assert_eq!(result, Err(not_found!("Bucket 'test' is not found")));
        }

        #[rstest]
        #[tokio::test(flavor = "multi_thread")]
        #[serial]
        async fn test_rename_bucket_with_existing_name(#[future] storage: Arc<StorageEngine>) {
            let _reset = relax_locks();
            let storage = storage.await;
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            assert_eq!(bucket.name(), "test");

            let bucket = storage
                .create_bucket("new", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            assert_eq!(bucket.name(), "new");

            let result = storage
                .rename_bucket("test".to_string(), "new".to_string())
                .await;
            assert_eq!(result, Err(conflict!("Bucket 'new' already exists")));
        }

        #[rstest]
        #[tokio::test]
        #[serial]
        async fn test_rename_bucket_with_invalid_name(#[future] storage: Arc<StorageEngine>) {
            let _reset = relax_locks();
            let storage = storage.await;
            let result = storage
                .rename_bucket("test".to_string(), "new$".to_string())
                .await;
            assert_eq!(
                result,
                Err(unprocessable_entity!(
                    "Bucket or entry name can contain only letters, digests and [-,_] symbols"
                ))
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_rename_provisioned_bucket(#[future] storage: Arc<StorageEngine>) {
            let storage = storage.await;
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            bucket.set_provisioned(true);
            let result = storage
                .rename_bucket("test".to_string(), "new".to_string())
                .await;
            assert_eq!(
                result,
                Err(conflict!("Can't rename provisioned bucket 'test'"))
            );
        }

        #[rstest]
        #[tokio::test]
        async fn rename_bucket_returns_conflict_when_bucket_deleting(
            #[future] storage: Arc<StorageEngine>,
        ) {
            let storage = storage.await;
            let bucket = storage
                .create_bucket("test", BucketSettings::default())
                .await
                .unwrap()
                .upgrade_and_unwrap();
            bucket.mark_deleting().await.unwrap();

            let result = storage
                .rename_bucket("test".to_string(), "new".to_string())
                .await;
            assert_eq!(result, Err(conflict!("Bucket 'test' is being deleted")));
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_get_bucket_list(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        storage
            .create_bucket("test1", Bucket::defaults())
            .await
            .unwrap();
        storage
            .create_bucket("test2", Bucket::defaults())
            .await
            .unwrap();

        let bucket_list = storage.get_bucket_list().await.unwrap();
        assert_eq!(bucket_list.buckets.len(), 2);
        assert_eq!(bucket_list.buckets[0].name, "test1");
        assert_eq!(bucket_list.buckets[1].name, "test2");
    }

    #[rstest]
    #[tokio::test]
    async fn test_get_bucket_list_includes_system_bucket(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        storage
            .create_system_bucket("$audit", Bucket::defaults())
            .await
            .unwrap();
        storage
            .create_bucket("test", Bucket::defaults())
            .await
            .unwrap();

        let bucket_list = storage.get_bucket_list().await.unwrap();
        let bucket_names = bucket_list
            .buckets
            .iter()
            .map(|bucket| bucket.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(bucket_names, vec!["$audit", "test"]);
    }

    #[rstest]
    #[tokio::test]
    async fn test_provisioned_remove(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        let bucket = storage
            .create_bucket("test", BucketSettings::default())
            .await
            .unwrap()
            .upgrade_and_unwrap();
        bucket.set_provisioned(true);
        let err = storage.remove_bucket("test").await.err().unwrap();
        assert_eq!(
            err,
            ReductError::conflict("Can't remove provisioned bucket 'test'")
        );
    }

    #[rstest]
    #[tokio::test]
    async fn sync_fs_propagates_bucket_sync_error(#[future] storage: Arc<StorageEngine>) {
        let storage = storage.await;
        storage
            .create_bucket("test", BucketSettings::default())
            .await
            .unwrap();
        let settings_path = storage.data_path.join("test").join("bucket.settings");
        storage
            .file_cache
            .discard_recursive(&settings_path)
            .await
            .unwrap();
        std::fs::remove_file(&settings_path).unwrap();
        std::fs::create_dir(&settings_path).unwrap();

        assert!(storage.sync_fs().await.is_err());
    }

    #[fixture]
    fn cfg() -> Cfg {
        Cfg {
            data_path: tempdir().unwrap().keep(),
            ..Cfg::default()
        }
    }

    #[fixture]
    async fn storage(cfg: Cfg) -> Arc<StorageEngine> {
        Arc::new(
            StorageEngine::builder()
                .with_data_path(cfg.data_path.clone())
                .with_cfg(cfg)
                .build()
                .await,
        )
    }
}
