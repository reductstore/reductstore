// Copyright 2021-2026 ReductSoftware UG
// Licensed under the Apache License, Version 2.0

use crate::backend::BackendType;
use crate::cfg::{Cfg, InstanceRole};
use crate::core::file_cache::FileCache;
use crate::core::sync::AsyncRwLock;
use crate::storage::block_manager::BLOCK_INDEX_FILE;
use crate::storage::proto::folder_map::Item;
use crate::storage::proto::FolderMap;
use log::warn;
use prost::Message;
use reduct_base::error::{ErrorCode, ReductError};
use reduct_base::internal_server_error;
use std::io::SeekFrom::Start;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DiscoveryDepth {
    FirstLevel,
    Recursive,
}

/// A simple folder keeper that maintains a list of folders in a `.folder` file.
///
/// Mostly needed for S3 compatible storage backends that do not support listing folders natively.
pub(super) struct FolderKeeper {
    path: PathBuf,
    full_access: bool,
    depth: DiscoveryDepth,
    strict_discovery: bool,
    map: AsyncRwLock<FolderMap>,
    file_cache: Arc<FileCache>,
}

impl FolderKeeper {
    pub async fn new(
        path: PathBuf,
        cfg: &Cfg,
        file_cache: Arc<FileCache>,
    ) -> Result<Self, ReductError> {
        Self::new_with_depth(path, cfg, DiscoveryDepth::Recursive, file_cache).await
    }

    pub async fn new_with_depth(
        path: PathBuf,
        cfg: &Cfg,
        depth: DiscoveryDepth,
        file_cache: Arc<FileCache>,
    ) -> Result<Self, ReductError> {
        let list_path = path.join(".folder");
        let full_access = cfg.role != InstanceRole::Replica;
        let strict_discovery = cfg.backend_config.backend_type != BackendType::Filesystem;

        // for Filesystem backend, always rebuild from FS since it is cheap and reliable
        let proto = if !strict_discovery {
            let proto = Self::build_from_fs(&path, depth, &file_cache, strict_discovery).await?;
            if full_access {
                if let Err(err) =
                    Self::save_static(&list_path, &AsyncRwLock::new(proto.clone()), &file_cache)
                        .await
                {
                    warn!("Failed to persist folder map at {:?}: {}", list_path, err);
                }
            }
            proto
        } else {
            Self::read_or_build_map(
                &path,
                &list_path,
                full_access,
                depth,
                &file_cache,
                strict_discovery,
            )
            .await?
        };

        Ok(FolderKeeper {
            path,
            full_access,
            depth,
            strict_discovery,
            map: AsyncRwLock::new(proto),
            file_cache,
        })
    }

    async fn read_or_build_map(
        path: &PathBuf,
        list_path: &PathBuf,
        save_on_change: bool,
        depth: DiscoveryDepth,
        file_cache: &Arc<FileCache>,
        strict_discovery: bool,
    ) -> Result<FolderMap, ReductError> {
        let Some(mut lock) = file_cache.read_if_exists(list_path, Start(0)).await? else {
            let proto = Self::build_from_fs(path, depth, file_cache, strict_discovery).await?;
            if save_on_change {
                Self::save_static(list_path, &AsyncRwLock::new(proto.clone()), file_cache).await?;
            }
            return Ok(proto);
        };
        let mut buf = Vec::new();
        lock.read_to_end(&mut buf)?;
        drop(lock);
        match FolderMap::decode(&buf[..]) {
            Ok(map) => Ok(map),
            Err(err) => {
                warn!(
                    "Failed to decode folder map at {:?}: {}. Rebuilding cache.",
                    list_path, err
                );
                Self::build_from_fs(path, depth, file_cache, strict_discovery).await
            }
        }
    }

    pub async fn list_folders(&self) -> Result<Vec<PathBuf>, ReductError> {
        let mut folders = Vec::new();
        for item in &self.map.read().await?.items {
            if self.depth == DiscoveryDepth::FirstLevel
                && (item.folder_name.contains('/') || item.folder_name.contains('\\'))
            {
                continue;
            }
            let folder_path = self.path.join(&item.folder_name);
            folders.push(folder_path);
        }
        Ok(folders)
    }

    /// Add a folder and all its parent prefixes into the folder map.
    ///
    /// Example: adding `a/b/c` persists map entries for `a`, `a/b`, and `a/b/c`.
    pub async fn add_folder(&self, folder_name: &str) -> Result<(), ReductError> {
        let folder_path = self.path.join(folder_name);
        self.file_cache.create_dir_all(&folder_path).await?;
        {
            let mut map = self.map.write().await?;
            let mut current = String::new();
            for segment in folder_name.split('/') {
                // Build path prefixes incrementally:
                // "a/b/c" -> "a" -> "a/b" -> "a/b/c".
                if !current.is_empty() {
                    current.push('/');
                }
                current.push_str(segment);

                // Keep each prefix in the folder map so parent folders are
                // discoverable and can participate in rename/remove cascades.
                if !map.items.iter().any(|item| item.folder_name == current) {
                    map.items.push(Item {
                        name: current.to_string(),
                        folder_name: current.to_string(),
                    });
                }
            }
        }

        self.save().await
    }

    pub async fn remove_folder(&self, folder_name: &str) -> Result<(), ReductError> {
        let folder_path = self.path.join(folder_name);
        if let Err(err) = self.file_cache.remove_dir(&folder_path).await {
            if err.status() != ErrorCode::NotFound {
                return Err(err);
            }
        }
        {
            let mut map = self.map.write().await?;
            map.items.retain(|item| {
                item.folder_name != folder_name
                    && !item.folder_name.starts_with(&format!("{folder_name}/"))
            });
        }
        self.save().await
    }

    pub async fn rename_folder(&self, old_name: &str, new_name: &str) -> Result<(), ReductError> {
        let old_path = self.path.join(old_name);
        let new_path = self.path.join(new_name);
        self.file_cache.rename(&old_path, &new_path).await?;
        {
            let mut map = self.map.write().await?;
            for item in map.items.iter_mut() {
                if item.folder_name == old_name {
                    item.name = new_name.to_string();
                    item.folder_name = new_name.to_string();
                } else if item.folder_name.starts_with(&format!("{old_name}/")) {
                    let suffix = &item.folder_name[old_name.len()..];
                    let renamed = format!("{new_name}{suffix}");
                    item.name = renamed.clone();
                    item.folder_name = renamed;
                }
            }
        }
        self.save().await
    }

    /// Reload the folder map from the filesystem, discarding any cached version.
    /// Used in ReadOnly mode to sync folder list from backend storage.
    pub async fn reload(&self) -> Result<(), ReductError> {
        let file_path = self.path.join(".folder"); // remove cached file
        self.file_cache
            .invalidate_local_cache_file(&file_path)
            .await?;
        let proto = Self::read_or_build_map(
            &self.path,
            &self.path.join(".folder"),
            false,
            self.depth,
            &self.file_cache,
            self.strict_discovery,
        )
        .await?;
        let mut map = self.map.write().await?;
        *map = proto;
        Ok(())
    }

    async fn save(&self) -> Result<(), ReductError> {
        if !self.full_access {
            return Ok(());
        }

        Self::save_static(&self.path.join(".folder"), &self.map, &self.file_cache).await?;
        Ok(())
    }

    async fn save_static(
        path: &PathBuf,
        map: &AsyncRwLock<FolderMap>,
        file_cache: &Arc<FileCache>,
    ) -> Result<(), ReductError> {
        let mut buf = Vec::new();
        map.read()
            .await?
            .encode(&mut buf)
            .map_err(|e| internal_server_error!("Failed to encode folder map: {}", e))?;
        let mut lock = file_cache.write_or_create(path, Start(0)).await?;
        lock.set_len(0)?; // truncate the file before writing
        lock.write_all(&buf)?;
        lock.sync_all().await?;
        Ok(())
    }

    async fn build_from_fs(
        path: &PathBuf,
        depth: DiscoveryDepth,
        file_cache: &Arc<FileCache>,
        strict_discovery: bool,
    ) -> Result<FolderMap, ReductError> {
        if depth == DiscoveryDepth::FirstLevel {
            let mut proto = FolderMap { items: vec![] };
            for item in Self::discovery_result(file_cache.read_dir(path).await, strict_discovery)? {
                if item.is_dir() {
                    let skip_dir = item
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|name| name.starts_with('.'));
                    if !skip_dir {
                        if let Some(name) = item.file_name().and_then(|n| n.to_str()) {
                            proto.items.push(Item {
                                name: name.to_string(),
                                folder_name: name.to_string(),
                            });
                        }
                    }
                }
            }
            proto
                .items
                .sort_by(|a, b| a.folder_name.cmp(&b.folder_name));
            return Ok(proto);
        }

        let mut proto = FolderMap { items: vec![] };
        let mut stack = vec![path.clone()];

        while let Some(current) = stack.pop() {
            let mut child_dirs = Vec::new();
            for item in
                Self::discovery_result(file_cache.read_dir(&current).await, strict_discovery)?
            {
                if item.is_dir() {
                    let skip_dir = if let Some(name) = item.file_name().and_then(|n| n.to_str()) {
                        if name.starts_with('.') {
                            true
                        } else if name == "wal" {
                            // Old layouts (before v1.19) may contain `<entry>/wal` as internal WAL storage.
                            // If `.wal` doesn't exist yet, treat `wal` as internal and skip it.
                            !Self::discovery_result(
                                file_cache.try_exists(&current.join(".wal")).await,
                                strict_discovery,
                            )?
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if !skip_dir {
                        child_dirs.push(item);
                    }
                }
            }

            let has_block_index = Self::discovery_result(
                file_cache.try_exists(&current.join(BLOCK_INDEX_FILE)).await,
                strict_discovery,
            )?;

            if current != *path && (has_block_index || child_dirs.is_empty()) {
                if let Ok(relative) = current.strip_prefix(path) {
                    let name = relative.to_string_lossy().replace('\\', "/");
                    proto.items.push(Item {
                        name: name.clone(),
                        folder_name: name,
                    });
                }
            }

            // Keep traversing even if current directory is already an entry.
            // This allows nested entries like `entry` and `entry/a` to coexist.
            stack.extend(child_dirs);
        }

        proto
            .items
            .sort_by(|a, b| a.folder_name.cmp(&b.folder_name));

        Ok(proto)
    }

    // Filesystem discovery historically tolerates transient or absent paths during mutations.
    fn discovery_result<T: Default>(
        result: Result<T, ReductError>,
        strict: bool,
    ) -> Result<T, ReductError> {
        if strict {
            result
        } else {
            Ok(result.unwrap_or_default())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::backend::Backend;
    use crate::backend::BackendType;
    use crate::cfg::{Cfg, InstanceRole};
    use crate::core::file_cache::tests::MockStorageBackend;
    use crate::core::file_cache::{build_test_file_cache, FileCache};
    use crate::storage::block_manager::BLOCK_INDEX_FILE;
    use rstest::{fixture, rstest};
    use std::io::SeekFrom;
    use std::sync::Arc;
    use tempfile::tempdir;

    #[fixture]
    pub async fn path() -> PathBuf {
        let path = tempdir().unwrap().keep();
        path
    }

    #[fixture]
    pub fn file_cache() -> Arc<FileCache> {
        build_test_file_cache()
    }

    #[rstest]
    #[tokio::test]
    async fn remote_map_read_does_not_head_or_list(#[future] path: PathBuf) {
        let path = path.await;
        let mut backend = MockStorageBackend::new();
        backend.expect_path().return_const(path.clone());
        backend.expect_try_exists().times(0);
        backend.expect_read_dir().times(0);
        backend.expect_download().times(1).returning(|path| {
            let map = FolderMap {
                items: vec![Item {
                    name: "cached".into(),
                    folder_name: "cached".into(),
                }],
            };
            std::fs::write(path, map.encode_to_vec())
        });
        backend
            .expect_update_local_cache()
            .times(1)
            .returning(|_, _| Ok(()));
        let cache = build_test_file_cache();
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(backend)))
            .await;
        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Remote;
        let keeper = FolderKeeper::new(path.clone(), &cfg, cache).await.unwrap();
        assert_eq!(
            keeper.list_folders().await.unwrap(),
            vec![path.join("cached")]
        );
    }

    #[rstest]
    #[case(std::io::ErrorKind::PermissionDenied)]
    #[case(std::io::ErrorKind::TimedOut)]
    #[case(std::io::ErrorKind::NotFound)]
    #[tokio::test]
    async fn remote_read_errors_do_not_rebuild(
        #[future] path: PathBuf,
        #[case] kind: std::io::ErrorKind,
    ) {
        let path = path.await;
        let mut backend = MockStorageBackend::new();
        backend.expect_path().return_const(path.clone());
        backend.expect_try_exists().times(0);
        backend.expect_read_dir().times(0);
        backend.expect_upload().times(0);
        backend
            .expect_download()
            .times(1)
            .returning(move |_| Err(std::io::Error::new(kind, "download failed")));
        let cache = build_test_file_cache();
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(backend)))
            .await;
        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Remote;
        let err = match FolderKeeper::new(path, &cfg, cache).await {
            Ok(_) => panic!("read error was treated as a missing map"),
            Err(err) => err,
        };
        assert!(err.message().contains("download failed"));
    }

    #[rstest]
    #[tokio::test]
    async fn confirmed_missing_remote_map_is_rebuilt(#[future] path: PathBuf) {
        let path = path.await;
        let entry = path.join("entry");
        std::fs::create_dir(&entry).unwrap();
        let mut backend = MockStorageBackend::new();
        backend.expect_path().return_const(path.clone());
        backend.expect_try_exists().times(0);
        backend
            .expect_download()
            .times(2)
            .returning(|_| Err(crate::backend::remote_object_not_found(".folder")));
        backend
            .expect_read_dir()
            .times(1)
            .returning(move |_| Ok(vec![entry.clone()]));
        backend
            .expect_update_local_cache()
            .times(1)
            .returning(|_, _| Ok(()));
        backend.expect_upload().times(1).returning(|_| Ok(()));
        let cache = build_test_file_cache();
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(backend)))
            .await;
        let map = FolderKeeper::read_or_build_map(
            &path,
            &path.join(".folder"),
            true,
            DiscoveryDepth::FirstLevel,
            &cache,
            true,
        )
        .await
        .unwrap();
        assert_eq!(map.items[0].folder_name, "entry");
        let saved = std::fs::read(path.join(".folder")).unwrap();
        assert_eq!(
            FolderMap::decode(&saved[..]).unwrap().items[0].folder_name,
            "entry"
        );
    }

    #[rstest]
    #[case(DiscoveryDepth::FirstLevel)]
    #[case(DiscoveryDepth::Recursive)]
    #[tokio::test]
    async fn missing_remote_map_does_not_persist_when_listing_fails(
        #[future] path: PathBuf,
        #[case] depth: DiscoveryDepth,
    ) {
        let path = path.await;
        let mut backend = MockStorageBackend::new();
        backend.expect_path().return_const(path.clone());
        backend
            .expect_download()
            .times(1)
            .returning(|_| Err(crate::backend::remote_object_not_found(".folder")));
        backend.expect_read_dir().times(1).returning(|_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "listing failed",
            ))
        });
        backend.expect_try_exists().times(0);
        backend.expect_upload().times(0);
        let cache = build_test_file_cache();
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(backend)))
            .await;
        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Remote;
        let err = match FolderKeeper::new_with_depth(path.clone(), &cfg, depth, cache).await {
            Ok(_) => panic!("failed listing produced a folder map"),
            Err(err) => err,
        };
        assert!(err.message().contains("listing failed"));
        assert!(!path.join(".folder").exists());
    }

    #[rstest]
    #[case("wal")]
    #[case("entry")]
    #[tokio::test]
    async fn recursive_rebuild_propagates_existence_errors(
        #[future] path: PathBuf,
        #[case] dir: &str,
    ) {
        let path = path.await;
        let child = path.join(dir);
        std::fs::create_dir(&child).unwrap();
        let mut backend = MockStorageBackend::new();
        backend
            .expect_read_dir()
            .times(1)
            .returning(move |_| Ok(vec![child.clone()]));
        backend.expect_try_exists().times(1).returning(|_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "stat failed",
            ))
        });
        let cache = build_test_file_cache();
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(backend)))
            .await;
        let err = FolderKeeper::build_from_fs(&path, DiscoveryDepth::Recursive, &cache, true)
            .await
            .unwrap_err();
        assert!(err.message().contains("stat failed"));
    }

    #[rstest]
    #[tokio::test]
    async fn nested_listing_failure_does_not_persist_partial_map(#[future] path: PathBuf) {
        let path = path.await;
        let child = path.join("entry");
        std::fs::create_dir(&child).unwrap();
        let mut backend = MockStorageBackend::new();
        backend.expect_path().return_const(path.clone());
        backend
            .expect_download()
            .times(1)
            .returning(|_| Err(crate::backend::remote_object_not_found(".folder")));
        let root = path.clone();
        backend.expect_read_dir().times(2).returning(move |path| {
            if path == root {
                Ok(vec![child.clone()])
            } else {
                Err(std::io::Error::other("nested listing failed"))
            }
        });
        backend
            .expect_try_exists()
            .times(1)
            .returning(|_| Ok(false));
        backend.expect_upload().times(0);
        let cache = build_test_file_cache();
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(backend)))
            .await;
        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Remote;
        let err = match FolderKeeper::new(path.clone(), &cfg, cache).await {
            Ok(_) => panic!("failed nested listing produced a folder map"),
            Err(err) => err,
        };
        assert!(err.message().contains("nested listing failed"));
        assert!(!path.join(".folder").exists());
    }

    #[rstest]
    #[tokio::test]
    async fn reload_keeps_existing_map_when_missing_map_rebuild_fails(#[future] path: PathBuf) {
        let path = path.await;
        let mut backend = MockStorageBackend::new();
        backend.expect_path().return_const(path.clone());
        backend
            .expect_remove_from_local_cache()
            .times(1)
            .returning(|_| Ok(()));
        backend
            .expect_download()
            .times(1)
            .returning(|_| Err(crate::backend::remote_object_not_found(".folder")));
        backend
            .expect_read_dir()
            .times(1)
            .returning(|_| Err(std::io::Error::other("listing failed")));
        backend.expect_upload().times(0);
        let cache = build_test_file_cache();
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(backend)))
            .await;
        let keeper = FolderKeeper {
            path: path.clone(),
            full_access: false,
            depth: DiscoveryDepth::FirstLevel,
            strict_discovery: true,
            map: AsyncRwLock::new(FolderMap {
                items: vec![Item {
                    name: "existing".into(),
                    folder_name: "existing".into(),
                }],
            }),
            file_cache: cache,
        };
        assert!(keeper
            .reload()
            .await
            .unwrap_err()
            .message()
            .contains("listing failed"));
        assert_eq!(
            keeper.list_folders().await.unwrap(),
            vec![path.join("existing")]
        );
    }

    #[rstest]
    #[case(DiscoveryDepth::FirstLevel)]
    #[case(DiscoveryDepth::Recursive)]
    #[tokio::test]
    async fn filesystem_discovery_keeps_legacy_error_fallback(
        #[future] path: PathBuf,
        #[case] depth: DiscoveryDepth,
    ) {
        let path = path.await;
        let mut backend = MockStorageBackend::new();
        backend
            .expect_read_dir()
            .times(1)
            .returning(|_| Err(std::io::Error::other("listing failed")));
        backend
            .expect_try_exists()
            .times(if depth == DiscoveryDepth::Recursive {
                1
            } else {
                0
            })
            .returning(|_| Err(std::io::Error::other("stat failed")));
        backend.expect_create_dir_all().times(0);
        backend.expect_upload().times(0);
        let cache = build_test_file_cache();
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(backend)))
            .await;
        let mut cfg = Cfg::default();
        cfg.role = InstanceRole::Replica;
        let keeper = FolderKeeper::new_with_depth(path, &cfg, depth, cache)
            .await
            .unwrap();
        assert!(keeper.list_folders().await.unwrap().is_empty());
    }

    #[rstest]
    #[tokio::test]
    async fn filesystem_replica_accepts_missing_directory_without_creating_it(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await.join("missing");
        let mut cfg = Cfg::default();
        cfg.role = InstanceRole::Replica;
        let keeper = FolderKeeper::new(path.clone(), &cfg, file_cache)
            .await
            .unwrap();
        assert!(keeper.list_folders().await.unwrap().is_empty());
        assert!(!path.exists());
    }

    #[rstest]
    #[tokio::test]
    async fn filesystem_reload_keeps_legacy_discovery_fallback(#[future] path: PathBuf) {
        let path = path.await;
        let mut backend = MockStorageBackend::new();
        backend.expect_path().return_const(path.clone());
        backend
            .expect_remove_from_local_cache()
            .times(1)
            .returning(|_| Ok(()));
        backend
            .expect_download()
            .times(1)
            .returning(|_| Err(crate::backend::remote_object_not_found(".folder")));
        backend
            .expect_read_dir()
            .times(1)
            .returning(|_| Err(std::io::Error::other("listing failed")));
        let cache = build_test_file_cache();
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(backend)))
            .await;
        let keeper = FolderKeeper {
            path,
            full_access: false,
            depth: DiscoveryDepth::FirstLevel,
            strict_discovery: false,
            map: AsyncRwLock::new(FolderMap { items: vec![] }),
            file_cache: cache,
        };
        keeper.reload().await.unwrap();
        assert!(keeper.list_folders().await.unwrap().is_empty());
    }

    #[rstest]
    #[tokio::test]
    async fn successful_download_without_local_file_is_not_missing(#[future] path: PathBuf) {
        let path = path.await;
        let mut backend = MockStorageBackend::new();
        backend.expect_path().return_const(path.clone());
        backend.expect_download().times(1).returning(|_| Ok(()));
        backend.expect_read_dir().times(0);
        backend.expect_try_exists().times(0);
        let cache = build_test_file_cache();
        cache.stop_sync_worker();
        cache
            .set_storage_backend(Backend::from_backend(Box::new(backend)))
            .await;
        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Remote;
        assert!(FolderKeeper::new(path, &cfg, cache).await.is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn reads_folder_map_from_cache_for_non_filesystem_backend(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("s3_bucket");
        file_cache.create_dir_all(&base_path).await.unwrap();

        // Create a folder on the filesystem
        file_cache
            .create_dir_all(&base_path.join("entry_1"))
            .await
            .unwrap();

        // Pre-create a .folder file with a different entry to verify it reads from cache
        let list_path = base_path.join(".folder");
        let cached_map = FolderMap {
            items: vec![Item {
                name: "cached_entry".to_string(),
                folder_name: "cached_entry".to_string(),
            }],
        };
        FolderKeeper::save_static(&list_path, &AsyncRwLock::new(cached_map), &file_cache)
            .await
            .unwrap();

        // Configure for non-filesystem backend
        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Remote;

        let keeper = FolderKeeper::new(base_path.clone(), &cfg, file_cache.clone())
            .await
            .unwrap();
        let folders = keeper.list_folders().await.unwrap();

        // Should read from the cached .folder file, not rebuild from filesystem
        assert!(
            folders.iter().any(|path| path.ends_with("cached_entry")),
            "Should read cached_entry from .folder file"
        );
        assert!(
            !folders.iter().any(|path| path.ends_with("entry_1")),
            "Should not include entry_1 from filesystem scan"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn builds_folder_map_when_cache_missing_for_non_filesystem_backend(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("s3_bucket_no_cache");
        file_cache.create_dir_all(&base_path).await.unwrap();

        // Create folders on the filesystem but no .folder cache file
        file_cache
            .create_dir_all(&base_path.join("entry_from_fs"))
            .await
            .unwrap();

        // Configure for non-filesystem backend
        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Remote;

        let keeper = FolderKeeper::new(base_path.clone(), &cfg, file_cache.clone())
            .await
            .unwrap();
        let folders = keeper.list_folders().await.unwrap();

        // Should rebuild from filesystem since no cache exists
        assert!(
            folders.iter().any(|path| path.ends_with("entry_from_fs")),
            "Should rebuild from filesystem when cache is missing"
        );

        // Should persist the .folder file
        let list_path = base_path.join(".folder");
        assert!(
            file_cache.try_exists(&list_path).await.unwrap_or(false),
            ".folder should be created after rebuild"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn scans_nested_entry_paths_for_filesystem_backend(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("fs_bucket_nested");
        file_cache.create_dir_all(&base_path).await.unwrap();
        file_cache
            .create_dir_all(&base_path.join("entry").join("a"))
            .await
            .unwrap();
        file_cache
            .write_or_create(
                &base_path.join("entry").join("a").join(BLOCK_INDEX_FILE),
                SeekFrom::Start(0),
            )
            .await
            .unwrap();

        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Filesystem;

        let keeper = FolderKeeper::new(base_path.clone(), &cfg, file_cache.clone())
            .await
            .unwrap();
        let folders = keeper.list_folders().await.unwrap();

        assert!(
            folders.iter().any(|path| path.ends_with("entry/a")),
            "Should include nested entry path"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn ignores_dot_wal_but_not_regular_wal_dirs_for_filesystem_backend(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("fs_bucket_ignore_wal");
        file_cache.create_dir_all(&base_path).await.unwrap();
        file_cache
            .create_dir_all(&base_path.join("entry").join(".wal"))
            .await
            .unwrap();
        file_cache
            .create_dir_all(&base_path.join("entry").join("wal"))
            .await
            .unwrap();

        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Filesystem;

        let keeper = FolderKeeper::new(base_path.clone(), &cfg, file_cache.clone())
            .await
            .unwrap();
        let folders = keeper.list_folders().await.unwrap();

        assert!(
            !folders.iter().any(|path| path.ends_with("entry/.wal")),
            "Should ignore internal .wal directory"
        );
        assert!(
            folders.iter().any(|path| path.ends_with("entry/wal")),
            "Regular wal directory is not reserved and should be discoverable"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn scans_parent_and_nested_entries_when_both_have_index(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("fs_bucket_parent_and_nested");
        file_cache.create_dir_all(&base_path).await.unwrap();
        file_cache
            .create_dir_all(&base_path.join("entry"))
            .await
            .unwrap();
        file_cache
            .write_or_create(
                &base_path.join("entry").join(BLOCK_INDEX_FILE),
                SeekFrom::Start(0),
            )
            .await
            .unwrap();
        file_cache
            .create_dir_all(&base_path.join("entry").join("a"))
            .await
            .unwrap();
        file_cache
            .write_or_create(
                &base_path.join("entry").join("a").join(BLOCK_INDEX_FILE),
                SeekFrom::Start(0),
            )
            .await
            .unwrap();

        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Filesystem;
        let keeper = FolderKeeper::new(base_path.clone(), &cfg, file_cache.clone())
            .await
            .unwrap();
        let folders = keeper.list_folders().await.unwrap();

        assert!(folders.iter().any(|p| p.ends_with("entry")));
        assert!(folders.iter().any(|p| p.ends_with("entry/a")));
    }

    #[rstest]
    #[tokio::test]
    async fn ignores_legacy_wal_dir_when_dot_wal_is_missing(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("fs_bucket_legacy_wal");
        file_cache.create_dir_all(&base_path).await.unwrap();
        file_cache
            .create_dir_all(&base_path.join("entry").join("wal"))
            .await
            .unwrap();

        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Filesystem;

        let keeper = FolderKeeper::new(base_path.clone(), &cfg, file_cache.clone())
            .await
            .unwrap();
        let folders = keeper.list_folders().await.unwrap();

        assert!(
            !folders.iter().any(|path| path.ends_with("entry/wal")),
            "Should ignore legacy internal wal directory when .wal is absent"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn first_level_discovery_filters_nested_paths(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("fs_first_level_only");
        file_cache.create_dir_all(&base_path).await.unwrap();
        file_cache
            .create_dir_all(&base_path.join("bucket-1"))
            .await
            .unwrap();
        file_cache
            .create_dir_all(&base_path.join("bucket-1").join("entry"))
            .await
            .unwrap();

        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Filesystem;
        let keeper = FolderKeeper::new_with_depth(
            base_path.clone(),
            &cfg,
            DiscoveryDepth::FirstLevel,
            file_cache.clone(),
        )
        .await
        .unwrap();
        let folders = keeper.list_folders().await.unwrap();

        assert!(folders.iter().any(|p| p.ends_with("bucket-1")));
        assert!(!folders.iter().any(|p| p.ends_with("bucket-1/entry")));
    }

    #[rstest]
    #[tokio::test]
    async fn ignores_invalid_folder_map(#[future] path: PathBuf, file_cache: Arc<FileCache>) {
        let path = path.await;
        let base_path = path.join("bucket");
        file_cache.create_dir_all(&base_path).await.unwrap();

        {
            let list_path = base_path.join(".folder");
            let mut lock = file_cache
                .write_or_create(&list_path, SeekFrom::Start(0))
                .await
                .unwrap();
            lock.write_all(b"invalid-folder-map").unwrap();
            lock.flush().unwrap()
        };

        let mut cfg = Cfg::default();
        cfg.backend_config.backend_type = BackendType::Remote;
        let keeper = FolderKeeper::new(base_path.clone(), &cfg, file_cache.clone())
            .await
            .unwrap();
        let folders = keeper.list_folders().await.unwrap();
        assert!(folders.is_empty());
    }

    #[rstest]
    #[rstest]
    #[tokio::test]
    async fn does_not_persist_folder_map_in_replica_mode(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("replica_bucket");
        file_cache.create_dir_all(&base_path).await.unwrap();

        let mut cfg = Cfg::default();
        cfg.role = InstanceRole::Replica;

        let _ = FolderKeeper::new(base_path.clone(), &cfg, file_cache.clone())
            .await
            .unwrap();

        let list_path = base_path.join(".folder");
        assert!(
            !file_cache.try_exists(&list_path).await.unwrap_or(false),
            ".folder should not be created in replica mode"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn rebuilds_folder_map_from_fs_for_filesystem_backend(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("bucket");
        file_cache.create_dir_all(&base_path).await.unwrap();

        let list_path = base_path.join(".folder");
        let empty_map = FolderMap { items: vec![] };
        FolderKeeper::save_static(&list_path, &AsyncRwLock::new(empty_map), &file_cache)
            .await
            .unwrap();

        file_cache
            .create_dir_all(&base_path.join("entry_1"))
            .await
            .unwrap();

        let cfg = Cfg::default();
        let keeper = FolderKeeper::new(base_path.clone(), &cfg, file_cache.clone())
            .await
            .unwrap();
        let folders = keeper.list_folders().await.unwrap();
        assert!(folders.iter().any(|path| path.ends_with("entry_1")));
    }

    #[rstest]
    #[tokio::test]
    async fn add_folder_adds_parent_prefixes(#[future] path: PathBuf, file_cache: Arc<FileCache>) {
        let path = path.await;
        let base_path = path.join("bucket_add_parents");
        file_cache.create_dir_all(&base_path).await.unwrap();

        let keeper = FolderKeeper::new(base_path.clone(), &Cfg::default(), file_cache.clone())
            .await
            .unwrap();
        keeper.add_folder("a/b/c").await.unwrap();

        let folders = keeper.list_folders().await.unwrap();
        assert!(folders.iter().any(|p| p.ends_with("a")));
        assert!(folders.iter().any(|p| p.ends_with("a/b")));
        assert!(folders.iter().any(|p| p.ends_with("a/b/c")));
    }

    #[rstest]
    #[tokio::test]
    async fn rename_folder_renames_descendants(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("bucket_rename_descendants");
        file_cache.create_dir_all(&base_path).await.unwrap();

        let keeper = FolderKeeper::new(base_path.clone(), &Cfg::default(), file_cache.clone())
            .await
            .unwrap();
        keeper.add_folder("a/b/c").await.unwrap();
        keeper.rename_folder("a", "renamed").await.unwrap();

        let folders = keeper.list_folders().await.unwrap();
        assert!(!folders.iter().any(|p| p.ends_with("a")));
        assert!(!folders.iter().any(|p| p.ends_with("a/b")));
        assert!(!folders.iter().any(|p| p.ends_with("a/b/c")));
        assert!(folders.iter().any(|p| p.ends_with("renamed")));
        assert!(folders.iter().any(|p| p.ends_with("renamed/b")));
        assert!(folders.iter().any(|p| p.ends_with("renamed/b/c")));
    }

    #[rstest]
    #[tokio::test]
    async fn remove_folder_removes_descendants(
        #[future] path: PathBuf,
        file_cache: Arc<FileCache>,
    ) {
        let path = path.await;
        let base_path = path.join("bucket_remove_descendants");
        file_cache.create_dir_all(&base_path).await.unwrap();

        let keeper = FolderKeeper::new(base_path.clone(), &Cfg::default(), file_cache.clone())
            .await
            .unwrap();
        keeper.add_folder("a/b/c").await.unwrap();
        keeper.remove_folder("a").await.unwrap();

        let folders = keeper.list_folders().await.unwrap();
        assert!(!folders.iter().any(|p| p.ends_with("a")));
        assert!(!folders.iter().any(|p| p.ends_with("a/b")));
        assert!(!folders.iter().any(|p| p.ends_with("a/b/c")));
    }
}
