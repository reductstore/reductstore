// Copyright 2021-2026 ReductSoftware UG
// Licensed under the Apache License, Version 2.0
use crate::backend::{is_remote_object_not_found, BoxedBackend};
use log::debug;
use std::fs::File as StdFile;
use std::fs::OpenOptions as StdOpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tokio::runtime::{Handle, RuntimeFlavor};

#[derive(PartialEq, Clone, Debug)]
pub enum AccessMode {
    Read,
    ReadWrite,
}

pub struct File {
    inner: StdFile,
    backend: Arc<BoxedBackend>,
    path: PathBuf,
    last_synced: Instant,
    last_local_sync: Instant,
    is_synced: bool,
    is_locally_synced: bool,
    mode: AccessMode,
    ignore_write: bool, // read-only mode, write operations are ignored
}

pub struct OpenOptions {
    inner: StdOpenOptions,
    backend: Arc<BoxedBackend>,
    create: bool,
    mode: AccessMode,
    ignore_write: bool,
}

impl OpenOptions {
    pub(crate) fn new(backend: Arc<BoxedBackend>) -> Self {
        Self {
            inner: StdOpenOptions::new(),
            backend,
            create: false,
            mode: AccessMode::Read,
            ignore_write: false,
        }
    }

    pub fn read(&mut self, read: bool) -> &mut Self {
        self.inner.read(read);
        self
    }

    pub fn write(&mut self, write: bool) -> &mut Self {
        self.inner.write(write);
        if write {
            self.mode = AccessMode::ReadWrite;
        }
        self
    }

    pub fn ignore_write(&mut self, ignor_write: bool) -> &mut Self {
        self.ignore_write = ignor_write;
        self
    }

    pub fn create(&mut self, create: bool) -> &mut Self {
        self.inner.create(create);
        self.create = create;
        if create {
            self.mode = AccessMode::ReadWrite;
        }
        self
    }

    pub async fn open<P: AsRef<std::path::Path>>(&mut self, path: P) -> std::io::Result<File> {
        self.open_inner(path, false).await.map(|file| file.unwrap())
    }

    /// Return None only for a confirmed absent remote object or local file.
    pub(crate) async fn open_if_exists<P: AsRef<std::path::Path>>(
        &mut self,
        path: P,
    ) -> std::io::Result<Option<File>> {
        self.open_inner(path, true).await
    }

    async fn open_inner<P: AsRef<std::path::Path>>(
        &mut self,
        path: P,
        missing_is_none: bool,
    ) -> std::io::Result<Option<File>> {
        let create = self.create && !self.ignore_write;
        if self.ignore_write {
            self.inner.write(false);
            self.inner.create(false);
        }

        let backend_path = self.backend.path().clone();
        let full_path = backend_path.join(path.as_ref());
        if create {
            if let Some(parent) = full_path.parent() {
                if parent != backend_path.as_path() {
                    self.backend.create_dir_all(parent).await?;
                }
            }
        }

        if !full_path.try_exists()? {
            // the call initiates downloading the file from remote storage if needed
            if let Err(err) = self.backend.download(&full_path).await {
                if missing_is_none && is_remote_object_not_found(&err) {
                    return Ok(None);
                }
                if !create || !is_remote_object_not_found(&err) {
                    return Err(err);
                }
            }
        }

        let file = match self.inner.open(full_path.clone()) {
            Err(err)
                if missing_is_none
                    && self.backend.is_local()
                    && err.kind() == std::io::ErrorKind::NotFound =>
            {
                return Ok(None);
            }
            result => result?,
        };
        Ok(Some(File {
            inner: file,
            backend: Arc::clone(&self.backend),
            path: full_path,
            last_synced: Instant::now(),
            last_local_sync: Instant::now(),
            is_synced: true,
            is_locally_synced: true,
            mode: self.mode.clone(),
            ignore_write: self.ignore_write,
        }))
    }
}

impl File {
    fn run_blocking_io<T>(op: impl FnOnce() -> std::io::Result<T>) -> std::io::Result<T> {
        match Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(op)
            }
            _ => op(),
        }
    }

    pub async fn sync_all(&mut self) -> std::io::Result<()> {
        if self.ignore_write {
            return Ok(());
        }

        if self.is_synced() {
            return Ok(());
        }

        debug!("File {} synced to storage backend", self.path.display());

        Self::run_blocking_io(|| self.inner.sync_all())?;
        self.backend.upload(&self.path).await?;
        self.last_synced = Instant::now();
        self.last_local_sync = self.last_synced;
        self.is_synced = true;
        self.is_locally_synced = true;
        Ok(())
    }

    /// Flush data to local filesystem without triggering remote upload.
    pub async fn flush_local(&mut self) -> std::io::Result<()> {
        if self.ignore_write {
            return Ok(());
        }

        self.is_synced = false;

        Self::run_blocking_io(|| self.inner.sync_all())?;
        self.last_local_sync = Instant::now();
        self.is_locally_synced = true;
        Ok(())
    }

    pub fn metadata(&self) -> std::io::Result<std::fs::Metadata> {
        self.inner.metadata()
    }

    pub fn set_len(&mut self, size: u64) -> std::io::Result<()> {
        if self.ignore_write {
            return Ok(());
        }

        self.is_synced = false;
        self.is_locally_synced = false;
        Self::run_blocking_io(|| self.inner.set_len(size))
    }

    // Specifically for cache management
    pub fn last_synced(&self) -> std::time::Instant {
        self.last_synced
    }

    pub fn is_synced(&self) -> bool {
        self.is_synced
    }

    pub fn last_local_sync(&self) -> std::time::Instant {
        self.last_local_sync
    }

    pub fn is_locally_synced(&self) -> bool {
        self.is_locally_synced
    }

    #[allow(dead_code)]
    pub fn path(&self) -> &PathBuf {
        &self.path
    }

    pub fn mode(&self) -> &AccessMode {
        &self.mode
    }

    pub async fn access(&self) -> std::io::Result<()> {
        self.backend
            .update_local_cache(&self.path, &self.mode)
            .await
    }
}

impl Read for File {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        Self::run_blocking_io(|| self.inner.read(buf))
    }
}

impl Write for File {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.ignore_write {
            return Ok(buf.len());
        }
        self.is_synced = false;
        self.is_locally_synced = false;
        Self::run_blocking_io(|| self.inner.write(buf))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if self.ignore_write {
            return Ok(());
        }
        Self::run_blocking_io(|| self.inner.flush())
    }
}

impl Seek for File {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        Self::run_blocking_io(|| self.inner.seek(pos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{ObjectMetadata, StorageBackend};
    use async_trait::async_trait;
    use mockall::mock;
    use rstest::*;
    use std::fs;
    use std::path::{Path, PathBuf};
    use tempfile::tempdir;

    mod open_options {
        use super::*;
        use crate::backend::remote_object_not_found;
        use std::fs;

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn test_open_options_read(mut mock_backend: MockBackend) {
            let path = mock_backend.path().to_path_buf();
            let copy_path = path.clone();

            // download because it does not exist in cache
            mock_backend.expect_download().times(1).returning(move |p| {
                assert_eq!(p, copy_path.join("non-existing.txt").as_path());
                fs::create_dir_all(p.parent().unwrap()).unwrap();
                fs::write(&copy_path.join("non-existing.txt"), "content").unwrap();
                Ok(())
            });

            let file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .read(true)
                .open("non-existing.txt")
                .await
                .unwrap();

            assert_eq!(file.mode(), &AccessMode::Read);
            assert!(file.is_synced());
            assert_eq!(file.path(), &path.join("non-existing.txt"));
            assert_eq!(file.metadata().unwrap().len(), 7);
        }

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn test_open_options_read_existing(mut mock_backend: MockBackend) {
            let path = mock_backend.path().to_path_buf();

            // no download because it exists in cache
            mock_backend.expect_download().times(0);

            let file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .read(true)
                .open("test.txt")
                .await
                .unwrap();

            assert_eq!(file.mode(), &AccessMode::Read);
            assert!(file.is_synced());
            assert_eq!(file.path(), &path.join("test.txt"));
            assert_eq!(file.metadata().unwrap().len(), 7);
        }

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn test_open_options_create_ignore_file_not_exist(mut mock_backend: MockBackend) {
            let path = mock_backend.path().to_path_buf();
            let copy_path = path.clone();

            mock_backend.expect_create_dir_all().times(0);

            mock_backend.expect_download().times(1).returning(move |p| {
                assert_eq!(p, copy_path.join("new_file.txt").as_path());
                Err(remote_object_not_found("new_file.txt"))
            });

            let file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .write(true)
                .create(true)
                .open("new_file.txt")
                .await
                .unwrap();

            assert_eq!(file.mode(), &AccessMode::ReadWrite);
            assert!(file.is_synced());
            assert_eq!(file.path(), &path.join("new_file.txt"));
            assert_eq!(file.metadata().unwrap().len(), 0);
        }

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn test_open_options_create_nested_parent_directory(mut mock_backend: MockBackend) {
            let path = mock_backend.path().to_path_buf();
            let copy_path = path.clone();

            mock_backend
                .expect_create_dir_all()
                .times(1)
                .returning(move |p| {
                    fs::create_dir_all(p)?;
                    Ok(())
                });
            mock_backend.expect_download().times(1).returning(move |p| {
                assert_eq!(p, copy_path.join("missing/parent/new_file.txt").as_path());
                Err(remote_object_not_found("missing/parent/new_file.txt"))
            });

            let file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .write(true)
                .create(true)
                .open("missing/parent/new_file.txt")
                .await
                .unwrap();

            assert_eq!(file.mode(), &AccessMode::ReadWrite);
            assert_eq!(file.path(), &path.join("missing/parent/new_file.txt"));
            assert_eq!(file.metadata().unwrap().len(), 0);
        }

        #[rstest]
        #[case(false)]
        #[case(true)]
        #[tokio::test(flavor = "current_thread")]
        async fn ordinary_download_errors_are_propagated(
            mut mock_backend: MockBackend,
            #[case] create: bool,
        ) {
            let path = mock_backend.path().join("missing.txt");
            mock_backend.expect_download().times(1).returning(|_| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "local parent missing",
                ))
            });
            let result = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .read(true)
                .write(create)
                .create(create)
                .open(&path)
                .await;
            let err = match result {
                Err(err) => err,
                Ok(_) => panic!("expected error"),
            };
            assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
            assert_eq!(err.to_string(), "local parent missing");
            assert!(!path.exists());
        }

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn missing_remote_object_is_returned_without_create(mut mock_backend: MockBackend) {
            mock_backend
                .expect_download()
                .times(1)
                .returning(|_| Err(remote_object_not_found("missing.txt")));
            let result = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .read(true)
                .open("missing.txt")
                .await;
            let err = match result {
                Err(err) => err,
                Ok(_) => panic!("expected error"),
            };
            assert!(is_remote_object_not_found(&err));
        }
    }

    mod sync {
        use super::*;
        use std::io::Write;

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn test_file_sync_all(mut mock_backend: MockBackend) {
            let path = mock_backend.path().to_path_buf();

            // expect upload when syncing
            mock_backend.expect_upload().times(1).returning(move |p| {
                assert_eq!(p, path.join("test.txt").as_path());
                Ok(())
            });

            let mut file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .write(true)
                .open("test.txt")
                .await
                .unwrap();

            assert!(file.is_synced());
            assert!(file.is_locally_synced());
            file.write_all(b" more").unwrap();
            assert!(!file.is_synced());
            assert!(!file.is_locally_synced());
            file.sync_all().await.unwrap();
            assert!(file.is_synced());
            assert!(file.is_locally_synced());
        }

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn test_flush_local_does_not_upload(mut mock_backend: MockBackend) {
            mock_backend.expect_upload().times(0);

            let mut file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .write(true)
                .open("test.txt")
                .await
                .unwrap();

            assert!(file.is_synced());
            file.write_all(b" more").unwrap();
            assert!(!file.is_synced());
            assert!(!file.is_locally_synced());

            file.flush_local().await.unwrap();

            assert!(!file.is_synced());
            assert!(file.is_locally_synced());
        }

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn test_is_sync_after_write(mock_backend: MockBackend) {
            let mut file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .write(true)
                .open("test.txt")
                .await
                .unwrap();

            assert!(file.is_synced());
            file.write_all(b" more").unwrap();
            assert!(!file.is_synced());
        }

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn test_is_sync_after_set_len(mock_backend: MockBackend) {
            let mut file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .write(true)
                .open("test.txt")
                .await
                .unwrap();

            assert!(file.is_synced());
            file.set_len(10).unwrap();
            assert!(!file.is_synced());
        }
    }

    mod access {
        use super::*;

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn test_file_access_read(mut mock_backend: MockBackend) {
            let path = mock_backend.path().to_path_buf();

            // expect update_local_cache when accessing
            mock_backend
                .expect_update_local_cache()
                .times(1)
                .returning(move |p, mode| {
                    assert_eq!(p, path.join("test.txt").as_path());
                    assert_eq!(mode, &AccessMode::Read);
                    Ok(())
                });

            let file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .read(true)
                .open("test.txt")
                .await
                .unwrap();

            file.access().await.unwrap();
        }

        #[rstest]
        #[tokio::test(flavor = "current_thread")]
        async fn test_file_access_read_write(mut mock_backend: MockBackend) {
            let path = mock_backend.path().to_path_buf();

            // expect update_local_cache when accessing
            mock_backend
                .expect_update_local_cache()
                .times(1)
                .returning(move |p, mode| {
                    assert_eq!(p, path.join("test.txt").as_path());
                    assert_eq!(mode, &AccessMode::ReadWrite);
                    Ok(())
                });

            let file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .write(true)
                .open("test.txt")
                .await
                .unwrap();

            file.access().await.unwrap();
        }
    }

    mod read_only {
        use super::*;
        use std::io::Write;

        #[rstest]
        #[tokio::test]
        async fn test_file_write_ignored(mut mock_backend: MockBackend) {
            let path = mock_backend.path().to_path_buf();

            // no upload expected because write is ignored
            mock_backend.expect_upload().times(0);

            let mut file = OpenOptions::new(Arc::new(Box::new(mock_backend)))
                .read(true)
                .write(true)
                .create(true)
                .ignore_write(true)
                .open("test.txt")
                .await
                .unwrap();

            assert!(file.is_synced());
            let bytes_written = file.write(b" more").unwrap();
            assert_eq!(bytes_written, 5);
            assert!(file.is_synced());
            file.sync_all().await.unwrap();
            assert!(file.is_synced());

            // check that the file content is unchanged
            let content = fs::read_to_string(path.join("test.txt")).unwrap();
            assert_eq!(content, "content");
        }
    }

    mock! {
        pub Backend {}

        #[async_trait]
        impl StorageBackend for Backend {
            fn path(&self) -> &PathBuf;
            async fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()>;
            async fn remove(&self, path: &Path) -> std::io::Result<()>;
            async fn remove_dir_all(&self, path: &Path) -> std::io::Result<()>;
            async fn create_dir_all(&self, path: &Path) -> std::io::Result<()>;
            async fn read_dir(&self, path: &Path) -> std::io::Result<Vec<PathBuf>>;
            async fn try_exists(&self, path: &Path) -> std::io::Result<bool>;
            async fn upload(&self, path: &Path) -> std::io::Result<()>;
            async fn download(&self, path: &Path) -> std::io::Result<()>;
            async fn update_local_cache(&self, path: &Path, mode: &AccessMode) -> std::io::Result<()>;
            async fn invalidate_locally_cached_files(&self) -> Vec<PathBuf>;
            async fn remove_from_local_cache_if_unused(&self, path: &Path) -> std::io::Result<bool>;
            async fn get_stats(&self, path: &Path) -> std::io::Result<Option<ObjectMetadata>>;
            async fn remove_from_local_cache(&self, path: &Path) -> std::io::Result<()>;
        }

    }

    #[fixture]
    fn mock_backend(path: PathBuf) -> MockBackend {
        // create the file in cache
        fs::create_dir_all(path.as_path()).unwrap();
        fs::write(&path.join("test.txt"), "content").unwrap();

        let mut backend = MockBackend::new();
        backend.expect_path().return_const(path.clone());
        backend
    }

    #[fixture]
    fn path() -> PathBuf {
        tempdir().unwrap().keep()
    }
}
