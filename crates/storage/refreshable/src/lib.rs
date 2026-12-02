// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! A [`Storage`] wrapper that transparently refreshes credentials and retries once on
//! failure.
//!
//! This is fork-only functionality with no upstream equivalent: it exists to back the
//! REST catalog's vended-storage-credentials feature for tables whose credentials expire
//! while a `FileIO` built once, up front, is held and reused across many requests. It is
//! built entirely against `iceberg`'s public `Storage`/`StorageFactory` traits (see
//! `iceberg::io::storage::mod` for their contract) and `iceberg-storage-opendal`'s public
//! API — it never reaches into either crate's internals, so it stays out of the way of
//! future upstream syncs.
//!
//! Every [`Storage`] method call is retried at most once: on any error, credentials are
//! refreshed via the injected [`StorageCredentialsLoader`] and the whole backend is
//! rebuilt, then the original call is retried against the fresh backend. This is
//! deliberately coarse (call-level, not request-level) and deliberately triggers on any
//! error rather than trying to classify auth-shaped failures specifically — see the
//! [`RefreshableStorage`] docs for why.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, OutputFile, PROP_METADATA_LOCATION,
    PROP_TABLE_IDENT, Storage, StorageConfig, StorageCredential, StorageCredentialsLoader,
    StorageFactory,
};
use iceberg::{Error, ErrorKind, NamespaceIdent, Result, TableIdent};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use serde::{Deserialize, Serialize};

/// Shared, mutable state behind a [`RefreshableStorage`]. Lives behind a single `Arc` so
/// that cloning the outer handle (as `new_input`/`new_output` must, to hand a
/// `Storage`-implementing value to [`InputFile`]/[`OutputFile`]) shares state rather than
/// forking it — a refresh performed via one clone must be visible to every other clone
/// and to every already-issued `InputFile`/`OutputFile`.
struct State {
    /// The current backend and the credential version it was built with, updated
    /// together so a reader never observes a backend paired with the wrong version.
    current: RwLock<(Arc<dyn Storage>, u64)>,
    /// Factory used to (re)build the backend from merged base + credential properties.
    /// Defaults to [`OpenDalResolvingStorageFactory`], which resolves the concrete
    /// backend per call from the path's scheme rather than once at construction time —
    /// so, unlike the old fork design, this needs no separate scheme tracking at all.
    factory: Arc<dyn StorageFactory>,
    /// Base configuration properties (endpoint, region, etc.), excluding the two internal
    /// props consumed by [`RefreshableStorageFactory::build`].
    base_props: HashMap<String, String>,
    /// The per-prefix storage credentials the backend is built with
    /// ([`StorageConfig::storage_credentials`]): those the catalog vended, each replaced by
    /// the loader's credential for the same prefix once refreshed. Only `refresh` changes
    /// them, under `refresh_lock`.
    credentials: std::sync::Mutex<Vec<StorageCredential>>,
    credentials_loader: Arc<dyn StorageCredentialsLoader>,
    location: String,
    table_ident: TableIdent,
    /// Serializes calls to `credentials_loader` so concurrent failures caused by the same
    /// stale credentials trigger exactly one refresh, not a thundering herd.
    refresh_lock: tokio::sync::Mutex<()>,
}

impl State {
    fn current(&self) -> (Arc<dyn Storage>, u64) {
        let guard = self.current.read().expect("current lock poisoned");
        (guard.0.clone(), guard.1)
    }

    /// Refreshes credentials and rebuilds the backend, unless another caller already did
    /// so since `seen_version` was read (double-checked locking: cheap fast path with no
    /// lock contention when a refresh already happened, `refresh_lock` serializes the
    /// actual loader call when one is genuinely needed).
    async fn refresh(&self, seen_version: u64) -> Result<()> {
        if self.current.read().expect("current lock poisoned").1 > seen_version {
            return Ok(());
        }

        let _guard = self.refresh_lock.lock().await;

        if self.current.read().expect("current lock poisoned").1 > seen_version {
            return Ok(());
        }

        let new_creds = self
            .credentials_loader
            .load_credentials(&self.table_ident, &self.location)
            .await?;
        let credentials = {
            let mut credentials = self.credentials.lock().expect("credentials lock poisoned");
            credentials.retain(|credential| credential.prefix() != new_creds.prefix());
            credentials.push(new_creds);
            credentials.clone()
        };
        let new_backend = self
            .factory
            .build(&storage_config(&self.base_props, credentials))?;

        let mut guard = self.current.write().expect("current lock poisoned");
        let new_version = guard.1 + 1;
        *guard = (new_backend, new_version);
        Ok(())
    }
}

/// Wraps the [`FileRead`] a backend returns from `reader()` so that *every*
/// subsequent `.read()` call gets the same refresh-and-retry-once protection as a
/// direct [`RefreshableStorage`] method call — not just the call that constructed it.
///
/// This matters because a reader is typically obtained once and then used for many
/// range reads over the lifetime of a long read (e.g. a Parquet scan reading many row
/// groups) — exactly the scenario a credential expiring mid-flight needs to survive,
/// and exactly what retrying only the initial `reader()` construction would miss.
///
/// The current inner reader is held across calls behind a `tokio::sync::RwLock`
/// rather than rebuilt on every `.read()` — every `Storage` method call rebuilds its
/// backend's whole `opendal::Operator` from config, so re-resolving *that* on every
/// single range read (as an earlier version of this wrapper did) would multiply that
/// cost by the number of reads in a long scan instead of paying it once. Concurrent
/// reads (e.g. parallel row-group fetches against the same file) share a read lock
/// and aren't serialized on the happy path; only a failure-triggered rebuild briefly
/// takes the write lock to swap in a freshly-built reader. This mirrors this crate's
/// predecessor's own `RetryableReader` design exactly, including its reasoning.
struct RefreshableReader {
    state: Arc<State>,
    path: String,
    inner: tokio::sync::RwLock<(Box<dyn FileRead>, u64)>,
}

#[async_trait]
impl FileRead for RefreshableReader {
    async fn read(&self, range: std::ops::Range<u64>) -> Result<Bytes> {
        let attempt = { self.inner.read().await.0.read(range.clone()).await };

        match attempt {
            Ok(v) => Ok(v),
            Err(original_err) => {
                let seen_version = self.inner.read().await.1;
                self.state.refresh(seen_version).await?;
                let (backend, new_version) = self.state.current();
                let new_inner = backend
                    .reader(&self.path)
                    .await
                    .map_err(|e| e.with_context("original_error", original_err.to_string()))?;
                let result = new_inner.read(range).await;
                *self.inner.write().await = (new_inner, new_version);
                result.map_err(|e| e.with_context("original_error", original_err.to_string()))
            }
        }
    }
}

/// A [`Storage`] that wraps another [`Storage`] (by default, any backend
/// [`iceberg-storage-opendal`](iceberg_storage_opendal) can build) and transparently
/// refreshes credentials on failure.
///
/// # Retry behavior
///
/// Every call is retried **at most once**: on any `Err`, credentials are refreshed and
/// the backend rebuilt, then the same call is retried against the fresh backend — whether
/// that retry succeeds or fails, its result is returned as-is (no further retries, no
/// backoff). This is deliberate, not a simplification of a more precise design:
///
/// - The wrapped backend's errors don't reliably distinguish "credentials are stale" from
///   any other failure. `iceberg-storage-opendal` maps every `opendal::Error` to a single
///   flat `ErrorKind::Unexpected` regardless of cause, and a non-opendal `Storage`
///   implementation isn't obligated to preserve any particular error shape at all — so
///   there is no reliable signal to key a narrower heuristic on at this layer.
/// - Retrying on any error, unconditionally, is exact parity with this crate's
///   predecessor (an opendal-accessor-level wrapper), which had no error-kind filter
///   either.
///
/// `delete_stream` is one exception: the input `Stream` is consumed by the first
/// attempt and can't be safely replayed, so it is never retried — a failure always
/// propagates immediately, matching this crate's predecessor's already-accepted lack of
/// retry for several stream-based operations.
///
/// `reader`/`writer` are handled specially, since both return a long-lived object
/// rather than a single result:
/// - `reader()`'s returned [`FileRead`] is wrapped ([`RefreshableReader`]) so every
///   subsequent `.read()` call gets this same retry-once treatment, not just the call
///   that constructed it — this crate's predecessor gave every read this protection
///   for a reader's whole lifetime (via an opendal-level accessor wrapper), and a
///   long-lived reader used for many range reads (e.g. a Parquet scan) is exactly the
///   scenario this whole mechanism exists to protect.
/// - `writer()`'s returned [`FileWrite`] is NOT wrapped this way — see its own doc
///   comment for why a stateful writer can't safely retry a failed write against a
///   freshly-constructed one.
pub struct RefreshableStorage {
    /// `None` only after deserialization, which cannot reconstruct live credential state
    /// (the credentials loader and current backend are never serializable) — every method
    /// returns an error in that case rather than panicking.
    state: Option<Arc<State>>,
}

impl Clone for RefreshableStorage {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
        }
    }
}

impl fmt::Debug for RefreshableStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RefreshableStorage").finish()
    }
}

// Manual, always-empty Serialize/Deserialize so this can satisfy `#[typetag::serde]`'s
// requirement on `Storage` despite genuinely holding no serializable state — mirrors how
// this crate's predecessor's `Refreshable` variant `#[serde(skip)]`-ed its backend field.
impl Serialize for RefreshableStorage {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: serde::Serializer {
        serializer.serialize_unit()
    }
}

impl<'de> Deserialize<'de> for RefreshableStorage {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where D: serde::Deserializer<'de> {
        <()>::deserialize(deserializer)?;
        Ok(Self { state: None })
    }
}

/// The configuration a backend is built from: the base props, with each credential applied to
/// locations under its prefix by the inner factory.
fn storage_config(
    base_props: &HashMap<String, String>,
    credentials: Vec<StorageCredential>,
) -> StorageConfig {
    StorageConfig::builder()
        .props(base_props.clone())
        .storage_credentials(credentials)
        .build()
}

impl RefreshableStorage {
    #[allow(clippy::too_many_arguments)]
    fn new(
        initial_backend: Arc<dyn Storage>,
        factory: Arc<dyn StorageFactory>,
        base_props: HashMap<String, String>,
        credentials: Vec<StorageCredential>,
        credentials_loader: Arc<dyn StorageCredentialsLoader>,
        location: String,
        table_ident: TableIdent,
    ) -> Self {
        Self {
            state: Some(Arc::new(State {
                current: RwLock::new((initial_backend, 0)),
                factory,
                base_props,
                credentials: std::sync::Mutex::new(credentials),
                credentials_loader,
                location,
                table_ident,
                refresh_lock: tokio::sync::Mutex::new(()),
            })),
        }
    }

    fn state(&self) -> Result<&Arc<State>> {
        self.state.as_ref().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "RefreshableStorage: deserialized instance has no live credential state and \
                 cannot perform I/O",
            )
        })
    }
}

/// Refreshes credentials (double-checked against `seen_version`) and retries `op`
/// against the freshly-refreshed backend. If `op` also fails, `original_err` is
/// attached as context on the final error — so a caller debugging the failure can see
/// what the *first* attempt failed with too, not just whatever the retry hit, which
/// may be an unrelated, more confusing symptom (e.g. credentials refresh successfully
/// but the retry then 404s for a genuinely separate reason).
async fn refresh_and_retry<T, F, Fut>(
    state: &State,
    seen_version: u64,
    original_err: Error,
    op: F,
) -> Result<T>
where
    F: FnOnce(Arc<dyn Storage>) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    state.refresh(seen_version).await?;
    let (backend, _) = state.current();
    op(backend)
        .await
        .map_err(|e| e.with_context("original_error", original_err.to_string()))
}

#[async_trait]
#[typetag::serde(name = "RefreshableStorage")]
impl Storage for RefreshableStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let state = self.state()?;
        let (backend, version) = state.current();
        match backend.exists(path).await {
            Ok(v) => Ok(v),
            Err(e) => {
                refresh_and_retry(state, version, e, |b| async move { b.exists(path).await }).await
            }
        }
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let state = self.state()?;
        let (backend, version) = state.current();
        match backend.metadata(path).await {
            Ok(v) => Ok(v),
            Err(e) => {
                refresh_and_retry(state, version, e, |b| async move { b.metadata(path).await })
                    .await
            }
        }
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let state = self.state()?;
        let (backend, version) = state.current();
        match backend.read(path).await {
            Ok(v) => Ok(v),
            Err(e) => {
                refresh_and_retry(state, version, e, |b| async move { b.read(path).await }).await
            }
        }
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let state = Arc::clone(self.state()?);
        let (backend, version) = state.current();
        let (inner, version) = match backend.reader(path).await {
            Ok(r) => (r, version),
            Err(e) => {
                state.refresh(version).await?;
                let (backend, version) = state.current();
                let inner = backend
                    .reader(path)
                    .await
                    .map_err(|e2| e2.with_context("original_error", e.to_string()))?;
                (inner, version)
            }
        };
        Ok(Box::new(RefreshableReader {
            state,
            path: path.to_string(),
            inner: tokio::sync::RwLock::new((inner, version)),
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let state = self.state()?;
        let (backend, version) = state.current();
        match backend.write(path, bs.clone()).await {
            Ok(v) => Ok(v),
            Err(e) => {
                refresh_and_retry(
                    state,
                    version,
                    e,
                    |b| async move { b.write(path, bs).await },
                )
                .await
            }
        }
    }

    /// Unlike `reader()`, the returned [`FileWrite`] is NOT wrapped with per-call
    /// retry — only this construction call is retried. A writer is frequently
    /// stateful (e.g. a multipart upload accumulating state across `.write()` calls),
    /// so a write that fails partway through can't be safely retried by constructing
    /// a fresh writer and replaying just the failed call: any bytes already
    /// successfully written to the old, now-abandoned writer would be silently lost
    /// rather than replayed, potentially producing truncated output. Reads don't
    /// have this problem — a range read is naturally idempotent, so retrying it
    /// against a freshly-constructed reader is always safe.
    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let state = self.state()?;
        let (backend, version) = state.current();
        match backend.writer(path).await {
            Ok(v) => Ok(v),
            Err(e) => {
                refresh_and_retry(state, version, e, |b| async move { b.writer(path).await }).await
            }
        }
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let state = self.state()?;
        let (backend, version) = state.current();
        match backend.delete(path).await {
            Ok(v) => Ok(v),
            Err(e) => {
                refresh_and_retry(state, version, e, |b| async move { b.delete(path).await }).await
            }
        }
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let state = self.state()?;
        let (backend, version) = state.current();
        match backend.delete_prefix(path).await {
            Ok(v) => Ok(v),
            Err(e) => {
                refresh_and_retry(
                    state,
                    version,
                    e,
                    |b| async move { b.delete_prefix(path).await },
                )
                .await
            }
        }
    }

    /// Not retried — see the [`RefreshableStorage`] docs.
    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        self.state()?.current().0.delete_stream(paths).await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.state()?;
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.state()?;
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

/// A [`StorageFactory`] that builds a [`RefreshableStorage`].
///
/// Inject it at catalog construction time via `with_storage_factory`. At table-load time
/// the catalog populates [`StorageConfig`] with the table identity and metadata location
/// (`FileIOBuilder::with_table_ident`/`with_location`); `build()` reads those to give the
/// credentials loader context on every refresh.
///
/// By default, credentials are refreshed against a backend built via
/// [`OpenDalResolvingStorageFactory`] (auto-detecting S3/GCS/OSS/ADLS/etc. from each
/// path), so one injected factory instance can serve tables across multiple storage
/// backends. Use [`RefreshableStorageFactory::with_factory`] to scope it to a specific,
/// pre-configured [`StorageFactory`] instead.
///
/// # Example
///
/// ```rust,no_run
/// use std::sync::Arc;
///
/// use iceberg::io::StorageCredentialsLoader;
/// use iceberg_storage_refreshable::RefreshableStorageFactory;
///
/// // Implement your own loader:
/// // let loader: Arc<dyn StorageCredentialsLoader> = ...;
/// // let factory = Arc::new(RefreshableStorageFactory::new(loader));
/// // catalog_config.with_storage_factory(factory);
/// ```
#[derive(Debug, Serialize, Deserialize)]
pub struct RefreshableStorageFactory {
    /// `None` only after deserialization (field is skipped).
    #[serde(skip)]
    credentials_loader: Option<Arc<dyn StorageCredentialsLoader>>,
    /// `None` means "use the default `OpenDalResolvingStorageFactory`", resolved lazily at
    /// `build()` time rather than eagerly in `new()` so a plain `#[serde(skip)]` (with no
    /// `Default` requirement on `Arc<dyn StorageFactory>`) suffices here too.
    #[serde(skip)]
    inner_factory: Option<Arc<dyn StorageFactory>>,
}

impl RefreshableStorageFactory {
    /// Creates a new factory that refreshes credentials via `credentials_loader`, building
    /// backends via the default [`OpenDalResolvingStorageFactory`].
    pub fn new(credentials_loader: Arc<dyn StorageCredentialsLoader>) -> Self {
        Self {
            credentials_loader: Some(credentials_loader),
            inner_factory: None,
        }
    }

    /// Scopes this factory to build backends via `factory` instead of the default
    /// [`OpenDalResolvingStorageFactory`] — e.g. a pre-configured
    /// `iceberg_storage_opendal::OpenDalStorageFactory::S3 { .. }` for a caller that only
    /// ever serves one backend and wants to avoid per-call scheme resolution.
    pub fn with_factory(mut self, factory: Arc<dyn StorageFactory>) -> Self {
        self.inner_factory = Some(factory);
        self
    }
}

#[typetag::serde]
impl StorageFactory for RefreshableStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        let loader = self.credentials_loader.as_ref().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "RefreshableStorageFactory: credentials loader unavailable after deserialization",
            )
        })?;

        // Extract runtime context from props, stripping the internal keys so they don't
        // leak into the wrapped backend's own configuration.
        let mut props = config.props().clone();
        let location = props.remove(PROP_METADATA_LOCATION).unwrap_or_default();
        let table_ident = props
            .remove(PROP_TABLE_IDENT)
            .and_then(|s| serde_json::from_str::<TableIdent>(&s).ok())
            .unwrap_or_else(|| {
                TableIdent::new(
                    NamespaceIdent::new("unknown".to_string()),
                    "unknown".to_string(),
                )
            });

        let inner_factory = self
            .inner_factory
            .clone()
            .unwrap_or_else(|| Arc::new(OpenDalResolvingStorageFactory::new()));

        // Keep the catalog's per-prefix credentials: the inner factory routes each location to
        // the credential for its prefix, and a refresh replaces them prefix by prefix.
        let credentials = config.storage_credentials().to_vec();
        let initial_backend = inner_factory.build(&storage_config(&props, credentials.clone()))?;

        Ok(Arc::new(RefreshableStorage::new(
            initial_backend,
            inner_factory,
            props,
            credentials,
            Arc::clone(loader),
            location,
            table_ident,
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use iceberg::io::StorageCredential;

    use super::*;

    /// A minimal in-memory [`Storage`]/[`StorageFactory`] pair, independent of
    /// `iceberg-storage-opendal`, so these tests stay fast and exercise only this crate's
    /// own retry/refresh logic. `fail_until_version` lets a test simulate "this backend
    /// works once a specific credential version is loaded".
    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct FakeStorage {
        version: u64,
        #[serde(skip)]
        fail_until_version: u64,
        #[serde(skip)]
        reader_calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    #[typetag::serde(name = "FakeStorage")]
    impl Storage for FakeStorage {
        async fn exists(&self, _path: &str) -> Result<bool> {
            if self.version < self.fail_until_version {
                Err(Error::new(ErrorKind::Unexpected, "stale credentials"))
            } else {
                Ok(true)
            }
        }
        async fn metadata(&self, _path: &str) -> Result<FileMetadata> {
            unimplemented!()
        }
        async fn read(&self, _path: &str) -> Result<Bytes> {
            unimplemented!()
        }
        async fn reader(&self, _path: &str) -> Result<Box<dyn FileRead>> {
            self.reader_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(FakeReader {
                version: self.version,
                fail_until_version: self.fail_until_version,
            }))
        }
        async fn write(&self, _path: &str, _bs: Bytes) -> Result<()> {
            unimplemented!()
        }
        async fn writer(&self, _path: &str) -> Result<Box<dyn FileWrite>> {
            unimplemented!()
        }
        async fn delete(&self, _path: &str) -> Result<()> {
            unimplemented!()
        }
        async fn delete_prefix(&self, _path: &str) -> Result<()> {
            unimplemented!()
        }
        async fn delete_stream(&self, _paths: BoxStream<'static, String>) -> Result<()> {
            unimplemented!()
        }
        fn new_input(&self, _path: &str) -> Result<InputFile> {
            unimplemented!()
        }
        fn new_output(&self, _path: &str) -> Result<OutputFile> {
            unimplemented!()
        }
    }

    /// A [`FileRead`] whose `.read()` succeeds only once `version >= fail_until_version`
    /// — fixed at construction time (mirrors the version the *backend* that built it was
    /// built with), so a reader obtained before a refresh keeps failing on every `.read()`
    /// call even after a later, separately-obtained backend would succeed. This is what
    /// makes `reader_retries_individual_read_calls_not_just_construction` a meaningful
    /// test of [`RefreshableReader`] specifically, not just of `reader()`'s construction.
    struct FakeReader {
        version: u64,
        fail_until_version: u64,
    }

    #[async_trait]
    impl FileRead for FakeReader {
        async fn read(&self, _range: std::ops::Range<u64>) -> Result<Bytes> {
            if self.version < self.fail_until_version {
                Err(Error::new(ErrorKind::Unexpected, "stale credentials"))
            } else {
                Ok(Bytes::from_static(b"data"))
            }
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct FakeStorageFactory {
        fail_until_version: u64,
        /// Shared across every `FakeStorage` this factory builds, so a test can
        /// count how many times `FakeStorage::reader()` was called -- i.e. how many
        /// times the (simulated) backend operator was rebuilt.
        #[serde(skip)]
        reader_calls: Arc<AtomicUsize>,
    }

    #[typetag::serde]
    impl StorageFactory for FakeStorageFactory {
        fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
            // Credentials arrive per prefix, as a real backend receives them.
            let version = config
                .storage_credentials()
                .iter()
                .find_map(|credential| credential.config().get("version"))
                .or_else(|| config.get("version"))
                .map(|v| v.parse().unwrap())
                .unwrap_or(0);
            Ok(Arc::new(FakeStorage {
                version,
                fail_until_version: self.fail_until_version,
                reader_calls: Arc::clone(&self.reader_calls),
            }))
        }
    }

    /// Returns credentials whose `config` bumps `version` by one each call, and tracks how
    /// many times it was invoked.
    struct TrackingLoader {
        call_count: AtomicUsize,
    }

    impl fmt::Debug for TrackingLoader {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("TrackingLoader").finish()
        }
    }

    #[async_trait]
    impl StorageCredentialsLoader for TrackingLoader {
        async fn load_credentials(
            &self,
            _table_ident: &TableIdent,
            _location: &str,
        ) -> Result<StorageCredential> {
            let n = self.call_count.fetch_add(1, Ordering::SeqCst) + 1;
            StorageCredential::new(
                "memory://",
                HashMap::from([("version".to_string(), n.to_string())]),
            )
        }
    }

    fn build(fail_until_version: u64, loader: Arc<TrackingLoader>) -> Arc<dyn Storage> {
        let factory =
            RefreshableStorageFactory::new(loader).with_factory(Arc::new(FakeStorageFactory {
                fail_until_version,
                reader_calls: Arc::new(AtomicUsize::new(0)),
            }));
        factory.build(&StorageConfig::new()).unwrap()
    }

    #[tokio::test]
    async fn succeeds_first_try_without_refreshing() {
        let loader = Arc::new(TrackingLoader {
            call_count: AtomicUsize::new(0),
        });
        let storage = build(0, Arc::clone(&loader));

        assert!(storage.exists("x").await.unwrap());
        assert_eq!(loader.call_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn refreshes_once_and_retries_on_failure() {
        let loader = Arc::new(TrackingLoader {
            call_count: AtomicUsize::new(0),
        });
        // Initial backend is built at version 0; the fake only succeeds once its own
        // `version` is >= 1, i.e. only after exactly one refresh.
        let storage = build(1, Arc::clone(&loader));

        assert!(storage.exists("x").await.unwrap());
        assert_eq!(loader.call_count.load(Ordering::SeqCst), 1);

        // A second call against the now-fresh backend needs no further refresh.
        assert!(storage.exists("x").await.unwrap());
        assert_eq!(loader.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn propagates_error_when_retry_also_fails() {
        let loader = Arc::new(TrackingLoader {
            call_count: AtomicUsize::new(0),
        });
        // Never succeeds, no matter how many times it's refreshed.
        let storage = build(u64::MAX, Arc::clone(&loader));

        assert!(storage.exists("x").await.is_err());
        // Exactly one refresh attempt per call, not an infinite loop.
        assert_eq!(loader.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn concurrent_failures_trigger_exactly_one_refresh() {
        let loader = Arc::new(TrackingLoader {
            call_count: AtomicUsize::new(0),
        });
        let storage = build(1, Arc::clone(&loader));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let storage = Arc::clone(&storage);
            handles.push(tokio::spawn(
                async move { storage.exists("x").await.unwrap() },
            ));
        }
        for h in handles {
            assert!(h.await.unwrap());
        }

        assert_eq!(loader.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn refresh_is_visible_through_new_input_after_construction() {
        let loader = Arc::new(TrackingLoader {
            call_count: AtomicUsize::new(0),
        });
        let storage = build(1, Arc::clone(&loader));

        // new_input's returned InputFile must observe the *same* shared state as the
        // storage it was created from -- not an independent snapshot -- so a refresh
        // triggered through one still succeeds when read back through the other.
        let input = storage.new_input("x").unwrap();
        assert!(input.exists().await.unwrap());
        assert_eq!(loader.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn reader_retries_individual_read_calls_not_just_construction() {
        let loader = Arc::new(TrackingLoader {
            call_count: AtomicUsize::new(0),
        });
        let storage = build(1, Arc::clone(&loader));

        // FakeStorage::reader() never itself fails (only .read() calls simulate
        // failure), so constructing the reader must not trigger a refresh on its own
        // -- even though the backend it's bound to is already stale at this point.
        let reader = storage.reader("x").await.unwrap();
        assert_eq!(loader.call_count.load(Ordering::SeqCst), 0);

        // The first .read() call is what actually hits the (still-stale) backend and
        // must itself trigger exactly one refresh-and-retry -- proving retry isn't
        // limited to whatever call constructed the reader.
        let data = reader.read(0..4).await.unwrap();
        assert_eq!(data, Bytes::from_static(b"data"));
        assert_eq!(loader.call_count.load(Ordering::SeqCst), 1);

        // A second .read() call on the *same*, already-obtained reader must observe
        // the already-refreshed state and need no further refresh.
        reader.read(0..4).await.unwrap();
        assert_eq!(loader.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn retry_failure_preserves_original_error_as_context() {
        let loader = Arc::new(TrackingLoader {
            call_count: AtomicUsize::new(0),
        });
        // Never succeeds, no matter how many times it's refreshed -- so the retry
        // fails too, and its error must still mention the *original* failure.
        let storage = build(u64::MAX, Arc::clone(&loader));

        let err = storage.exists("x").await.unwrap_err();
        let rendered = format!("{err:?}");
        assert!(
            rendered.contains("original_error"),
            "error should carry the original attempt's failure as context: {rendered}"
        );
        assert!(
            rendered.contains("stale credentials"),
            "context should contain the original error's message: {rendered}"
        );
    }

    #[tokio::test]
    async fn write_and_read_roundtrip_through_real_backend() {
        // Unlike the other tests here, this goes through a real
        // iceberg-storage-opendal backend (in-memory) rather than FakeStorage, to
        // prove write()/read() actually work end-to-end through this wrapper, not
        // just that the retry bookkeeping around them is correct.
        let loader = Arc::new(TrackingLoader {
            call_count: AtomicUsize::new(0),
        });
        let factory = RefreshableStorageFactory::new(loader).with_factory(Arc::new(
            iceberg_storage_opendal::OpenDalStorageFactory::Memory,
        ));
        let storage = factory.build(&StorageConfig::new()).unwrap();

        storage
            .write("memory:/roundtrip-file", Bytes::from_static(b"hello"))
            .await
            .unwrap();
        let data = storage.read("memory:/roundtrip-file").await.unwrap();
        assert_eq!(data, Bytes::from_static(b"hello"));
    }

    /// The catalog's per-prefix credentials reach the inner factory, and a refresh replaces
    /// only the credential for the refreshed prefix.
    #[tokio::test]
    async fn refresh_replaces_only_the_credential_for_its_prefix() {
        #[derive(Debug, Default)]
        struct CapturingFactory {
            configs: std::sync::Mutex<Vec<StorageConfig>>,
        }

        #[typetag::serde]
        impl StorageFactory for CapturingFactory {
            fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
                self.configs.lock().unwrap().push(config.clone());
                Ok(Arc::new(FakeStorage {
                    version: self.configs.lock().unwrap().len() as u64 - 1,
                    fail_until_version: 1,
                    reader_calls: Arc::new(AtomicUsize::new(0)),
                }))
            }
        }

        impl Serialize for CapturingFactory {
            fn serialize<S: serde::Serializer>(
                &self,
                serializer: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                serializer.serialize_unit()
            }
        }

        impl<'de> Deserialize<'de> for CapturingFactory {
            fn deserialize<D: serde::Deserializer<'de>>(
                deserializer: D,
            ) -> std::result::Result<Self, D::Error> {
                <()>::deserialize(deserializer)?;
                Ok(Self::default())
            }
        }

        let credential = |prefix: &str, version: &str| {
            StorageCredential::new(
                prefix,
                HashMap::from([("version".to_string(), version.to_string())]),
            )
            .unwrap()
        };
        let inner = Arc::new(CapturingFactory::default());
        let loader = Arc::new(TrackingLoader {
            call_count: AtomicUsize::new(0),
        });
        let factory = RefreshableStorageFactory::new(loader as _).with_factory(inner.clone());
        let config = StorageConfig::builder()
            .props(HashMap::from([(
                "region".to_string(),
                "us-east-1".to_string(),
            )]))
            .storage_credentials(vec![
                credential("memory://", "0"),
                credential("s3://other-bucket/", "other"),
            ])
            .build();

        // The first read fails on the version-0 backend and triggers one refresh.
        let storage = factory.build(&config).unwrap();
        assert!(storage.exists("memory://table/file").await.unwrap());

        let configs = inner.configs.lock().unwrap();
        assert_eq!(configs.len(), 2);
        for built in configs.iter() {
            assert_eq!(built.get("region").map(String::as_str), Some("us-east-1"));
            assert_eq!(built.get("version"), None);
        }
        assert_eq!(configs[0].storage_credentials(), [
            credential("memory://", "0"),
            credential("s3://other-bucket/", "other"),
        ]);
        let mut refreshed = configs[1].storage_credentials().to_vec();
        refreshed.sort_by(|a, b| a.prefix().cmp(b.prefix()));
        assert_eq!(refreshed, [
            credential("memory://", "1"),
            credential("s3://other-bucket/", "other"),
        ]);
    }

    #[tokio::test]
    async fn factory_build_parses_table_ident_and_location_from_props() {
        #[derive(Debug)]
        struct CapturingLoader {
            captured: std::sync::Mutex<Option<(TableIdent, String)>>,
        }

        #[async_trait]
        impl StorageCredentialsLoader for CapturingLoader {
            async fn load_credentials(
                &self,
                table_ident: &TableIdent,
                location: &str,
            ) -> Result<StorageCredential> {
                *self.captured.lock().unwrap() = Some((table_ident.clone(), location.to_string()));
                StorageCredential::new(
                    "memory://",
                    HashMap::from([("version".to_string(), "1".to_string())]),
                )
            }
        }

        let loader = Arc::new(CapturingLoader {
            captured: std::sync::Mutex::new(None),
        });
        let table_ident = TableIdent::from_strs(["ns", "tbl"]).unwrap();
        // This is exactly what FileIOBuilder::with_table_ident/with_location populate.
        let config = StorageConfig::new()
            .with_prop(
                PROP_METADATA_LOCATION,
                "s3://test-bucket/table/metadata.json",
            )
            .with_prop(
                PROP_TABLE_IDENT,
                serde_json::to_string(&table_ident).unwrap(),
            );

        let factory = RefreshableStorageFactory::new(Arc::clone(&loader) as _).with_factory(
            Arc::new(FakeStorageFactory {
                fail_until_version: 1,
                reader_calls: Arc::new(AtomicUsize::new(0)),
            }),
        );
        let storage = factory.build(&config).unwrap();

        // fail_until_version: 1 guarantees the first call fails and triggers exactly
        // one refresh, so the loader is actually invoked by the time we assert below.
        storage.exists("x").await.unwrap();

        let (captured_ident, captured_location) = loader.captured.lock().unwrap().clone().unwrap();
        assert_eq!(captured_ident, table_ident);
        assert_eq!(captured_location, "s3://test-bucket/table/metadata.json");
    }

    #[tokio::test]
    async fn reader_reuses_inner_reader_across_successful_reads() {
        // Regression test: an earlier version of RefreshableReader constructed a
        // fresh inner reader (and therefore rebuilt the whole backend operator) on
        // *every* .read() call, which would multiply that cost by the number of
        // reads in a long scan instead of paying it once, unlike this crate's
        // predecessor. Successful reads must reuse the same inner reader.
        let loader = Arc::new(TrackingLoader {
            call_count: AtomicUsize::new(0),
        });
        let reader_calls = Arc::new(AtomicUsize::new(0));
        let factory =
            RefreshableStorageFactory::new(loader).with_factory(Arc::new(FakeStorageFactory {
                fail_until_version: 0,
                reader_calls: Arc::clone(&reader_calls),
            }));
        let storage = factory.build(&StorageConfig::new()).unwrap();

        let reader = storage.reader("x").await.unwrap();
        assert_eq!(
            reader_calls.load(Ordering::SeqCst),
            1,
            "reader() itself builds the inner reader exactly once"
        );

        for _ in 0..5 {
            reader.read(0..4).await.unwrap();
        }
        assert_eq!(
            reader_calls.load(Ordering::SeqCst),
            1,
            "5 successful reads must reuse the same inner reader, not rebuild it each time"
        );
    }
}
