//! Storage implementation(s) backing the [`crate::Ipfs`].
use crate::Block;
use crate::error::Error;
use connexa::prelude::identity::PeerId;
use core::fmt::Debug;
use futures::channel::mpsc::{Receiver, Sender, channel};
use futures::future::{BoxFuture, Either};
use futures::sink::SinkExt;
use futures::stream::{self, BoxStream, FuturesUnordered};
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use indexmap::IndexSet;
use ipld_core::cid::Cid;
use other_error::ArcError;
use parking_lot::{Mutex, RwLock};
use std::borrow::Borrow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::{Future, IntoFuture};
#[allow(unused_imports)]
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use std::{error, fmt, io};
use tokio::sync::OwnedRwLockReadGuard;
use tracing::{Instrument, Span};

use temp_pins::TemporaryPins;

#[macro_use]
#[cfg(test)]
mod common_tests;

pub use store::{
    blockstore, datastore, default_impl::DefaultStorage, default_impl::keystore::DefaultKeystore,
};

pub mod lock;

/// Path mangling done for pins and blocks
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod paths;
mod store;
mod temp_pins;

/// Describes the outcome of `BlockStore::put_block`.
#[derive(Debug, PartialEq, Eq)]
pub enum BlockPut {
    /// A new block was written to the blockstore.
    NewBlock,
    /// The block already exists.
    Existed,
}

/// Describes the outcome of `BlockStore::remove`.
#[derive(Debug)]
pub enum BlockRm {
    /// A block was successfully removed from the blockstore.
    Removed(Cid),
    // TODO: DownloadCancelled(Cid, Duration),
}

// pub struct BlockNotFound(Cid);
/// Describes the error variants for `BlockStore::remove`.
#[derive(Debug)]
pub enum BlockRmError {
    // TODO: Pinned(Cid),
    /// The `Cid` doesn't correspond to a block in the blockstore.
    NotFound(Cid),
}

/// Reports failed block removals and any removals that succeeded.
#[derive(Debug)]
pub struct BlockRemovalError {
    /// Blocks confirmed as removed.
    pub removed_blocks: Vec<Cid>,
    /// Blocks whose removal was not confirmed.
    pub failed_blocks: Vec<Cid>,
    /// Errors returned by the block store.
    pub errors: Vec<Error>,
}

impl fmt::Display for BlockRemovalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "failed to remove {} blocks after removing {} blocks",
            self.failed_blocks.len(),
            self.removed_blocks.len()
        )?;
        if let Some(error) = self.errors.first() {
            write!(f, " because {}", error.root_cause())?;
        }
        Ok(())
    }
}

impl error::Error for BlockRemovalError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        self.errors.first().map(|error| error.as_ref())
    }
}

pub trait StoreOpt {
    fn into_opt(self) -> Self;
}

/// This API is being discussed and evolved, which will likely lead to breakage.
pub trait BlockStore: Debug + Send + Sync {
    fn init(&self) -> impl Future<Output = Result<(), Error>> + Send;

    /// Returns whether a block is present in the blockstore.
    fn contains(&self, cid: &Cid) -> impl Future<Output = Result<bool, Error>> + Send;
    /// Returns a block from the blockstore.
    fn get(&self, cid: &Cid) -> impl Future<Output = Result<Option<Block>, Error>> + Send;
    /// Get the size of a single block
    fn size(&self, cid: &[Cid]) -> impl Future<Output = Result<Option<usize>, Error>> + Send;
    /// Get a total size of the block store
    fn total_size(&self) -> impl Future<Output = Result<usize, Error>> + Send;
    /// Inserts a block in the blockstore.
    fn put(&self, block: &Block) -> impl Future<Output = Result<(Cid, BlockPut), Error>> + Send;
    /// Inserts multiple blocks in one batch.
    fn put_many(
        &self,
        blocks: &[Block],
    ) -> impl Future<Output = Result<Vec<(Cid, BlockPut)>, Error>> + Send {
        async move {
            let mut out = Vec::with_capacity(blocks.len());
            for block in blocks {
                out.push(self.put(block).await?);
            }
            Ok(out)
        }
    }
    /// Removes a block from the blockstore.
    fn remove(&self, cid: &Cid) -> impl Future<Output = Result<(), Error>> + Send;
    /// Reports each confirmed removal or error.
    /// The default removes blocks one at a time through [`BlockStore::remove`].
    /// Batch implementations must wait for commit before reporting success.
    fn remove_many(
        &self,
        blocks: BoxStream<'static, Cid>,
    ) -> impl Future<Output = BoxStream<'_, Result<Cid, Error>>> + Send {
        async move {
            blocks
                .then(move |cid| async move {
                    self.remove(&cid)
                        .await
                        .map(|()| cid)
                        .map_err(|error| error.context(format!("failed to remove block {cid}")))
                })
                .boxed()
        }
    }
    /// Returns a list of the blocks (Cids), in the blockstore.
    fn list(&self) -> impl Future<Output = BoxStream<'static, Cid>> + Send;

    /// Lists each block with its size in bytes.
    fn list_with_sizes(
        &self,
    ) -> impl Future<Output = BoxStream<'_, Result<(Cid, usize), Error>>> + Send {
        async move {
            self.list()
                .await
                .then(move |cid| async move {
                    let size = match self.size(std::slice::from_ref(&cid)).await? {
                        Some(size) => size,
                        None => self
                            .get(&cid)
                            .await?
                            .ok_or_else(|| anyhow::anyhow!("missing block {cid}"))?
                            .len(),
                    };
                    Ok((cid, size))
                })
                .boxed()
        }
    }
}

/// Generic layer of abstraction for a key-value data store.
pub trait DataStore: PinStore + Debug + Send + Sync {
    fn init(&self) -> impl Future<Output = Result<(), Error>> + Send;
    /// Checks if a key is present in the datastore.
    fn contains(&self, key: &[u8]) -> impl Future<Output = Result<bool, Error>> + Send;
    /// Returns the value associated with a key from the datastore.
    fn get(&self, key: &[u8]) -> impl Future<Output = Result<Option<Vec<u8>>, Error>> + Send;
    /// Puts the value under the key in the datastore.
    fn put(&self, key: &[u8], value: &[u8]) -> impl Future<Output = Result<(), Error>> + Send;
    /// Removes a key-value pair from the datastore.
    fn remove(&self, key: &[u8]) -> impl Future<Output = Result<(), Error>> + Send;
    /// Iterate over the k/v of the datastore
    fn iter(
        &self,
    ) -> impl Future<Output = futures::stream::BoxStream<'static, (Vec<u8>, Vec<u8>)>> + Send;
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct GCConfig {
    /// Interval between fallback checks.
    /// A zero duration disables GC unless a size trigger is set.
    /// Size triggers use an hourly fallback when this is zero.
    pub duration: Duration,

    /// What will trigger GC
    pub trigger: GCTrigger,
}

impl Default for GCConfig {
    fn default() -> Self {
        Self {
            duration: Duration::from_secs(60 * 60),
            trigger: GCTrigger::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum GCTrigger {
    /// Run GC when unpinned blocks reach this size in bytes.
    At { size: usize },

    /// Run GC when total block storage reaches the repository limit.
    AtStorage,

    /// Run GC only on the configured timer.
    #[default]
    None,
}

/// Errors variants describing the possible failures for `Lock::try_exclusive`.
#[derive(Debug)]
pub enum LockError {
    RepoInUse,
    LockFileOpenFailed(io::Error),
}

impl fmt::Display for LockError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let msg = match self {
            LockError::RepoInUse => "The repository is already being used by an IPFS instance.",
            LockError::LockFileOpenFailed(_) => "Failed to open repository lock file.",
        };

        write!(f, "{msg}")
    }
}

impl From<io::Error> for LockError {
    fn from(error: io::Error) -> Self {
        match error.kind() {
            // `WouldBlock` is not used by `OpenOptions` (this could change), and can therefore be
            // matched on for the fs2 error in `FsLock::try_exclusive`.
            io::ErrorKind::WouldBlock => LockError::RepoInUse,
            _ => LockError::LockFileOpenFailed(error),
        }
    }
}

impl error::Error for LockError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        if let Self::LockFileOpenFailed(error) = self {
            Some(error)
        } else {
            None
        }
    }
}

/// A trait for describing repository locking.
///
/// This ensures no two IPFS nodes can be started with the same peer ID, as exclusive access to the
/// repository is guaranteed. This is most useful when using a fs backed repo.
pub trait Lock: Debug + Send + Sync {
    // fn new(path: PathBuf) -> Self;
    fn try_exclusive(&self) -> Result<(), LockError>;
}

type References<'a> = BoxStream<'a, Result<Cid, crate::refs::IpldRefsError>>;

pub trait PinStore: Debug + Send + Sync {
    fn is_pinned(&self, block: &Cid) -> impl Future<Output = Result<bool, Error>> + Send;

    fn insert_direct_pin(&self, target: &Cid) -> impl Future<Output = Result<(), Error>> + Send;

    fn insert_recursive_pin(
        &self,
        target: &Cid,
        referenced: References<'_>,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    fn remove_direct_pin(&self, target: &Cid) -> impl Future<Output = Result<(), Error>> + Send;

    fn remove_recursive_pin(
        &self,
        target: &Cid,
        referenced: References<'_>,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    fn list(
        &self,
        mode: Option<PinMode>,
    ) -> impl Future<Output = futures::stream::BoxStream<'static, Result<(Cid, PinMode), Error>>> + Send;

    /// Returns error if any of the ids isn't pinned in the required type, otherwise returns
    /// the pin details if all of the cids are pinned in one way or the another.
    fn query(
        &self,
        ids: Vec<Cid>,
        requirement: Option<PinMode>,
    ) -> impl Future<Output = Result<Vec<(Cid, PinKind<Cid>)>, Error>> + Send;
}

/// `PinMode` is the description of pin type for quering purposes.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum PinMode {
    Indirect,
    Direct,
    Recursive,
}

/// Helper for around the quite confusing test required in [`PinStore::list`] and
/// [`PinStore::query`].
#[derive(Debug, Clone, Copy)]
enum PinModeRequirement {
    Only(PinMode),
    Any,
}

impl From<Option<PinMode>> for PinModeRequirement {
    fn from(filter: Option<PinMode>) -> Self {
        match filter {
            Some(one) => PinModeRequirement::Only(one),
            None => PinModeRequirement::Any,
        }
    }
}

#[allow(dead_code)]
impl PinModeRequirement {
    fn is_indirect_or_any(&self) -> bool {
        use PinModeRequirement::*;
        match self {
            Only(PinMode::Indirect) | Any => true,
            Only(_) => false,
        }
    }

    fn matches<P: PartialEq<PinMode>>(&self, other: &P) -> bool {
        use PinModeRequirement::*;
        match self {
            Only(one) if other == one => true,
            Only(_) => false,
            Any => true,
        }
    }

    fn required(&self) -> Option<PinMode> {
        use PinModeRequirement::*;
        match self {
            Only(one) => Some(*one),
            Any => None,
        }
    }
}

impl<B: Borrow<Cid>> PartialEq<PinMode> for PinKind<B> {
    fn eq(&self, other: &PinMode) -> bool {
        matches!(
            (self, other),
            (PinKind::IndirectFrom(_), PinMode::Indirect)
                | (PinKind::Direct, PinMode::Direct)
                | (PinKind::Recursive(_), PinMode::Recursive)
                | (PinKind::RecursiveIntention, PinMode::Recursive)
        )
    }
}

/// `PinKind` is more specific pin description for writing purposes. Implements
/// `PartialEq<&PinMode>`. Generic over `Borrow<Cid>` to allow storing both reference and owned
/// value of Cid.
#[derive(Debug, PartialEq, Eq)]
pub enum PinKind<C: Borrow<Cid>> {
    IndirectFrom(C),
    Direct,
    Recursive(u64),
    RecursiveIntention,
}

impl<C: Borrow<Cid>> PinKind<C> {
    fn as_ref(&self) -> PinKind<&'_ Cid> {
        match self {
            PinKind::IndirectFrom(c) => PinKind::IndirectFrom(c.borrow()),
            PinKind::Direct => PinKind::Direct,
            PinKind::Recursive(count) => PinKind::Recursive(*count),
            PinKind::RecursiveIntention => PinKind::RecursiveIntention,
        }
    }
}

#[derive(Debug)]
#[doc(hidden)]
pub struct BlockWaiter {
    sender: futures::channel::oneshot::Sender<Result<Block, ArcError<connexa::error::Error>>>,
    gc_guard: GCGuard,
}

type SubscriptionsMap = HashMap<Cid, HashMap<u64, BlockWaiter>>;

static SUBSCRIPTION_TOKEN: AtomicU64 = AtomicU64::new(0);

struct WaiterGuard<S: RepoTypes> {
    repo: Repo<S>,
    events: Sender<RepoEvent>,
    cid: Cid,
    token: u64,
}

impl<S: RepoTypes> Drop for WaiterGuard<S> {
    fn drop(&mut self) {
        {
            let mut map = self.repo.inner.subscriptions.lock();
            if let Some(inner) = map.get_mut(&self.cid) {
                inner.remove(&self.token);
                if inner.is_empty() {
                    map.remove(&self.cid);
                }
            }
        }
        let _ = self.events.try_send(RepoEvent::UnwantBlock(self.cid));
    }
}

/// Represents the configuration of the Ipfs node, its backing blockstore and datastore.
pub trait StorageTypes: RepoTypes {}
impl<T: RepoTypes> StorageTypes for T {}

pub trait RepoTypes: Clone + Send + Sync + 'static {
    /// Describes a blockstore.
    type TBlockStore: BlockStore;
    /// Describes a datastore.
    type TDataStore: DataStore;
    type TLock: Lock;
}

/// Describes a repo.
/// Consolidates a blockstore, a datastore and a subscription registry.
#[derive(Debug, Clone)]
pub struct Repo<S: RepoTypes> {
    pub(crate) inner: Arc<RepoInner<S>>,
}

#[derive(Debug)]
pub(crate) struct RepoInner<S: RepoTypes> {
    online: AtomicBool,
    initialized: AtomicBool,
    max_storage_size: AtomicUsize,
    block_store: S::TBlockStore,
    data_store: S::TDataStore,
    events: RwLock<Option<Sender<RepoEvent>>>,
    provider: RwLock<crate::RepoProvider>,
    pub(crate) subscriptions: Mutex<SubscriptionsMap>,
    subscription_registered: tokio::sync::Notify,
    lockfile: S::TLock,
    gclock: Arc<tokio::sync::RwLock<()>>,
    gc_requested: tokio::sync::Notify,
    gc_total_size: Mutex<Option<usize>>,
    temp_pins: Mutex<TemporaryPins>,
    pub(crate) mfs_root: tokio::sync::Mutex<(bool, Option<Cid>)>,
    ipns_publish_locks: Mutex<HashMap<PeerId, std::sync::Weak<tokio::sync::Mutex<()>>>>,
}

struct GCReport {
    removal: BlockRemovalReport,
    reclaimed_bytes: usize,
}

struct BlockRemovalReport {
    removed_blocks: Vec<Cid>,
    failed_blocks: Vec<Cid>,
    errors: Vec<Error>,
}

impl BlockRemovalReport {
    fn failed_count(&self) -> usize {
        self.failed_blocks.len().max(self.errors.len())
    }

    fn into_result(self) -> Result<Vec<Cid>, Error> {
        if self.failed_count() == 0 {
            Ok(self.removed_blocks)
        } else {
            Err(BlockRemovalError {
                removed_blocks: self.removed_blocks,
                failed_blocks: self.failed_blocks,
                errors: self.errors,
            }
            .into())
        }
    }
}

/// Events used to communicate to the swarm on repo changes.
#[derive(Debug)]
pub enum RepoEvent {
    /// Signals desired blocks.
    WantBlock(Vec<Cid>, Vec<PeerId>, Option<Duration>),
    /// Signals that a waiter for the cid went away; the cid should be re-evaluated for cancellation
    /// against the (authoritative) subscriptions map.
    UnwantBlock(Cid),
    /// Signals the posession of a new block.
    NewBlock(Block),
    /// Signals the removal of a block.
    RemovedBlock(Cid),
    /// Signals that a block should be provided on the DHT.
    ProvideBlock(Cid),
    /// Signals that a block should no longer be provided on the DHT.
    StopProvidingBlock(Cid),
}

impl Repo<DefaultStorage> {
    // pub fn new(repo_type: &mut StorageType) -> Self {
    //     match repo_type {
    //         StorageType::Memory => Repo::new_memory(),
    //         #[cfg(not(target_arch = "wasm32"))]
    //         StorageType::Disk(path) => Repo::new_fs(path),
    //         #[cfg(target_arch = "wasm32")]
    //         StorageType::IndexedDb { namespace } => Repo::new_idb(namespace.take()),
    //         StorageType::Custom {
    //             blockstore,
    //             datastore,
    //             lock,
    //         } => Repo::new_raw(
    //             blockstore.take().expect("Requires blockstore"),
    //             datastore.take().expect("Requires datastore"),
    //             lock.take()
    //                 .expect("Requires lockfile for data and block store"),
    //         ),
    //     }
    // }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn new_fs(path: impl AsRef<Path>) -> Self {
        let mut default = DefaultStorage::default();

        let path = path.as_ref().to_path_buf();
        let mut blockstore_path = path.clone();
        let mut datastore_path = path.clone();
        let mut lockfile_path = path;
        blockstore_path.push("blockstore");
        datastore_path.push("datastore");
        lockfile_path.push("repo_lock");

        default.set_blockstore_path(blockstore_path);
        default.set_datastore_path(datastore_path);
        default.set_lockfile(lockfile_path);

        Self::new_raw(default.clone(), default.clone(), default)
    }

    pub fn new_memory() -> Self {
        let default = DefaultStorage::default();
        Self::new_raw(default.clone(), default.clone(), default)
    }

    #[cfg(target_arch = "wasm32")]
    pub fn new_idb(namespace: Option<String>) -> Self {
        let mut default = DefaultStorage::default();
        default.set_namespace(namespace);
        Self::new_raw(default.clone(), default.clone(), default)
    }
}

impl<S: RepoTypes> Repo<S> {
    pub fn new_raw(
        block_store: S::TBlockStore,
        data_store: S::TDataStore,
        lockfile: S::TLock,
    ) -> Self {
        let inner = RepoInner {
            initialized: AtomicBool::default(),
            online: AtomicBool::default(),
            block_store,
            data_store,
            events: Default::default(),
            provider: Default::default(),
            subscriptions: Default::default(),
            subscription_registered: Default::default(),
            lockfile,
            max_storage_size: Default::default(),
            gclock: Default::default(),
            gc_requested: Default::default(),
            gc_total_size: Default::default(),
            temp_pins: Default::default(),
            mfs_root: Default::default(),
            ipns_publish_locks: Default::default(),
        };
        Repo {
            inner: Arc::new(inner),
        }
    }

    pub fn set_max_storage_size(&self, size: usize) {
        self.inner.max_storage_size.store(size, Ordering::SeqCst);
        self.request_gc();
    }

    pub fn max_storage_size(&self) -> usize {
        self.inner.max_storage_size.load(Ordering::SeqCst)
    }

    pub(crate) fn set_temp_pin_duration(&self, duration: Duration) {
        self.inner.temp_pins.lock().set_duration(duration);
        self.request_gc();
    }

    pub(crate) fn next_temp_pin_expiry(&self) -> Option<Duration> {
        self.inner.temp_pins.lock().next_expiry()
    }

    pub(crate) fn request_gc(&self) {
        self.inner.gc_requested.notify_one();
    }

    pub(crate) async fn gc_requested(&self) {
        self.inner.gc_requested.notified().await;
    }

    fn blocks_stored(&self, cids: impl IntoIterator<Item = Cid>, added_bytes: usize) {
        self.inner.temp_pins.lock().record(cids);
        if let Some(total_size) = self.inner.gc_total_size.lock().as_mut() {
            *total_size = total_size.saturating_add(added_bytes);
        }
        self.request_gc();
    }

    fn invalidate_gc_size(&self) {
        self.inner.gc_total_size.lock().take();
        self.request_gc();
    }

    pub async fn migrate(&self, repo: &Self) -> Result<(), Error> {
        if self.is_online() || repo.is_online() {
            anyhow::bail!("Repository cannot be online");
        }
        repo.invalidate_gc_size();
        let block_migration = {
            async move {
                let mut errors = 0usize;
                let mut stream = self.list_blocks().await;
                while let Some(cid) = stream.next().await {
                    match self.get_block_now(&cid).await {
                        Ok(Some(block)) => {
                            if let Err(e) =
                                repo.put_block(&block).broadcast_on_new_block(false).await
                            {
                                error!("Error migrating {cid}: {e}");
                                errors += 1;
                            }
                        }
                        Ok(None) => {
                            error!("{cid} doesnt exist");
                            errors += 1;
                        }
                        Err(e) => {
                            error!("Error getting block {cid}: {e}");
                            errors += 1;
                        }
                    }
                }
                errors
            }
        };

        let data_migration = {
            async move {
                let mut errors = 0usize;
                let mut data_stream = self.data_store().iter().await;
                while let Some((k, v)) = data_stream.next().await {
                    if let Err(e) = repo.data_store().put(&k, &v).await {
                        error!("Unable to migrate {k:?} into repo: {e}");
                        errors += 1;
                    }
                }
                errors
            }
        };

        let pins_migration = {
            async move {
                let mut errors = 0usize;
                let mut stream = self.data_store().list(None).await;
                while let Some(item) = stream.next().await {
                    let (cid, pin_mode) = match item {
                        Ok(pin) => pin,
                        Err(e) => {
                            error!("Error listing pins during migration: {e}");
                            errors += 1;
                            continue;
                        }
                    };
                    match pin_mode {
                        PinMode::Direct => {
                            if let Err(e) = repo.data_store().insert_direct_pin(&cid).await {
                                error!("Unable to migrate pin {cid}: {e}");
                                errors += 1;
                            }
                        }
                        PinMode::Indirect => {
                            //No need to track since we will be obtaining the reference from the pin that is recursive
                            continue;
                        }
                        PinMode::Recursive => {
                            let block = match self
                                .get_block_now(&cid)
                                .await
                                .map(|block| block.and_then(|block| block.to_ipld().ok()))
                            {
                                Ok(Some(block)) => block,
                                Ok(None) => continue,
                                Err(e) => {
                                    error!("Block {cid} does not exist but is pinned: {e}");
                                    errors += 1;
                                    continue;
                                }
                            };

                            let st = crate::refs::IpldRefs::default()
                                .with_only_unique()
                                .refs_of_resolved(self, vec![(cid, block.clone())])
                                .map_ok(|crate::refs::Edge { destination, .. }| destination)
                                .into_stream()
                                .boxed();

                            if let Err(e) = repo.insert_recursive_pin(&cid, st).await {
                                error!("Error migrating pin {cid}: {e}");
                                errors += 1;
                                continue;
                            }
                        }
                    }
                }
                errors
            }
        };

        let (block_errors, data_errors, pin_errors) =
            futures::join!(block_migration, data_migration, pins_migration);
        repo.invalidate_gc_size();

        let total = block_errors + data_errors + pin_errors;
        if total > 0 {
            anyhow::bail!(
                "migration incomplete: {block_errors} block, {data_errors} datastore, {pin_errors} pin error(s); see logs"
            );
        }

        Ok(())
    }

    pub(crate) fn initialize_channel(&self) -> Receiver<RepoEvent> {
        let mut event_guard = self.inner.events.write();
        let (sender, receiver) = channel(1);
        debug_assert!(event_guard.is_none());
        *event_guard = Some(sender);
        self.set_online();
        receiver
    }

    pub(crate) fn notify_block_store_failed(&self, cid: Cid, error: connexa::error::Error) {
        let waiters = self.inner.subscriptions.lock().remove(&cid);
        let error = ArcError::from(error);
        if let Some(waiters) = waiters {
            for (_token, waiter) in waiters {
                let _ = waiter.sender.send(Err(error.clone()));
            }
        }
    }

    pub(crate) fn is_block_wanted(&self, cid: &Cid) -> bool {
        self.inner
            .subscriptions
            .lock()
            .get(cid)
            .is_some_and(|waiters| !waiters.is_empty())
    }

    /// Shutdowns the repo, cancelling any pending subscriptions; Likely going away after some
    /// refactoring, see notes on [`crate::Ipfs::exit_daemon`].
    pub fn shutdown(&self) {
        let mut map = self.inner.subscriptions.lock();
        map.clear();
        drop(map);
        if let Some(mut event) = self.inner.events.write().take() {
            event.close_channel()
        }
        self.set_offline();
    }

    pub fn is_online(&self) -> bool {
        self.inner.online.load(Ordering::SeqCst)
    }

    pub(crate) fn set_online(&self) {
        if self.is_online() {
            return;
        }

        self.inner.online.store(true, Ordering::SeqCst)
    }

    pub(crate) fn set_offline(&self) {
        if !self.is_online() {
            return;
        }

        self.inner.online.store(false, Ordering::SeqCst)
    }

    fn repo_channel(&self) -> Option<Sender<RepoEvent>> {
        self.inner.events.read().clone()
    }

    pub(crate) fn set_provider(&self, provider: crate::RepoProvider) {
        *self.inner.provider.write() = provider;
    }

    fn provider(&self) -> crate::RepoProvider {
        *self.inner.provider.read()
    }

    async fn notify_removed_blocks(&self, cids: &[Cid]) {
        if let Some(mut events) = self.repo_channel() {
            for cid in cids {
                if events.send(RepoEvent::RemovedBlock(*cid)).await.is_err() {
                    break;
                }
            }
        }
    }

    async fn notify_provide_blocks(&self, cids: impl IntoIterator<Item = Cid>) {
        if let Some(mut events) = self.repo_channel() {
            for cid in cids {
                if events.send(RepoEvent::ProvideBlock(cid)).await.is_err() {
                    break;
                }
            }
        }
    }

    async fn notify_stop_providing_blocks(&self, cids: impl IntoIterator<Item = Cid>) {
        if let Some(mut events) = self.repo_channel() {
            for cid in cids {
                if events.send(RepoEvent::StopProvidingBlock(cid)).await.is_err() {
                    break;
                }
            }
        }
    }

    pub async fn init(&self) -> Result<(), Error> {
        //Avoid initializing again
        if self.inner.initialized.load(Ordering::SeqCst) {
            return Ok(());
        }
        {
            tracing::debug!("Trying lockfile");
            self.inner.lockfile.try_exclusive()?;
            tracing::debug!("lockfile tried");
        }

        self.inner.block_store.init().await?;
        self.inner.data_store.init().await?;
        self.inner.initialized.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Puts a block into the block store.
    pub fn put_block(&self, block: &Block) -> RepoPutBlock<S> {
        RepoPutBlock::new(self, block).broadcast_on_new_block(true)
    }

    /// Puts multiple blocks into the block store in one batch, returning their cids in input order.
    pub fn put_blocks(&self, blocks: impl IntoIterator<Item = Block>) -> RepoPutBlocks<S> {
        RepoPutBlocks::new(self).insert_blocks(blocks)
    }

    /// Retrives a block from the block store, or starts fetching it from the network and awaits
    /// until it has been fetched.
    #[inline]
    pub fn get_block<C: Borrow<Cid>>(&self, cid: C) -> RepoGetBlock<S> {
        RepoGetBlock::new(Repo::clone(self), cid)
    }

    /// Retrives a set of blocks from the block store, or starts fetching them from the network and awaits
    /// until it has been fetched.
    #[inline]
    pub fn get_blocks(&self, cids: impl IntoIterator<Item = impl Borrow<Cid>>) -> RepoGetBlocks<S> {
        RepoGetBlocks::new(Repo::clone(self)).blocks(cids)
    }

    /// Get the size of listed blocks
    #[inline]
    pub async fn get_blocks_size(&self, cids: &[Cid]) -> Result<Option<usize>, Error> {
        self.inner.block_store.size(cids).await
    }

    /// Get the total size of the block store
    #[inline]
    pub async fn get_total_size(&self) -> Result<usize, Error> {
        self.inner.block_store.total_size().await
    }

    /// Retrieves a block from the block store if it's available locally.
    pub async fn get_block_now<C: Borrow<Cid>>(&self, cid: C) -> Result<Option<Block>, Error> {
        let cid = cid.borrow();
        self.inner.block_store.get(cid).await
    }

    /// Check to determine if blockstore contain a block
    pub async fn contains<C: Borrow<Cid>>(&self, cid: C) -> Result<bool, Error> {
        let cid = cid.borrow();
        self.inner.block_store.contains(cid).await
    }

    /// Lists the blocks in the blockstore.
    pub async fn list_blocks(&self) -> BoxStream<'static, Cid> {
        self.inner.block_store.list().await
    }

    /// Removes unpinned blocks from the block store.
    /// Pin checks and recursive reads must succeed before any deletion starts.
    /// Partial failures return a [`BlockRemovalError`].
    pub async fn remove_block<C: Borrow<Cid>>(
        &self,
        cid: C,
        recursive: bool,
    ) -> Result<Vec<Cid>, Error> {
        let _guard = self.gc_guard().await;
        let cid = cid.borrow();
        if self.is_pinned(cid).await? {
            return Err(anyhow::anyhow!("block to remove is pinned"));
        }

        let list = match recursive {
            true => {
                let mut list = self.recursive_collections(*cid).await?;
                // ensure the first root block is apart of the list
                list.insert(*cid);
                list
            }
            false => BTreeSet::from_iter(std::iter::once(*cid)),
        };

        let mut unpinned = Vec::with_capacity(list.len());
        for cid in list {
            if !self.is_pinned(&cid).await? {
                unpinned.push(cid);
            }
        }

        self.invalidate_gc_size();
        let removal_started = web_time::Instant::now();
        let report = self.remove_blocks_checked(unpinned).await;

        {
            let mut temp_pins = self.inner.temp_pins.lock();
            for cid in &report.removed_blocks {
                temp_pins.remove_before(cid, removal_started);
            }
        }

        self.notify_removed_blocks(&report.removed_blocks).await;
        report.into_result()
    }

    async fn remove_blocks_checked(&self, cids: Vec<Cid>) -> BlockRemovalReport {
        let mut pending = BTreeSet::from_iter(cids.iter().copied());
        let mut results = self
            .inner
            .block_store
            .remove_many(stream::iter(cids).boxed())
            .await;
        let mut removed_blocks = Vec::new();
        let mut errors = Vec::new();

        while let Some(result) = results.next().await {
            match result {
                Ok(cid) if pending.remove(&cid) => removed_blocks.push(cid),
                Ok(cid) => errors.push(anyhow::anyhow!(
                    "block removal returned an unexpected CID {cid}"
                )),
                Err(error) => errors.push(error),
            }
        }
        if !pending.is_empty() && errors.is_empty() {
            errors.push(anyhow::anyhow!(
                "block removal ended before reporting every result"
            ));
        }

        BlockRemovalReport {
            removed_blocks,
            failed_blocks: Vec::from_iter(pending),
            errors,
        }
    }

    /// Collects the transitive references of `cid` (excluding `cid` itself). The accumulator doubles
    /// as a visited set, so shared subtrees are walked once and any malformed cycle terminates.
    fn recursive_collections(&self, cid: Cid) -> BoxFuture<'_, Result<BTreeSet<Cid>, Error>> {
        async move {
            let mut visited = BTreeSet::new();
            visited.insert(cid);
            self.collect_references(cid, &mut visited).await?;
            visited.remove(&cid);
            Ok(visited)
        }
        .boxed()
    }

    fn collect_references<'a>(
        &'a self,
        cid: Cid,
        visited: &'a mut BTreeSet<Cid>,
    ) -> BoxFuture<'a, Result<(), Error>> {
        async move {
            let block = match self.get_block_now(&cid).await? {
                Some(block) => block,
                None => return Ok(()),
            };

            let mut references: BTreeSet<Cid> = BTreeSet::new();
            block.references(&mut references)?;

            for reference in references {
                if visited.insert(reference) {
                    self.collect_references(reference, visited).await?;
                }
            }
            Ok(())
        }
        .boxed()
    }

    /// Pins a given Cid recursively or directly (non-recursively).
    ///
    /// Pins on a block are additive in sense that a previously directly (non-recursively) pinned
    /// can be made recursive, but removing the recursive pin on the block removes also the direct
    /// pin as well.
    ///
    /// Pinning a Cid recursively (for supported dag-protobuf and dag-cbor) will walk its
    /// references and pin the references indirectly. When a Cid is pinned indirectly it will keep
    /// its previous direct or recursive pin and be indirect in addition.
    ///
    /// Recursively pinned Cids cannot be re-pinned non-recursively but non-recursively pinned Cids
    /// can be "upgraded to" being recursively pinned.
    pub fn pin<C: Borrow<Cid>>(&self, cid: C) -> RepoInsertPin<S> {
        RepoInsertPin::new(Repo::clone(self), cid)
    }

    /// Unpins a given Cid recursively or only directly.
    ///
    /// Recursively unpinning a previously only directly pinned Cid will remove the direct pin.
    ///
    /// Unpinning an indirectly pinned Cid is not possible other than through its recursively
    /// pinned tree roots.
    pub fn remove_pin<C: Borrow<Cid>>(&self, cid: C) -> RepoRemovePin<S> {
        RepoRemovePin::new(Repo::clone(self), cid)
    }

    pub fn fetch<C: Borrow<Cid>>(&self, cid: C) -> RepoFetch<S> {
        RepoFetch::new(Repo::clone(self), cid)
    }

    /// Pins a given Cid recursively or directly (non-recursively).
    pub(crate) async fn insert_pin(
        &self,
        cid: &Cid,
        recursive: bool,
        local_only: bool,
        gc_guard: GCGuard,
    ) -> Result<(), Error> {
        let mut pin_fut = self.pin(cid).with_gc_guard(gc_guard);
        if recursive {
            pin_fut = pin_fut.recursive();
        }
        if local_only {
            pin_fut = pin_fut.local();
        }
        pin_fut.await
    }

    /// Inserts a direct pin for a `Cid`.
    pub(crate) async fn insert_direct_pin(&self, cid: &Cid) -> Result<(), Error> {
        self.inner.data_store.insert_direct_pin(cid).await?;
        if matches!(
            self.provider(),
            crate::RepoProvider::Pinned | crate::RepoProvider::Roots
        ) {
            self.notify_provide_blocks([*cid]).await;
        }
        Ok(())
    }

    /// Inserts a recursive pin for a `Cid`.
    pub(crate) async fn insert_recursive_pin(
        &self,
        cid: &Cid,
        refs: References<'_>,
    ) -> Result<(), Error> {
        match self.provider() {
            crate::RepoProvider::Pinned if self.repo_channel().is_some() => {
                let collected = refs.try_collect::<Vec<_>>().await?;
                let replay = stream::iter(collected.iter().copied().map(Ok)).boxed();
                self.inner
                    .data_store
                    .insert_recursive_pin(cid, replay)
                    .await?;
                self.notify_provide_blocks(std::iter::once(*cid).chain(collected))
                    .await;
            }
            crate::RepoProvider::Roots => {
                self.inner.data_store.insert_recursive_pin(cid, refs).await?;
                self.notify_provide_blocks([*cid]).await;
            }
            _ => {
                self.inner.data_store.insert_recursive_pin(cid, refs).await?;
            }
        }
        Ok(())
    }

    /// Removes a direct pin for a `Cid`.
    pub(crate) async fn remove_direct_pin(&self, cid: &Cid) -> Result<(), Error> {
        self.inner.data_store.remove_direct_pin(cid).await?;
        self.request_gc();
        match self.provider() {
            crate::RepoProvider::Roots => {
                self.notify_stop_providing_blocks([*cid]).await;
            }
            crate::RepoProvider::Pinned => {
                if !self.is_pinned(cid).await? {
                    self.notify_stop_providing_blocks([*cid]).await;
                }
            }
            crate::RepoProvider::None | crate::RepoProvider::All => {}
        }
        Ok(())
    }

    /// Removes a recursive pin for a `Cid`.
    pub(crate) async fn remove_recursive_pin(
        &self,
        cid: &Cid,
        refs: References<'_>,
    ) -> Result<(), Error> {
        match self.provider() {
            crate::RepoProvider::Pinned if self.repo_channel().is_some() => {
                let collected = refs.try_collect::<Vec<_>>().await?;
                let replay = stream::iter(collected.iter().copied().map(Ok)).boxed();
                self.inner
                    .data_store
                    .remove_recursive_pin(cid, replay)
                    .await?;
                self.request_gc();
                let mut unpinned = Vec::new();
                for candidate in std::iter::once(*cid).chain(collected) {
                    if !self.is_pinned(&candidate).await? {
                        unpinned.push(candidate);
                    }
                }
                self.notify_stop_providing_blocks(unpinned).await;
            }
            crate::RepoProvider::Roots => {
                self.inner
                    .data_store
                    .remove_recursive_pin(cid, refs)
                    .await?;
                self.request_gc();
                self.notify_stop_providing_blocks([*cid]).await;
            }
            _ => {
                // FIXME: not really sure why is there not an easier way to to transfer control
                self.inner
                    .data_store
                    .remove_recursive_pin(cid, refs)
                    .await?;
                self.request_gc();
            }
        }
        Ok(())
    }

    /// Remove unpinned blocks while holding the GC lock.
    pub(crate) async fn cleanup(&self) -> Result<Vec<Cid>, Error> {
        Ok(self
            .cleanup_with_trigger(None, true)
            .await?
            .unwrap_or_default())
    }

    /// Check the trigger and remove unpinned blocks under the same GC lock.
    pub(crate) async fn cleanup_with_trigger(
        &self,
        trigger: Option<GCTrigger>,
        refresh: bool,
    ) -> Result<Option<Vec<Cid>>, Error> {
        self.inner.temp_pins.lock().prune();
        if !refresh && self.gc_size_below_threshold(trigger) {
            tracing::debug!(
                ?trigger,
                guard_waits = 0,
                guard_wait_ms = 0.0,
                "gc cleanup skipped"
            );
            return Ok(None);
        }

        let result = {
            let started = web_time::Instant::now();
            let (_guard, guard_waits) = match self.inner.gclock.try_write() {
                Ok(guard) => (guard, 0usize),
                Err(_) => (self.inner.gclock.write().await, 1usize),
            };
            let guard_wait_ms = started.elapsed().as_secs_f64() * 1000.0;

            match self.cleanup_locked(trigger, refresh).await {
                Ok(Some(report)) => {
                    let failures = report.removal.failed_count();
                    if failures > 0 {
                        self.inner.gc_total_size.lock().take();
                        tracing::error!(
                            ?trigger,
                            guard_waits,
                            guard_wait_ms,
                            reclaimed_bytes = report.reclaimed_bytes,
                            removed_blocks = report.removal.removed_blocks.len(),
                            failures,
                            errors = ?report.removal.errors,
                            "gc cleanup failed"
                        );
                    } else {
                        tracing::debug!(
                            ?trigger,
                            guard_waits,
                            guard_wait_ms,
                            reclaimed_bytes = report.reclaimed_bytes,
                            removed_blocks = report.removal.removed_blocks.len(),
                            failures,
                            "gc cleanup finished"
                        );
                    }
                    Ok(Some(report.removal))
                }
                Ok(None) => {
                    tracing::debug!(?trigger, guard_waits, guard_wait_ms, "gc cleanup skipped");
                    Ok(None)
                }
                Err(error) => {
                    self.inner.gc_total_size.lock().take();
                    tracing::error!(
                        ?trigger,
                        guard_waits,
                        guard_wait_ms,
                        failures = 1,
                        %error,
                        cause = %error.root_cause(),
                        "gc cleanup failed"
                    );
                    Err(error)
                }
            }
        };

        match result {
            Ok(Some(removal)) => {
                self.notify_removed_blocks(&removal.removed_blocks).await;
                removal.into_result().map(Some)
            }
            Ok(None) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn gc_size_below_threshold(&self, trigger: Option<GCTrigger>) -> bool {
        let threshold = match trigger {
            Some(GCTrigger::At { size }) => Some(size),
            Some(GCTrigger::AtStorage) => Some(self.max_storage_size()),
            Some(GCTrigger::None) | None => None,
        };
        let cached_size = *self.inner.gc_total_size.lock();
        if let (Some(total_size), Some(threshold)) = (cached_size, threshold)
            && total_size < threshold
        {
            tracing::debug!(total_size, threshold, will_run = false);
            return true;
        }
        false
    }

    async fn cleanup_locked(
        &self,
        trigger: Option<GCTrigger>,
        refresh: bool,
    ) -> Result<Option<GCReport>, Error> {
        if !refresh && self.gc_size_below_threshold(trigger) {
            return Ok(None);
        }

        let pins = self
            .list_pins(None)
            .await
            .map_ok(|(cid, _)| cid)
            .try_collect::<HashSet<Cid>>()
            .await?;
        let mut blocks = self.inner.block_store.list_with_sizes().await;
        let mut total_size = 0usize;
        let mut unpinned_bytes = 0usize;
        let mut candidates = HashMap::new();

        while let Some((cid, size)) = blocks.try_next().await? {
            total_size = total_size.saturating_add(size);
            if !pins.contains(&cid) {
                unpinned_bytes = unpinned_bytes.saturating_add(size);
                candidates.insert(cid, size);
            }
        }
        drop(blocks);
        *self.inner.gc_total_size.lock() = Some(total_size);

        if trigger.is_some() {
            let mut temp_pins = self.inner.temp_pins.lock();
            temp_pins.prune();
            candidates.retain(|cid, _| !temp_pins.contains(cid));
        }

        let cleanup = !candidates.is_empty()
            && match trigger {
                Some(GCTrigger::At { size }) => unpinned_bytes >= size,
                Some(GCTrigger::AtStorage) => total_size >= self.max_storage_size(),
                Some(GCTrigger::None) | None => true,
            };
        tracing::debug!(?trigger, total_size, unpinned_bytes, will_run = cleanup);
        if !cleanup {
            return Ok(None);
        }

        let cids = Vec::from_iter(candidates.keys().copied());
        let removal = self.remove_blocks_checked(cids).await;
        let mut reclaimed_bytes = 0usize;
        for cid in &removal.removed_blocks {
            if let Some(size) = candidates.remove(cid) {
                reclaimed_bytes = reclaimed_bytes.saturating_add(size);
                self.inner.temp_pins.lock().remove(cid);
            }
        }
        *self.inner.gc_total_size.lock() = Some(total_size.saturating_sub(reclaimed_bytes));

        Ok(Some(GCReport {
            removal,
            reclaimed_bytes,
        }))
    }

    /// Checks if a `Cid` is pinned.
    pub async fn is_pinned<C: Borrow<Cid>>(&self, cid: C) -> Result<bool, Error> {
        let cid = cid.borrow();
        self.inner.data_store.is_pinned(cid).await
    }

    pub async fn list_pins(
        &self,
        mode: impl Into<Option<PinMode>>,
    ) -> BoxStream<'static, Result<(Cid, PinMode), Error>> {
        let mode = mode.into();
        self.inner.data_store.list(mode).await
    }

    pub async fn query_pins(
        &self,
        cids: Vec<Cid>,
        requirement: impl Into<Option<PinMode>>,
    ) -> Result<Vec<(Cid, PinKind<Cid>)>, Error> {
        let requirement = requirement.into();
        self.inner.data_store.query(cids, requirement).await
    }
}

#[derive(Clone, Debug)]
pub struct GCGuard {
    _g: Arc<OwnedRwLockReadGuard<()>>,
}

impl<S: RepoTypes> Repo<S> {
    /// Hold a guard to prevent GC from running until this guard has dropped
    /// Note: Until this guard drops, the GC task, if enabled, would not perform any cleanup.
    ///       If the GC task is running, this guard will await until GC finishes
    pub async fn gc_guard(&self) -> GCGuard {
        let _g = Arc::new(self.inner.gclock.clone().read_owned().await);
        GCGuard { _g }
    }

    async fn block_store_guard(&self, cids: &[Cid]) -> GCGuard {
        let acquire = self.gc_guard();
        tokio::pin!(acquire);

        loop {
            let registered = self.inner.subscription_registered.notified();
            tokio::pin!(registered);
            // Register before the lookup so a new waiter cannot be missed.
            registered.as_mut().enable();

            let existing = {
                let subscriptions = self.inner.subscriptions.lock();
                cids.iter().find_map(|cid| {
                    subscriptions
                        .get(cid)
                        .and_then(|waiters| waiters.values().next())
                        .map(|waiter| waiter.gc_guard.clone())
                })
            };

            if let Some(guard) = existing {
                return guard;
            }

            tokio::select! {
                guard = &mut acquire => return guard,
                _ = &mut registered => {}
            }
        }
    }

    pub fn data_store(&self) -> &S::TDataStore {
        &self.inner.data_store
    }

    pub(crate) async fn ipns_publish_guard(
        &self,
        peer: &PeerId,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.inner.ipns_publish_locks.lock();
            locks.retain(|_, lock| lock.strong_count() > 0);
            match locks.get(peer).and_then(std::sync::Weak::upgrade) {
                Some(lock) => lock,
                None => {
                    let lock = Arc::new(tokio::sync::Mutex::new(()));
                    locks.insert(*peer, Arc::downgrade(&lock));
                    lock
                }
            }
        };
        lock.lock_owned().await
    }
}

pub struct RepoGetBlock<S: RepoTypes> {
    instance: RepoGetBlocks<S>,
}

impl<S: RepoTypes> RepoGetBlock<S> {
    pub fn new(repo: Repo<S>, cid: impl Borrow<Cid>) -> Self {
        let instance = RepoGetBlocks::new(repo).block(cid);
        Self { instance }
    }

    pub fn span(mut self, span: impl Borrow<Span>) -> Self {
        self.instance = self.instance.span(span);
        self
    }

    pub fn timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.instance = self.instance.timeout(timeout);
        self
    }

    pub fn local(mut self) -> Self {
        self.instance = self.instance.local();
        self
    }

    pub fn set_local(mut self, local: bool) -> Self {
        self.instance = self.instance.set_local(local);
        self
    }

    /// Peer that may contain the block
    pub fn provider(mut self, peer_id: PeerId) -> Self {
        self.instance = self.instance.provider(peer_id);
        self
    }

    /// List of peers that may contain the block
    pub fn providers(mut self, providers: impl IntoIterator<Item = impl Borrow<PeerId>>) -> Self {
        self.instance = self.instance.providers(providers);
        self
    }

    pub(crate) fn with_gc_guard(mut self, guard: GCGuard) -> Self {
        self.instance = self.instance.with_gc_guard(guard);
        self
    }
}

impl<S: RepoTypes> Future for RepoGetBlock<S> {
    type Output = Result<Block, Error>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut self;
        match futures::ready!(this.instance.poll_next_unpin(cx)) {
            Some(result) => Poll::Ready(result),
            None => Poll::Ready(Err(anyhow::anyhow!("block does not exist"))),
        }
    }
}

pub struct RepoGetBlocks<S: RepoTypes> {
    repo: Option<Repo<S>>,
    cids: IndexSet<Cid>,
    providers: IndexSet<PeerId>,
    local: bool,
    span: Span,
    timeout: Option<Duration>,
    stream: Option<BoxStream<'static, Result<Block, Error>>>,
    gc_guard: Option<GCGuard>,
}

impl<S: RepoTypes> RepoGetBlocks<S> {
    pub fn new(repo: Repo<S>) -> Self {
        Self {
            repo: Some(repo),
            cids: IndexSet::new(),
            providers: IndexSet::new(),
            local: false,
            span: Span::current(),
            timeout: None,
            stream: None,
            gc_guard: None,
        }
    }

    pub fn blocks(mut self, cids: impl IntoIterator<Item = impl Borrow<Cid>>) -> Self {
        self.cids.extend(cids.into_iter().map(|cid| *cid.borrow()));
        self
    }

    pub fn block(self, cid: impl Borrow<Cid>) -> Self {
        self.blocks([cid])
    }

    pub fn span(mut self, span: impl Borrow<Span>) -> Self {
        let span = span.borrow();
        self.span = span.clone();
        self
    }

    pub fn timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.timeout = timeout.into();
        self
    }

    pub fn local(mut self) -> Self {
        self.local = true;
        self
    }

    pub fn set_local(mut self, local: bool) -> Self {
        self.local = local;
        self
    }

    pub fn provider(self, peer_id: impl Borrow<PeerId>) -> Self {
        self.providers([peer_id])
    }

    pub fn providers(mut self, providers: impl IntoIterator<Item = impl Borrow<PeerId>>) -> Self {
        self.providers
            .extend(providers.into_iter().map(|k| *k.borrow()));
        self
    }

    pub(crate) fn with_gc_guard(mut self, guard: GCGuard) -> Self {
        self.gc_guard = Some(guard);
        self
    }
}

impl<S: RepoTypes> Stream for RepoGetBlocks<S> {
    type Item = Result<Block, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.stream.is_none() && self.repo.is_none() {
            return Poll::Ready(None);
        }

        let this = &mut *self;

        loop {
            match &mut this.stream {
                Some(stream) => {
                    let _g = this.span.enter();
                    match futures::ready!(stream.poll_next_unpin(cx)) {
                        Some(item) => return Poll::Ready(Some(item)),
                        None => {
                            this.stream.take();
                            return Poll::Ready(None);
                        }
                    }
                }
                None => {
                    let repo = this.repo.take().expect("valid repo instance");
                    let providers = std::mem::take(&mut this.providers);
                    let cids = std::mem::take(&mut this.cids);
                    let local_only = this.local;
                    let timeout = this.timeout;
                    let gc_guard = this.gc_guard.take();

                    let st = async_stream::stream! {
                        let _guard = match gc_guard {
                            Some(guard) => guard,
                            None => repo.gc_guard().await,
                        };
                        let mut missing: IndexSet<Cid> = cids.clone();
                        for cid in &cids {
                            if let Ok(Some(block)) = repo.get_block_now(cid).await {
                                yield Ok(block);
                                missing.shift_remove(cid);
                            }
                        }

                        if missing.is_empty() {
                            return;
                        }

                        if local_only || !repo.is_online() {
                            yield Err(anyhow::anyhow!("Unable to locate missing blocks {missing:?}"));
                            return;
                        }

                        let mut events = match repo.repo_channel() {
                            Some(events) => events,
                            None => {
                                yield Err(anyhow::anyhow!("Channel is not available"));
                                return;
                            }
                        };

                        let timeout = timeout.or(Some(Duration::from_secs(60)));

                        let blocks = FuturesUnordered::new();
                        let mut wants = Vec::with_capacity(missing.len());

                        for cid in &missing {
                            let cid = *cid;
                            let token = SUBSCRIPTION_TOKEN.fetch_add(1, Ordering::Relaxed);
                            let (tx, rx) = futures::channel::oneshot::channel();
                            repo.inner
                                .subscriptions
                                .lock()
                                .entry(cid)
                                .or_default()
                                .insert(token, BlockWaiter {
                                    sender: tx,
                                    gc_guard: _guard.clone(),
                                });
                            repo.inner.subscription_registered.notify_waiters();

                            let guard = WaiterGuard {
                                repo: repo.clone(),
                                events: events.clone(),
                                cid,
                                token,
                            };

                            // Recheck after subscribing to catch blocks stored during registration.
                            if let Ok(Some(block)) = repo.get_block_now(cid).await {
                                drop(guard);
                                yield Ok(block);
                                continue;
                            }

                            let task = async move {
                                // unregisters this waiter and emits UnwantBlock on every exit,
                                // including this future being dropped before completion.
                                let _guard = guard;

                                // deadline so an unavailable block errors instead of hanging forever
                                let timeout_fut = async move {
                                    match timeout {
                                        Some(duration) => futures_timer::Delay::new(duration).await,
                                        None => futures::future::pending::<()>().await,
                                    }
                                };
                                futures::pin_mut!(timeout_fut);

                                match futures::future::select(rx, timeout_fut).await {
                                    Either::Left((Ok(Ok(block)), _)) => Ok::<_, Error>(block),
                                    Either::Left((Ok(Err(e)), _)) => Err::<_, Error>(e.into()),
                                    Either::Left((Err(e), _)) => Err::<_, Error>(e.into()),
                                    Either::Right(((), _)) => {
                                        Err::<_, Error>(anyhow::anyhow!("request for {cid} timed out"))
                                    }
                                }
                            }
                            .boxed();

                            wants.push(cid);
                            blocks.push(task);
                        }

                        if !wants.is_empty() {
                            events
                                .send(RepoEvent::WantBlock(
                                    wants,
                                    Vec::from_iter(providers),
                                    timeout,
                                ))
                                .await
                                .ok();
                        }

                        for await block in blocks {
                            yield block
                        }
                    };

                    this.stream.replace(Box::pin(st));
                }
            }
        }
    }
}

impl<S: RepoTypes> IntoFuture for RepoGetBlocks<S> {
    type Output = Result<Vec<Block>, Error>;
    type IntoFuture = BoxFuture<'static, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        async move {
            let col = self.try_collect().await?;
            Ok(col)
        }
        .boxed()
    }
}

pub struct RepoPutBlock<S: RepoTypes> {
    repo: Repo<S>,
    block: Option<Block>,
    span: Option<Span>,
    broadcast_on_new_block: bool,
    gc_guard: Option<GCGuard>,
}

impl<S: RepoTypes> RepoPutBlock<S> {
    fn new(repo: &Repo<S>, block: &Block) -> Self {
        let block = Some(block.clone());
        Self {
            repo: Repo::clone(repo),
            block,
            span: None,
            broadcast_on_new_block: true,
            gc_guard: None,
        }
    }

    pub fn broadcast_on_new_block(mut self, v: bool) -> Self {
        self.broadcast_on_new_block = v;
        self
    }

    pub fn span(mut self, span: Span) -> Self {
        self.span = Some(span);
        self
    }

    #[allow(dead_code)]
    pub(crate) fn with_gc_guard(mut self, gc_guard: GCGuard) -> Self {
        self.gc_guard = Some(gc_guard);
        self
    }
}

impl<S: RepoTypes> IntoFuture for RepoPutBlock<S> {
    type IntoFuture = BoxFuture<'static, Self::Output>;
    type Output = Result<Cid, Error>;
    fn into_future(mut self) -> Self::IntoFuture {
        let block = self.block.take().expect("valid block is set");
        let gc_guard = self.gc_guard.take();
        let span = self.span.unwrap_or(Span::current());
        let span = debug_span!(parent: &span, "put_block", cid = %block.cid());
        async move {
            let _guard = match gc_guard {
                Some(guard) => guard,
                None => {
                    self.repo
                        .block_store_guard(std::slice::from_ref(block.cid()))
                        .await
                }
            };
            let (cid, res) = match self.repo.inner.block_store.put(&block).await {
                Ok(result) => result,
                Err(error) => {
                    self.repo.invalidate_gc_size();
                    return Err(error);
                }
            };

            let added_bytes = match res {
                BlockPut::NewBlock => block.len(),
                BlockPut::Existed => 0,
            };
            self.repo.blocks_stored([cid], added_bytes);

            let list = self.repo.inner.subscriptions.lock().remove(&cid);
            if let Some(list) = list {
                for (_token, waiter) in list {
                    let _ = waiter.sender.send(Ok(block.clone()));
                }
            }

            if let BlockPut::NewBlock = res {
                if self.broadcast_on_new_block
                    && let Some(mut event) = self.repo.repo_channel()
                {
                    _ = event.send(RepoEvent::NewBlock(block.clone())).await;
                }
            }

            Ok(cid)
        }
        .instrument(span)
        .boxed()
    }
}

pub struct RepoPutBlocks<S: RepoTypes> {
    repo: Repo<S>,
    blocks: Vec<Block>,
    span: Option<Span>,
    broadcast_on_new_block: bool,
    gc_guard: Option<GCGuard>,
}

impl<S: RepoTypes> RepoPutBlocks<S> {
    fn new(repo: &Repo<S>) -> Self {
        Self {
            repo: Repo::clone(repo),
            blocks: Vec::new(),
            span: None,
            broadcast_on_new_block: true,
            gc_guard: None,
        }
    }

    pub fn insert_block(mut self, block: Block) -> Self {
        self.blocks.push(block);
        self
    }

    pub fn insert_blocks(mut self, blocks: impl IntoIterator<Item = Block>) -> Self {
        self.blocks.extend(blocks);
        self
    }

    pub fn broadcast_on_new_block(mut self, v: bool) -> Self {
        self.broadcast_on_new_block = v;
        self
    }

    pub fn span(mut self, span: Span) -> Self {
        self.span = Some(span);
        self
    }

    #[allow(dead_code)]
    pub(crate) fn with_gc_guard(mut self, gc_guard: GCGuard) -> Self {
        self.gc_guard = Some(gc_guard);
        self
    }
}

impl<S: RepoTypes> IntoFuture for RepoPutBlocks<S> {
    type IntoFuture = BoxFuture<'static, Self::Output>;
    type Output = Result<Vec<Cid>, Error>;
    fn into_future(mut self) -> Self::IntoFuture {
        let gc_guard = self.gc_guard.take();
        let span = self.span.unwrap_or(Span::current());
        let blocks = self.blocks;
        let repo = self.repo;
        async move {
            if blocks.is_empty() {
                return Ok(Vec::new());
            }

            let _guard = match gc_guard {
                Some(guard) => guard,
                None => {
                    let cids = blocks.iter().map(|block| *block.cid()).collect::<Vec<_>>();
                    repo.block_store_guard(&cids).await
                }
            };
            let results = match repo.inner.block_store.put_many(&blocks).await {
                Ok(results) => results,
                Err(error) => {
                    // A failed batch can leave some blocks committed.
                    repo.inner
                        .temp_pins
                        .lock()
                        .record(blocks.iter().map(|block| *block.cid()));
                    repo.invalidate_gc_size();
                    return Err(error);
                }
            };
            let mut added_bytes = 0usize;
            for ((_, result), block) in results.iter().zip(&blocks) {
                if matches!(result, BlockPut::NewBlock) {
                    added_bytes = added_bytes.saturating_add(block.len());
                }
            }
            repo.blocks_stored(results.iter().map(|(cid, _)| *cid), added_bytes);

            let mut cids = Vec::with_capacity(results.len());
            for ((cid, res), block) in results.into_iter().zip(blocks.iter()) {
                let list = repo.inner.subscriptions.lock().remove(&cid);
                if let Some(list) = list {
                    for (_token, waiter) in list {
                        let _ = waiter.sender.send(Ok(block.clone()));
                    }
                }

                if let BlockPut::NewBlock = res
                    && self.broadcast_on_new_block
                    && let Some(mut event) = repo.repo_channel()
                {
                    _ = event.send(RepoEvent::NewBlock(block.clone())).await;
                }

                cids.push(cid);
            }

            Ok(cids)
        }
        .instrument(span)
        .boxed()
    }
}

pub struct RepoFetch<S: RepoTypes> {
    repo: Repo<S>,
    cid: Cid,
    span: Option<Span>,
    providers: Vec<PeerId>,
    recursive: bool,
    timeout: Option<Duration>,
    refs: crate::refs::IpldRefs,
    gc_guard: Option<GCGuard>,
}

impl<S: RepoTypes> RepoFetch<S> {
    pub fn new<C: Borrow<Cid>>(repo: Repo<S>, cid: C) -> Self {
        let cid = cid.borrow();
        Self {
            repo,
            cid: *cid,
            recursive: false,
            providers: vec![],
            timeout: None,
            refs: Default::default(),
            span: None,
            gc_guard: None,
        }
    }

    /// Fetch blocks recursively
    pub fn recursive(mut self) -> Self {
        self.recursive = true;
        self
    }

    /// Peer that may contain the block
    pub fn provider(mut self, peer_id: PeerId) -> Self {
        if !self.providers.contains(&peer_id) {
            self.providers.push(peer_id);
        }
        self
    }

    /// List of peers that may contain the block
    pub fn providers(mut self, providers: &[PeerId]) -> Self {
        self.providers = providers.to_vec();
        self
    }

    /// Fetch blocks to a specific depth
    pub fn depth(mut self, depth: u64) -> Self {
        self.refs = self.refs.with_max_depth(depth);
        self
    }

    /// Duration to fetch the block from the network before
    /// timing out
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout.replace(duration);
        self.refs = self.refs.with_timeout(duration);
        self
    }

    pub fn exit_on_error(mut self) -> Self {
        self.refs = self.refs.with_exit_on_error();
        self
    }

    /// Set tracing span
    pub fn span(mut self, span: Span) -> Self {
        self.span = Some(span);
        self
    }

    #[allow(dead_code)]
    pub(crate) fn with_gc_guard(mut self, gc_guard: GCGuard) -> Self {
        self.gc_guard = Some(gc_guard);
        self
    }
}

impl<S: RepoTypes> IntoFuture for RepoFetch<S> {
    type Output = Result<(), Error>;

    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(mut self) -> Self::IntoFuture {
        let cid = self.cid;
        let span = self.span.unwrap_or(Span::current());
        let recursive = self.recursive;
        let repo = self.repo;
        let span = debug_span!(parent: &span, "fetch", cid = %cid, recursive);
        let providers = self.providers;
        let timeout = self.timeout;
        let gc_guard = self.gc_guard.take();
        async move {
            // Although getting a block adds a guard, we will add a read guard here a head of time so we can hold it throughout this future
            let _guard = match gc_guard {
                Some(guard) => guard,
                None => repo.gc_guard().await,
            };
            let block = repo
                .get_block(cid)
                .with_gc_guard(_guard.clone())
                .providers(&providers)
                .timeout(timeout)
                .await?;

            if !recursive {
                return Ok(());
            }
            let ipld = block.to_ipld()?;

            let mut st = self
                .refs
                .with_gc_guard(_guard.clone())
                .with_only_unique()
                .providers(&providers)
                .refs_of_resolved(&repo, vec![(cid, ipld.clone())])
                .map_ok(|crate::refs::Edge { destination, .. }| destination)
                .into_stream()
                .boxed();

            while let Some(_c) = st.try_next().await? {}

            Ok(())
        }
        .instrument(span)
        .boxed()
    }
}

pub struct RepoInsertPin<S: RepoTypes> {
    repo: Repo<S>,
    cid: Cid,
    span: Option<Span>,
    providers: Vec<PeerId>,
    recursive: bool,
    timeout: Option<Duration>,
    local: bool,
    refs: crate::refs::IpldRefs,
    gc_guard: Option<GCGuard>,
}

impl<S: RepoTypes> RepoInsertPin<S> {
    pub fn new<C: Borrow<Cid>>(repo: Repo<S>, cid: C) -> Self {
        let cid = cid.borrow();
        Self {
            repo,
            cid: *cid,
            recursive: false,
            providers: vec![],
            local: false,
            timeout: None,
            refs: Default::default(),
            span: None,
            gc_guard: None,
        }
    }

    /// Recursively pin blocks
    pub fn recursive(mut self) -> Self {
        self.recursive = true;
        self
    }

    /// Pin local blocks only
    pub fn local(mut self) -> Self {
        self.local = true;
        self.refs = self.refs.with_existing_blocks();
        self
    }

    /// Set a flag to pin local blocks only
    pub fn set_local(mut self, local: bool) -> Self {
        self.local = local;
        if local {
            self.refs = self.refs.with_existing_blocks();
        }
        self
    }

    /// Peer that may contain the block to pin
    pub fn provider(mut self, peer_id: PeerId) -> Self {
        if !self.providers.contains(&peer_id) {
            self.providers.push(peer_id);
        }
        self
    }

    /// List of peers that may contain the block to pin
    pub fn providers(mut self, providers: &[PeerId]) -> Self {
        self.providers = providers.into();
        self
    }

    /// Pin to a specific depth of the graph
    pub fn depth(mut self, depth: u64) -> Self {
        self.refs = self.refs.with_max_depth(depth);
        self
    }

    /// Duration to fetch the block from the network before
    /// timing out
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout.replace(duration);
        self.refs = self.refs.with_timeout(duration);
        self
    }

    pub fn exit_on_error(mut self) -> Self {
        self.refs = self.refs.with_exit_on_error();
        self
    }

    pub(crate) fn with_gc_guard(mut self, gc_guard: GCGuard) -> Self {
        self.gc_guard = Some(gc_guard);
        self
    }

    /// Set tracing span
    pub fn span(mut self, span: Span) -> Self {
        self.span = Some(span);
        self
    }
}

impl<S: RepoTypes> IntoFuture for RepoInsertPin<S> {
    type Output = Result<(), Error>;

    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let cid = self.cid;
        let local = self.local;
        let span = self.span.unwrap_or(Span::current());
        let recursive = self.recursive;
        let repo = self.repo;
        let span = debug_span!(parent: &span, "insert_pin", cid = %cid, recursive);
        let providers = self.providers;
        let timeout = self.timeout;
        let gc_guard = self.gc_guard;
        async move {
            let _guard = match gc_guard {
                Some(guard) => guard,
                None => repo.gc_guard().await,
            };
            let block = repo
                .get_block(cid)
                .with_gc_guard(_guard.clone())
                .providers(&providers)
                .set_local(local)
                .timeout(timeout)
                .await?;

            if !recursive {
                repo.insert_direct_pin(&cid).await?
            } else {
                let ipld = block.to_ipld()?;

                let st = self
                    .refs
                    .with_gc_guard(_guard.clone())
                    .with_only_unique()
                    .with_exit_on_error()
                    .providers(&providers)
                    .refs_of_resolved(&repo, vec![(cid, ipld.clone())])
                    .map_ok(|crate::refs::Edge { destination, .. }| destination)
                    .into_stream()
                    .boxed();

                repo.insert_recursive_pin(&cid, st).await?
            }
            Ok(())
        }
        .instrument(span)
        .boxed()
    }
}

pub struct RepoRemovePin<S: RepoTypes> {
    repo: Repo<S>,
    cid: Cid,
    span: Option<Span>,
    recursive: bool,
    refs: crate::refs::IpldRefs,
    gc_guard: Option<GCGuard>,
}

impl<S: RepoTypes> RepoRemovePin<S> {
    pub fn new<C: Borrow<Cid>>(repo: Repo<S>, cid: C) -> Self {
        let cid = cid.borrow();
        Self {
            repo,
            cid: *cid,
            recursive: false,
            refs: Default::default(),
            span: None,
            gc_guard: None,
        }
    }

    /// Recursively unpin blocks
    pub fn recursive(mut self) -> Self {
        self.recursive = true;
        self
    }

    pub(crate) fn with_gc_guard(mut self, gc_guard: GCGuard) -> Self {
        self.gc_guard = Some(gc_guard);
        self
    }

    /// Set tracing span
    pub fn span(mut self, span: Span) -> Self {
        self.span = Some(span);
        self
    }
}

impl<S: RepoTypes> IntoFuture for RepoRemovePin<S> {
    type Output = Result<(), Error>;

    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let cid = self.cid;
        let span = self.span.unwrap_or(Span::current());
        let recursive = self.recursive;
        let repo = self.repo;

        let span = debug_span!(parent: &span, "remove_pin", cid = %cid, recursive);
        let gc_guard = self.gc_guard;
        async move {
            let _guard = match gc_guard {
                Some(guard) => guard,
                None => repo.gc_guard().await,
            };
            if !recursive {
                repo.remove_direct_pin(&cid).await
            } else {
                // start walking refs of the root after loading it

                let block = match repo.get_block_now(&cid).await? {
                    Some(b) => b,
                    None => {
                        return Err(anyhow::anyhow!("pinned root not found: {}", cid));
                    }
                };

                let ipld = block.to_ipld()?;
                let st = self
                    .refs
                    .with_gc_guard(_guard.clone())
                    .with_only_unique()
                    .with_existing_blocks()
                    .refs_of_resolved(&repo, vec![(cid, ipld)])
                    .map_ok(|crate::refs::Edge { destination, .. }| destination)
                    .into_stream()
                    .boxed();

                repo.remove_recursive_pin(&cid, st).await
            }
        }
        .instrument(span)
        .boxed()
    }
}

#[cfg(test)]
mod repo_tests {
    use super::*;
    use ipld_core::codec::Codec;
    use ipld_core::ipld::Ipld;
    use multihash_codetable::{Code, MultihashDigest};

    fn raw_block(data: &[u8]) -> Block {
        let cid = Cid::new_v1(0x55, Code::Sha2_256.digest(data));
        Block::new(cid, data.to_vec()).unwrap()
    }

    fn dag_cbor(ipld: &Ipld) -> Block {
        let data = serde_ipld_dagcbor::codec::DagCborCodec::encode_to_vec(ipld).unwrap();
        let cid = Cid::new_v1(0x71, Code::Sha2_256.digest(&data));
        Block::new(cid, data).unwrap()
    }

    #[tokio::test]
    async fn block_store_failure_notifies_all_waiters() {
        let repo = Repo::new_memory();
        let cid = *raw_block(b"failed block").cid();
        let (first_tx, first_rx) = futures::channel::oneshot::channel();
        let (second_tx, second_rx) = futures::channel::oneshot::channel();
        let gc_guard = repo.gc_guard().await;

        repo.inner
            .subscriptions
            .lock()
            .entry(cid)
            .or_default()
            .extend([
                (
                    1,
                    BlockWaiter {
                        sender: first_tx,
                        gc_guard: gc_guard.clone(),
                    },
                ),
                (
                    2,
                    BlockWaiter {
                        sender: second_tx,
                        gc_guard,
                    },
                ),
            ]);

        repo.notify_block_store_failed(cid, std::io::Error::other("disk full").into());

        assert_eq!(
            first_rx.await.unwrap().unwrap_err().to_string(),
            "disk full"
        );
        assert_eq!(
            second_rx.await.unwrap().unwrap_err().to_string(),
            "disk full"
        );
        assert!(!repo.inner.subscriptions.lock().contains_key(&cid));
    }

    #[tokio::test]
    async fn recursive_remove_walks_shared_subtree_once() {
        let repo = Repo::new_memory();
        repo.init().await.unwrap();

        // diamond: root -> {a, b}, a -> shared, b -> shared
        let shared = dag_cbor(&Ipld::String("shared".into()));
        let a = dag_cbor(&Ipld::List(vec![
            Ipld::Integer(0),
            Ipld::Link(*shared.cid()),
        ]));
        let b = dag_cbor(&Ipld::List(vec![
            Ipld::Integer(1),
            Ipld::Link(*shared.cid()),
        ]));
        let root = dag_cbor(&Ipld::List(vec![
            Ipld::Link(*a.cid()),
            Ipld::Link(*b.cid()),
        ]));

        for blk in [&shared, &a, &b, &root] {
            repo.put_block(blk).await.unwrap();
        }

        let removed = repo.remove_block(*root.cid(), true).await.unwrap();

        assert_eq!(
            removed.len(),
            4,
            "expected root+a+b+shared once: {removed:?}"
        );
        for blk in [&shared, &a, &b, &root] {
            assert!(
                !repo.contains(blk.cid()).await.unwrap(),
                "block still present: {}",
                blk.cid()
            );
        }
    }

    #[tokio::test]
    async fn migrate_copies_blocks_and_pins() {
        let src = Repo::new_memory();
        src.init().await.unwrap();
        let dst = Repo::new_memory();
        dst.init().await.unwrap();

        let direct = raw_block(b"direct pinned block");
        let leaf = dag_cbor(&Ipld::String("leaf".into()));
        let root = dag_cbor(&Ipld::List(vec![Ipld::Link(*leaf.cid())]));

        for blk in [&direct, &leaf, &root] {
            src.put_block(blk).await.unwrap();
        }
        src.pin(*direct.cid()).await.unwrap();
        src.pin(*root.cid()).recursive().await.unwrap();

        src.migrate(&dst).await.unwrap();

        for blk in [&direct, &leaf, &root] {
            assert!(
                dst.contains(blk.cid()).await.unwrap(),
                "missing block {}",
                blk.cid()
            );
        }
        assert!(dst.is_pinned(direct.cid()).await.unwrap());
        assert!(dst.is_pinned(root.cid()).await.unwrap());
        assert!(
            dst.is_pinned(leaf.cid()).await.unwrap(),
            "leaf must be indirectly pinned after migrating the recursive pin"
        );
    }
}
