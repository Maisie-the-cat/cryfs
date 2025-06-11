use anyhow::Result;
use async_trait::async_trait;
use byte_unit::Byte;
use futures::future::BoxFuture;
use std::{
    collections::{
        HashMap,
        hash_map::{Entry, OccupiedEntry},
    },
    fmt::Debug,
    sync::Mutex,
};
use tokio_condvar::Condvar;

use cryfs_blobstore::{BlobId, BlobStore, RemoveResult};
use cryfs_rustfs::{FsError, FsResult};
use cryfs_utils::{
    async_drop::{AsyncDrop, AsyncDropArc, AsyncDropGuard, AsyncDropHashMap},
    stream::for_each_unordered,
};

use crate::filesystem::{
    concurrentfsblobstore::blob::ConcurrentFsBlob,
    fsblobstore::{FsBlob, FsBlobStore},
};

mod blob;

mod details {
    use super::*;

    #[derive(Debug)]
    pub struct LoadedBlob<'a, B>
    where
        B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
        for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
    {
        blob: LoadedBlobImpl<'a, B>,
    }

    impl<'a, B> LoadedBlob<'a, B>
    where
        B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
        for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
    {
        /// Creates a new [LoadedBlob] and immediately returns a first arc clone of the blob to be used by the calling task
        pub fn new(
            blob: AsyncDropGuard<FsBlob<'a, B>>,
        ) -> (
            AsyncDropGuard<Self>,
            AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>,
        ) {
            let blob = AsyncDropArc::new(blob);
            let blob_clone = AsyncDropArc::clone(&blob);
            let this = AsyncDropGuard::new(Self {
                blob: LoadedBlobImpl::Loaded { blob },
            });
            (this, blob_clone)
        }

        pub fn blob_arc_clone(&self) -> Option<AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>> {
            match &self.blob {
                LoadedBlobImpl::Loaded { blob } => Some(AsyncDropArc::clone(blob)),
                LoadedBlobImpl::LoadedAndWaitingForRemoval { .. } => {
                    // The blob is loaded and another task is waiting to remove it.
                    // Let's return the blob as nonexisting
                    None
                }
                LoadedBlobImpl::RemovalInProgress { .. } => {
                    // The blob is being removed. Let's return it as nonexisting
                    None
                }
            }
        }

        pub fn can_be_pruned(&self) -> bool {
            match &self.blob {
                LoadedBlobImpl::Loaded { blob } => {
                    // If the strong count is 1, then there is no task holding a handle to the blob, only the entry in the map itself. We can remove it.
                    AsyncDropArc::strong_count(blob) == 1
                }
                LoadedBlobImpl::LoadedAndWaitingForRemoval { .. }
                | LoadedBlobImpl::RemovalInProgress { .. } => {
                    // If the blob is being removed, then we can't remove it yet
                    // The removal task will eventually remove it.
                    false
                }
            }
        }

        pub fn arc_try_unwrap_blob(
            this: AsyncDropGuard<Self>,
        ) -> Result<AsyncDropGuard<FsBlob<'a, B>>, AsyncDropGuard<Self>> {
            let this = this.unsafe_into_inner_dont_drop();
            match this.blob {
                LoadedBlobImpl::Loaded { blob } => match AsyncDropArc::try_unwrap(blob) {
                    Ok(blob) => Ok(blob),
                    Err(blob) => Err(AsyncDropGuard::new(Self {
                        blob: LoadedBlobImpl::Loaded { blob },
                    })),
                },
                LoadedBlobImpl::LoadedAndWaitingForRemoval { .. }
                | LoadedBlobImpl::RemovalInProgress { .. } => {
                    panic!("This should only be called if Self::can_be_pruned() is true")
                }
            }
        }
    }

    #[async_trait]
    impl<'a, B> AsyncDrop for LoadedBlob<'a, B>
    where
        B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
        for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
    {
        type Error = FsError;

        async fn async_drop_impl(&mut self) -> FsResult<()> {
            match &mut self.blob {
                LoadedBlobImpl::Loaded { blob } => {
                    blob.async_drop().await?;
                }
                LoadedBlobImpl::LoadedAndWaitingForRemoval { blob, .. } => {
                    blob.async_drop().await?;
                }
                LoadedBlobImpl::RemovalInProgress { .. } => {}
            }
            Ok(())
        }
    }

    pub enum LoadedBlobImpl<'a, B>
    where
        B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
        for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
    {
        /// Blob is currently being loaded.
        Loading {
            /// The blob is being loaded, but not yet available
            // TODO No Box<dyn>
            blob: BoxFuture<'a, Result<AsyncDropGuard<FsBlob<'a, B>>, FsError>>,
        },

        /// Blob is loaded and some task has a handle to it, nothing special.
        Loaded {
            blob: AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>,
        },

        /// Blob is loaded and some task has a handle to it, and another task is currently waiting to remove it.
        /// "Remove" in this case means remove the blob from the underlying store, not just unload it.
        /// Any new tasks wanting to re-create the blob need to wait until removal is complete.
        LoadedAndWaitingForRemoval {
            blob: AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>,

            /// The other task is waiting for this condvar before proceeding with the removal
            removal_start_condvar: Condvar,

            /// The removing task will notify this condvar when removal is complete
            removal_complete_condvar: Condvar,
        },

        /// A task is currently removing the blob. No other task currently has a handle to it.
        /// "Remove" in this case means remove the blob from the underlying store, not just unload it.
        /// Any new tasks wanting to re-create the blob need to wait until removal is complete.
        RemovalInProgress {
            /// The removing task will notify this condvar when removal is complete
            removal_complete_condvar: Condvar,
        },
    }
    impl<'a, B> Debug for LoadedBlobImpl<'a, B>
    where
        B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
        for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
    {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                LoadedBlobImpl::Loading { .. } => {
                    f.debug_struct("LoadedBlobImpl::Loading").finish()
                }
                LoadedBlobImpl::Loaded { blob } => f
                    .debug_struct("LoadedBlobImpl::Loaded")
                    .field("blob", blob)
                    .finish(),
                LoadedBlobImpl::LoadedAndWaitingForRemoval { blob, .. } => f
                    .debug_struct("LoadedBlobImpl::LoadedAndWaitingForRemoval")
                    .field("blob", blob)
                    .finish(),
                LoadedBlobImpl::RemovalInProgress { .. } => {
                    f.debug_struct("LoadedBlobImpl::RemovalInProgress").finish()
                }
            }
        }
    }
}
use details::LoadedBlob;

/// This is a wrapper around [FsBlobStore] that allows parallel access to the underlying blob store,
/// i.e. the same blob can be requested multiple times concurrently and it won't deadlock.
/// [FsBlobStore] itself will get a lock on any accessed blocks via [LockingBlockstore], which can easily cause deadlocks if you keep
/// blobs around or don't consistently lock blobs in the same order. [ConcurrentFsBlobStore] solves this.
///
/// This makes using a [FsBlobStore] significantly easier. You can
/// - keep blobs around in nodes and don't have to worry about other threads maybe trying to get a lock on them
/// - stop worrying about the order you lock/load blobs in. And you can load all blobs you need concurrently instead of one after the other.
pub struct ConcurrentFsBlobStore<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    underlying_store: &'a mut FsBlobStore<B>,

    // TODO Here (and in other places using BlockId or BlobId as hash map/set key), use a faster hash function, e.g. just take the first 8 bytes of the id. Ids are already random.
    /// All currently loaded blobs are kept in this hash map, and if requested again, they will be returned from the hash map.
    loaded_blobs: Mutex<AsyncDropGuard<AsyncDropHashMap<BlobId, LoadedBlob<'a, B>>>>,
}

impl<'a, B> ConcurrentFsBlobStore<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    pub fn new(underlying_store: &'a mut FsBlobStore<B>) -> AsyncDropGuard<Self> {
        AsyncDropGuard::new(Self {
            underlying_store,
            loaded_blobs: Mutex::new(AsyncDropHashMap::new()),
        })
    }

    pub async fn create_root_dir_blob(&self, root_blob_id: &BlobId) -> Result<()> {
        let loaded_blobs = self.loaded_blobs.lock().unwrap();
        match loaded_blobs.entry(*root_blob_id) {
            Entry::Occupied(_) => {
                return Err(anyhow::anyhow!(
                    "Root blob with id {} already exists in the store",
                    root_blob_id
                ));
            }
            Entry::Vacant(entry) => {
                let inserted = loaded_blobs
                    .try_insert(
                        *root_blob_id,
                        LoadedBlob::new_loading(async move {
                            self.underlying_store
                                .create_root_dir_blob(root_blob_id)
                                .await
                        }),
                    )
                    .unwrap();
                TODO
                inserted.wait_until_loaded().await
            }
        }
    }

    pub async fn create_file_blob<'s>(
        &'s self,
        parent: &BlobId,
    ) -> Result<AsyncDropGuard<ConcurrentFsBlob<'a, 's, B>>>
    where
        's: 'a,
    {
        Ok(self._add_created_blob(self.underlying_store.create_file_blob(parent).await?))
    }

    pub async fn create_dir_blob<'s>(
        &'s self,
        parent: &BlobId,
    ) -> Result<AsyncDropGuard<ConcurrentFsBlob<'a, 's, B>>>
    where
        's: 'a,
    {
        Ok(self._add_created_blob(self.underlying_store.create_dir_blob(parent).await?))
    }

    pub async fn create_symlink_blob<'s>(
        &'s self,
        parent: &BlobId,
        target: &str,
    ) -> Result<AsyncDropGuard<ConcurrentFsBlob<'a, 's, B>>>
    where
        's: 'a,
    {
        Ok(self._add_created_blob(
            self.underlying_store
                .create_symlink_blob(parent, target)
                .await?,
        ))
    }

    fn _add_created_blob<'s>(
        &'s self,
        blob: AsyncDropGuard<FsBlob<'a, B>>,
    ) -> AsyncDropGuard<ConcurrentFsBlob<'a, 's, B>>
    where
        's: 'a,
    {
        let blob_id = blob.blob_id();
        let mut loaded_blobs = self.loaded_blobs.lock().unwrap();
        let (blob, blob_arc_clone) = LoadedBlob::new(blob);
        loaded_blobs
            .try_insert(blob_id, blob)
            .expect("We just created this blob, but it already exists in the map?");
        ConcurrentFsBlob::new(blob_arc_clone, self)
    }

    pub async fn load<'s>(
        &'s self,
        blob_id: &BlobId,
    ) -> Result<Option<AsyncDropGuard<ConcurrentFsBlob<'a, 's, B>>>>
    where
        's: 'a,
    {
        let make_guard =
            |entry: AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>| ConcurrentFsBlob::new(entry, self);
        match self.loaded_blobs.lock().unwrap().entry(*blob_id) {
            Entry::Occupied(entry) => {
                let blob = entry.get().blob_arc_clone();
                let Some(blob) = blob else {
                    // The blob is due for removal. Let's return it as nonexisting
                    return Ok(None);
                };
                Ok(Some(make_guard(blob)))
            }
            Entry::Vacant(entry) => {
                // TODO Don't block whole store during the load
                if let Some(blob) = self.underlying_store.load(blob_id).await? {
                    let (blob, blob_arc_clone) = LoadedBlob::new(blob);
                    entry.insert(blob);
                    Ok(Some(make_guard(blob_arc_clone)))
                } else {
                    Ok(None)
                }
            }
        }
    }

    /// To be called when [ConcurrentFsBlob]s go out of scope
    async fn unload<'s>(
        &'s self,
        mut blob: AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>,
    ) -> Result<()>
    where
        's: 'a,
    {
        let blob_id = blob.blob_id();

        // First drop the blob so that the instance in `loaded_blobs` might be the last remaining one
        blob.async_drop().await?;
        std::mem::drop(blob);

        // Now we can check if we can drop the blob from the map
        let to_drop = {
            let mut loaded_blobs = self.loaded_blobs.lock().unwrap();
            let Entry::Occupied(blob) = loaded_blobs.entry(blob_id) else {
                panic!("Tried to unload a blob that wasn't loaded");
            };

            if blob.get().can_be_pruned() {
                // If this is the last reference, prune it from the map
                let blob = OccupiedEntry::remove(blob);
                Some(
                    LoadedBlob::arc_try_unwrap_blob(blob)
                        .expect("We just checked the strong_count, this should always succeed"),
                )
            } else {
                None
            }

            // Drop the loaded_blobs lock before we drop the blob, so we don't keep the whole map locked while we drop one blob.
            // Note: This means, now another task may come in and try to load it while we drop it.
            // So the underlying blob store must be thread safe, which [LockingBlockStore] is thanks to the [lockable] crate.
        };

        if let Some(mut to_drop) = to_drop {
            // Now we can drop the blob, which will also call async_drop_impl on it
            to_drop.async_drop().await?;
        }

        Ok(())
    }

    pub async fn num_blocks(&self) -> Result<u64> {
        self.underlying_store.num_blocks().await
    }

    pub fn estimate_space_for_num_blocks_left(&self) -> Result<u64> {
        self.underlying_store.estimate_space_for_num_blocks_left()
    }

    // virtual means "space we can use" as opposed to "space it takes on the disk" (i.e. virtual is without headers, checksums, ...)
    pub fn virtual_block_size_bytes(&self) -> Byte {
        self.underlying_store.virtual_block_size_bytes()
    }

    pub async fn remove_by_id(&self, id: &BlobId) -> Result<RemoveResult> {
        todo!()
        //self.blobstore.remove_by_id(id).await
    }

    #[cfg(any(test, feature = "testutils"))]
    pub async fn clear_cache_slow(&self) -> Result<()> {
        self.underlying_store.clear_cache_slow().await
    }
}

impl<'a, B> Debug for ConcurrentFsBlobStore<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConcurrentFsBlobStore").finish()
    }
}

#[async_trait]
impl<'a, B> AsyncDrop for ConcurrentFsBlobStore<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    type Error = anyhow::Error;

    async fn async_drop_impl(&mut self) -> Result<()> {
        let to_drop = {
            let mut loaded_blobs = self.loaded_blobs.lock().unwrap();
            loaded_blobs
                .drain()
                .map(|(_blob_id, blob)| blob)
                .collect::<Vec<_>>()
        };
        for_each_unordered(to_drop.into_iter(), |mut blob| async move {
            blob.async_drop().await
        })
        .await?;
        Ok(())
    }
}

// TODO Tests
