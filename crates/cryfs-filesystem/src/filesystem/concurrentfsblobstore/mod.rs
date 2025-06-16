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
mod loaded_blobs;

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
