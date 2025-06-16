use anyhow::{Context, Result, anyhow};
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
    async_drop::{AsyncDrop, AsyncDropArc, AsyncDropGuard, AsyncDropHashMap, AsyncDropOption},
    stream::for_each_unordered,
};

use crate::filesystem::{
    concurrentfsblobstore::{blob::ConcurrentFsBlob, loaded_blobs::LoadedBlobs},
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

    /// All currently loaded blobs are kept in this hash map, and if requested again, they will be returned from the hash map.
    loaded_blobs: AsyncDropGuard<LoadedBlobs<'a, B>>,
}

impl<'a, B> ConcurrentFsBlobStore<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    pub fn new(underlying_store: &'a mut FsBlobStore<B>) -> AsyncDropGuard<Self> {
        AsyncDropGuard::new(Self {
            underlying_store,
            loaded_blobs: LoadedBlobs::new(),
        })
    }

    pub async fn create_root_dir_blob<'s>(&'s self, root_blob_id: BlobId) -> Result<()>
    where
        's: 'a,
    {
        self.loaded_blobs
            .try_insert_loading(root_blob_id, async move || {
                Ok(AsyncDropOption::some(
                    self.underlying_store
                        .create_root_dir_blob(&root_blob_id)
                        .await?,
                ))
            })
            .await
            .context(format!("Tried to create root blob with id {root_blob_id}"))?;
        Ok(())
    }

    // pub async fn create_file_blob<'s>(
    //     &'s self,
    //     parent: &BlobId,
    // ) -> Result<AsyncDropGuard<ConcurrentFsBlob<'a, 's, B>>>
    // where
    //     's: 'a,
    // {
    //     Ok(self._add_created_blob(self.underlying_store.create_file_blob(parent).await?))
    // }

    // pub async fn create_dir_blob<'s>(
    //     &'s self,
    //     parent: &BlobId,
    // ) -> Result<AsyncDropGuard<ConcurrentFsBlob<'a, 's, B>>>
    // where
    //     's: 'a,
    // {
    //     Ok(self._add_created_blob(self.underlying_store.create_dir_blob(parent).await?))
    // }

    // pub async fn create_symlink_blob<'s>(
    //     &'s self,
    //     parent: &BlobId,
    //     target: &str,
    // ) -> Result<AsyncDropGuard<ConcurrentFsBlob<'a, 's, B>>>
    // where
    //     's: 'a,
    // {
    //     Ok(self._add_created_blob(
    //         self.underlying_store
    //             .create_symlink_blob(parent, target)
    //             .await?,
    //     ))
    // }

    // fn _add_created_blob<'s>(
    //     &'s self,
    //     blob: AsyncDropGuard<FsBlob<'a, B>>,
    // ) -> AsyncDropGuard<ConcurrentFsBlob<'a, 's, B>>
    // where
    //     's: 'a,
    // {
    //     self.loaded_blobs
    //         .try_insert_loaded(blob)
    //         .expect("We just created this blob, but it already exists in the map?");
    //     ConcurrentFsBlob::new(blob_arc_clone, self)
    // }

    pub async fn load<'s>(
        &'s self,
        blob_id: &BlobId,
    ) -> Result<AsyncDropGuard<AsyncDropOption<ConcurrentFsBlob<'a, 's, B>>>>
    where
        's: 'a,
    {
        let loaded = self
            .loaded_blobs
            .get_loaded_or_try_loading(*blob_id, async move || {
                Ok::<_, anyhow::Error>(AsyncDropOption::new(
                    self.underlying_store.load(blob_id).await?,
                ))
            })
            .await?;
        Ok(AsyncDropOption::map(loaded, |loaded| {
            ConcurrentFsBlob::new(loaded, self)
        }))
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

        // First drop the blob so that the strong_count gets decremented and the instance in `loaded_blobs` might be the last remaining one
        blob.async_drop().await?;
        std::mem::drop(blob);

        // Now we can remove it from the map
        self.loaded_blobs.unload_if_refcount_zero(blob_id).await?;
        Ok(())
    }

    // pub async fn num_blocks(&self) -> Result<u64> {
    //     self.underlying_store.num_blocks().await
    // }

    // pub fn estimate_space_for_num_blocks_left(&self) -> Result<u64> {
    //     self.underlying_store.estimate_space_for_num_blocks_left()
    // }

    // // virtual means "space we can use" as opposed to "space it takes on the disk" (i.e. virtual is without headers, checksums, ...)
    // pub fn virtual_block_size_bytes(&self) -> Byte {
    //     self.underlying_store.virtual_block_size_bytes()
    // }

    // pub async fn remove_by_id(&self, id: &BlobId) -> Result<RemoveResult> {
    //     todo!()
    //     //self.blobstore.remove_by_id(id).await
    // }

    // #[cfg(any(test, feature = "testutils"))]
    // pub async fn clear_cache_slow(&self) -> Result<()> {
    //     self.underlying_store.clear_cache_slow().await
    // }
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
        self.loaded_blobs.async_drop().await?;
        Ok(())
    }
}

// TODO Tests
