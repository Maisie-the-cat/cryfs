use anyhow::{Result, anyhow};
use async_trait::async_trait;
use futures::FutureExt as _;
use std::collections::{HashMap, hash_map::Entry};
use std::fmt::Debug;
use std::sync::Mutex;

use cryfs_blobstore::{BlobId, BlobStore};
use cryfs_rustfs::{FsError, FsResult};
use cryfs_utils::async_drop::{
    AsyncDrop, AsyncDropArc, AsyncDropGuard, AsyncDropHashMap, AsyncDropOption,
    AsyncDropTokioOnceCell,
};
use futures::future::BoxFuture;

use crate::filesystem::fsblobstore::FsBlob;

mod loaded_blob;
use loaded_blob::LoadedBlob;

// TODO Could this implementaton be replaced by using the [lockable] crate? Maybe if [lockable] offers a way to get a "handle" to a locked value
//      without actually locking it? And that handle means the value is kept in the [lockable] map and the handle can be used to lock when needed.
//      Then we could store that handle in a [ConcurrentFsBlob]. The downside might be that we don't get RWLock like behavior, [lockable] currently
//      only supports fully locking a key. But we could probably add RwLock support to [lockable] if needed.

#[derive(Debug)]
pub struct LoadedBlobs<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    // TODO Here (and in other places using BlockId or BlobId as hash map/set key), use a faster hash function, e.g. just take the first 8 bytes of the id. Ids are already random.
    loaded_blobs: Mutex<AsyncDropGuard<AsyncDropHashMap<BlobId, AsyncDropArc<LoadedBlob<'a, B>>>>>,
}

impl<'a, B> LoadedBlobs<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    pub fn new() -> AsyncDropGuard<Self> {
        AsyncDropGuard::new(Self {
            loaded_blobs: Mutex::new(AsyncDropHashMap::new()),
        })
    }

    pub async fn try_insert_loading<F>(
        &self,
        blob_id: BlobId,
        loading_fn: impl FnOnce() -> F + Send,
    ) -> Result<()>
    where
        F: Future<Output = Result<AsyncDropGuard<AsyncDropOption<FsBlob<'a, B>>>>> + Send,
    {
        let new_blob = {
            let mut loaded_blobs = self.loaded_blobs.lock().unwrap();
            match loaded_blobs.entry(blob_id) {
                Entry::Occupied(_) => {
                    return Err(anyhow!("Blob with id {} is already loaded", blob_id));
                }
                Entry::Vacant(entry) => {
                    let new_blob = AsyncDropArc::new(LoadedBlob::new_loading());
                    entry.insert(AsyncDropArc::clone(&new_blob));
                    new_blob
                }
            }
        };

        // Now the lock on `loaded_blobs` is released, and we can await the loading future.
        new_blob
            .get_loaded_or_try_loading(loading_fn)
            .expect("We just created a new blob in the LoadingOrLoaded state, so this should always return Some")
            .await?
            .async_drop()
            .await?;
        Ok(())
    }

    /// If the blob is LoadedBlob::LoadingOrLoaded, this will return the loaded blob.
    /// If the blob is LoadedBlob::{LoadedAndWaitingForRemoval,RemovalInProgress}, this will return None.
    /// If the blob doesn't exist in the map, this will create a new entry for it and trigger loading
    pub async fn get_loaded_or_try_loading<F, E>(
        &self,
        blob_id: BlobId,
        loading_fn: impl FnOnce() -> F + Send,
    ) -> Result<AsyncDropGuard<AsyncDropOption<AsyncDropArc<FsBlob<'a, B>>>>, E>
    where
        F: Future<Output = Result<AsyncDropGuard<AsyncDropOption<FsBlob<'a, B>>>, E>> + Send,
        E: Send,
    {
        let entry = {
            let mut loaded_blobs = self.loaded_blobs.lock().unwrap();
            match loaded_blobs.entry(blob_id) {
                Entry::Occupied(entry) => AsyncDropArc::clone(entry.get()),
                Entry::Vacant(entry) => {
                    let new_blob = AsyncDropArc::new(LoadedBlob::new_loading());
                    entry.insert(AsyncDropArc::clone(&new_blob));
                    new_blob
                }
            }
        };

        // Now the lock on `loaded_blobs` is released, and we can await the loading future.
        entry
            .get_loaded_or_try_loading(loading_fn)
            .expect("We just created a new blob in the LoadingOrLoaded state, so this should always return Some")
            .await
    }

    pub async fn unload_if_refcount_zero<'s>(&'s self, blob_id: BlobId) -> Result<()>
    where
        's: 'a,
    {
        let to_drop = {
            let mut loaded_blobs = self.loaded_blobs.lock().unwrap();
            match loaded_blobs.entry(blob_id) {
                Entry::Occupied(mut entry) => {
                    if entry.get_mut().can_be_pruned() {
                        // If the blob can be pruned, we remove it from the map and return it for dropping.
                        let loaded_blob = entry.remove();
                        Some(loaded_blob)
                    } else {
                        // If the blob is still in use, we don't drop it and return None.
                        None
                    }
                }
                Entry::Vacant(_) => {
                    panic!("Can't unload a blob that is not loaded: {}", blob_id);
                }
            }
        };

        // Now the lock on `loaded_blobs` is released, and we can drop the blob.
        if let Some(mut to_drop) = to_drop {
            to_drop.async_drop().await?;
        }
        Ok(())
    }
}

#[async_trait]
impl<'a, B> AsyncDrop for LoadedBlobs<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    type Error = FsError;

    async fn async_drop_impl(&mut self) -> FsResult<()> {
        let loaded_blobs = std::mem::replace(
            &mut self.loaded_blobs,
            Mutex::new(AsyncDropGuard::new_invalid()),
        );
        let mut loaded_blobs = loaded_blobs.into_inner().unwrap();
        loaded_blobs.async_drop().await?;
        Ok(())
    }
}
