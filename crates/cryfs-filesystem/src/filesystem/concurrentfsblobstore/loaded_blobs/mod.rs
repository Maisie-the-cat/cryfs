use async_trait::async_trait;
use futures::join;
use futures::{FutureExt, future::BoxFuture};
use std::sync::Mutex;
use std::{
    collections::{HashMap, hash_map::Entry},
    fmt::Debug,
};
use tokio::task::JoinHandle;

use crate::filesystem::fsblobstore::FsBlob;
use cryfs_blobstore::{BlobId, BlobStore};
use cryfs_utils::{
    async_drop::{AsyncDrop, AsyncDropArc, AsyncDropGuard, AsyncDropHashMap},
    stream::for_each_unordered,
};

#[derive(Debug)]
pub struct LoadedBlobs<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    // TODO Here (and in other places using BlockId or BlobId as hash map/set key), use a faster hash function, e.g. just take the first 8 bytes of the id. Ids are already random.
    blobs: Mutex<HashMap<BlobId, BlobState<'a, B>>>,
}

impl<'a, B> LoadedBlobs<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    pub fn new() -> AsyncDropGuard<Self> {
        AsyncDropGuard::new(Self {
            blobs: Mutex::new(HashMap::new()),
        })
    }

    pub fn try_insert<F>(
        &self,
        blob_id: BlobId,
        loading_fn: impl FnOnce() -> F + Send + 'a,
    ) -> Result<(), anyhow::Error>
    where
        F: futures::Future<Output = anyhow::Result<AsyncDropGuard<FsBlob<'a, B>>>> + Send + 'static,
    {
        let mut blobs = self.blobs.lock().unwrap();
        match blobs.entry(blob_id) {
            Entry::Occupied(_) => Err(anyhow::anyhow!(
                "Blob with id {} is already loaded",
                blob_id
            )),
            Entry::Vacant(entry) => {
                let loading_task = async move {
                    let loaded_blob = loading_fn().await?;
                    Ok(Some(loaded_blob))
                };
                let task = loading_task.boxed();
                entry.insert(BlobState::Loading { task });
                Ok(())
            }
        }
    }

    pub fn get_loaded_or_insert_loading<F>(
        &self,
        blob_id: BlobId,
        loading_fn: impl FnOnce() -> F + Send,
    ) -> Result<Option<AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>>, anyhow::Error>
    where
        F: futures::Future<Output = anyhow::Result<Option<AsyncDropGuard<FsBlob<'a, B>>>>>
            + Send
            + 'static,
    {
        let mut blobs = self.blobs.lock().unwrap();
        match blobs.entry(blob_id) {
            Entry::Occupied(mut entry) => match entry.get_mut() {
                BlobState::Loading { task } => {
                    todo!()
                }
                BlobState::Loaded { blob } => Ok(Some(AsyncDropArc::clone(blob))),
            },
            Entry::Vacant(entry) => {
                let task = loading_fn().boxed();
                entry.insert(BlobState::Loading { task });
                todo!()
            }
        }
    }
}

#[async_trait]
impl<'a, B> AsyncDrop for LoadedBlobs<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    type Error = anyhow::Error;

    async fn async_drop_impl(&mut self) -> Result<(), Self::Error> {
        let mut loading_blobs = Vec::new();
        let mut loaded_blobs = Vec::new();
        {
            let mut blobs = self.blobs.lock().unwrap();
            for (_, state) in blobs.drain() {
                match state {
                    BlobState::Loading { task } => {
                        loading_blobs.push(task);
                    }
                    BlobState::Loaded { blob } => {
                        loaded_blobs.push(blob);
                    }
                }
            }
        }
        let (results1, results2) = join!(
            for_each_unordered(loading_blobs.into_iter(), |task| async move {
                let loaded = task.await?;
                if let Some(mut loaded) = loaded {
                    loaded.async_drop().await?;
                }
                Ok::<_, anyhow::Error>(())
            }),
            for_each_unordered(loaded_blobs.into_iter(), |mut blob| async move {
                blob.async_drop().await
            }),
        );
        results1?;
        results2?;
        Ok(())
    }
}

enum BlobState<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    Loading {
        // TODO No BoxFuture
        task: BoxFuture<'a, anyhow::Result<Option<AsyncDropGuard<FsBlob<'a, B>>>>>,
    },
    Loaded {
        blob: AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>,
    },
}

impl<'a, B> Debug for BlobState<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BlobState::Loading { .. } => write!(f, "Loading"),
            BlobState::Loaded { blob } => write!(f, "Loaded({:?})", blob),
        }
    }
}
