use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Mutex;

use cryfs_blobstore::{BlobId, BlobStore};
use cryfs_rustfs::FsResult;
use cryfs_utils::async_drop::{AsyncDrop, AsyncDropGuard};
use futures::future::BoxFuture;

use crate::filesystem::fsblobstore::FsBlob;

mod cloneable_arc;

mod loaded_blob;
use loaded_blob::LoadedBlob;

pub struct LoadedBlobs<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    loaded_blobs: Mutex<HashMap<BlobId, loaded_blob::LoadedBlob<'a, B>>>,
}

impl<'a, B> LoadedBlobs<'a, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
{
    pub fn new() -> Self {
        Self {
            loaded_blobs: Mutex::new(HashMap::new()),
        }
    }

    pub fn insert_loaded(&self, blob: AsyncDropGuard<FsBlob<'a, B>>) {
        self.loaded_blobs
            .lock()
            .unwrap()
            .insert(blob.blob_id(), LoadedBlob::new_loaded(blob));
    }

    pub fn insert_loading(
        &self,
        blob_id: BlobId,
        loading_blob: BoxFuture<'a, FsResult<AsyncDropGuard<FsBlob<'a, B>>>>,
    ) {
        self.loaded_blobs
            .lock()
            .unwrap()
            .insert(blob_id, LoadedBlob::new_loading(loading_blob));
    }
}
