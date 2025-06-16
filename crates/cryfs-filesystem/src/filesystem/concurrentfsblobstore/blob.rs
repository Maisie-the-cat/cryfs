use anyhow::Result;
use std::fmt::Debug;
use std::ops::Deref;

use async_trait::async_trait;
use cryfs_blobstore::BlobStore;
use cryfs_utils::async_drop::{AsyncDrop, AsyncDropArc, AsyncDropGuard};

use super::ConcurrentFsBlobStore;
use crate::filesystem::fsblobstore::FsBlob;

#[derive(Debug)]
pub struct ConcurrentFsBlob<'a, 's, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
    's: 'a,
{
    blob: AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>,
    store: &'s ConcurrentFsBlobStore<'a, B>,
}

impl<'a, 's, B> ConcurrentFsBlob<'a, 's, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
    's: 'a,
{
    pub fn new(
        blob: AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>,
        store: &'s ConcurrentFsBlobStore<'a, B>,
    ) -> AsyncDropGuard<Self> {
        AsyncDropGuard::new(Self { blob, store })
    }
}

impl<'a, 's, B> Deref for ConcurrentFsBlob<'a, 's, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
    's: 'a,
{
    type Target = FsBlob<'a, B>;

    fn deref(&self) -> &Self::Target {
        &self.blob
    }
}

#[async_trait]
impl<'a, 's, B> AsyncDrop for ConcurrentFsBlob<'a, 's, B>
where
    B: BlobStore + AsyncDrop<Error = anyhow::Error> + Debug + Send + Sync + 'static,
    for<'b> <B as BlobStore>::ConcreteBlob<'b>: Send,
    's: 'a,
{
    type Error = anyhow::Error;
    async fn async_drop_impl(&mut self) -> Result<()> {
        todo!()
        // self.store
        //     .unload(std::mem::replace(
        //         &mut self.blob,
        //         AsyncDropGuard::new_invalid(),
        //     ))
        //     .await?;
        // Ok(())
    }
}
