use async_trait::async_trait;
use cryfs_rustfs::{FsError, FsResult};
use futures::{
    FutureExt as _,
    future::{BoxFuture, Shared},
};
use std::fmt::Debug;
use std::sync::Arc;
use tokio_condvar::Condvar;

use cryfs_blobstore::BlobStore;
use cryfs_utils::async_drop::{AsyncDrop, AsyncDropArc, AsyncDropGuard};

use crate::filesystem::{
    concurrentfsblobstore::loaded_blobs::cloneable_arc::CloneableAsyncDropArc, fsblobstore::FsBlob,
};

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
    pub fn new_loaded(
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

    pub fn new_loading(
        loading_blob: BoxFuture<'a, Result<CloneableAsyncDropArc<FsBlob<'a, B>>, Arc<FsError>>>,
    ) -> AsyncDropGuard<Self> {
        let shared = loading_blob.shared();
        AsyncDropGuard::new(Self {
            blob: LoadedBlobImpl::Loading {
                blob: loading_blob.shared(),
            },
        })
    }

    // pub fn blob_arc_clone(&self) -> Option<AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>> {
    //     match &self.blob {
    //         LoadedBlobImpl::Loaded { blob } => Some(AsyncDropArc::clone(blob)),
    //         LoadedBlobImpl::LoadedAndWaitingForRemoval { .. } => {
    //             // The blob is loaded and another task is waiting to remove it.
    //             // Let's return the blob as nonexisting
    //             None
    //         }
    //         LoadedBlobImpl::RemovalInProgress { .. } => {
    //             // The blob is being removed. Let's return it as nonexisting
    //             None
    //         }
    //     }
    // }

    // pub fn can_be_pruned(&self) -> bool {
    //     match &self.blob {
    //         LoadedBlobImpl::Loaded { blob } => {
    //             // If the strong count is 1, then there is no task holding a handle to the blob, only the entry in the map itself. We can remove it.
    //             AsyncDropArc::strong_count(blob) == 1
    //         }
    //         LoadedBlobImpl::LoadedAndWaitingForRemoval { .. }
    //         | LoadedBlobImpl::RemovalInProgress { .. } => {
    //             // If the blob is being removed, then we can't remove it yet
    //             // The removal task will eventually remove it.
    //             false
    //         }
    //     }
    // }

    // pub fn arc_try_unwrap_blob(
    //     this: AsyncDropGuard<Self>,
    // ) -> Result<AsyncDropGuard<FsBlob<'a, B>>, AsyncDropGuard<Self>> {
    //     let this = this.unsafe_into_inner_dont_drop();
    //     match this.blob {
    //         LoadedBlobImpl::Loaded { blob } => match AsyncDropArc::try_unwrap(blob) {
    //             Ok(blob) => Ok(blob),
    //             Err(blob) => Err(AsyncDropGuard::new(Self {
    //                 blob: LoadedBlobImpl::Loaded { blob },
    //             })),
    //         },
    //         LoadedBlobImpl::LoadedAndWaitingForRemoval { .. }
    //         | LoadedBlobImpl::RemovalInProgress { .. } => {
    //             panic!("This should only be called if Self::can_be_pruned() is true")
    //         }
    //     }
    // }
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
            LoadedBlobImpl::Loading { blob } => {
                // The blob is being loaded, but not yet available
                // We need to wait for the loading task to finish
                let blob = blob.await?;
                self.blob = LoadedBlobImpl::Loaded {
                    blob: AsyncDropGuard::new(blob),
                };
            }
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
        blob: Shared<BoxFuture<'a, Result<CloneableAsyncDropArc<FsBlob<'a, B>>, Arc<FsError>>>>,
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
            LoadedBlobImpl::Loading { .. } => f.debug_struct("LoadedBlobImpl::Loading").finish(),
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
