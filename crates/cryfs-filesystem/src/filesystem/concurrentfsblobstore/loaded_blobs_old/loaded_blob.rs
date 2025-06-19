use anyhow::Context as _;
use async_trait::async_trait;
use cryfs_rustfs::{FsError, FsResult};
use futures::{
    FutureExt as _,
    future::{BoxFuture, Shared},
};
use std::fmt::Debug;
use std::sync::Arc;
use tokio::sync::OnceCell;
use tokio_condvar::Condvar;

use cryfs_blobstore::BlobStore;
use cryfs_utils::{
    async_drop::{
        AsyncDrop, AsyncDropArc, AsyncDropGuard, AsyncDropOption, AsyncDropTokioOnceCell,
    },
    with_async_drop_2,
};

use crate::filesystem::fsblobstore::FsBlob;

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
    // /// Creates a new [LoadedBlob] and immediately returns a first arc clone of the blob to be used by the calling task
    // pub fn new_loaded(
    //     blob: AsyncDropGuard<FsBlob<'a, B>>,
    // ) -> (
    //     AsyncDropGuard<Self>,
    //     AsyncDropGuard<AsyncDropArc<FsBlob<'a, B>>>,
    // ) {
    //     let blob = AsyncDropArc::new(blob);
    //     let blob_clone = AsyncDropArc::clone(&blob);
    //     let this = AsyncDropGuard::new(Self {
    //         blob: LoadedBlobImpl::Loaded { blob },
    //     });
    //     (this, blob_clone)
    // }

    /// Create a new blob in the "loading" state.
    #[must_use]
    pub fn new_loading() -> AsyncDropGuard<Self> {
        AsyncDropGuard::new(Self {
            blob: LoadedBlobImpl::LoadingOrLoaded {
                blob: AsyncDropTokioOnceCell::new(),
            },
        })
    }

    /// If the blob is in the LoadingOrLoaded state, this will return a future for the blob.
    /// Awaiting the future will wait for the blob to be fully loaded if it isn't yet.
    /// If the other task loading the blob failed for some reason, this will re-trigger loading
    /// with the given loading_fn.
    /// If the blob is in the LoadedAndWaitingForRemoval or RemovalInProgress state, this will return None.
    #[must_use]
    pub fn get_loaded_or_try_loading<'s, LFn, F, E>(
        &'s self,
        loading_fn: LFn,
    ) -> Option<
        impl Future<Output = Result<AsyncDropGuard<AsyncDropOption<AsyncDropArc<FsBlob<'a, B>>>>, E>>
        + use<'a, 's, LFn, F, B, E>,
    >
    where
        LFn: FnOnce() -> F,
        F: Future<Output = Result<AsyncDropGuard<AsyncDropOption<FsBlob<'a, B>>>, E>> + Send,
    {
        match &self.blob {
            LoadedBlobImpl::LoadingOrLoaded { blob } => {
                Some(async move { Self::_get_loaded_or_try_loading(blob, loading_fn).await })
            }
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

    #[must_use]
    async fn _get_loaded_or_try_loading<'b, LFn, F, E>(
        blob: &AsyncDropTokioOnceCell<AsyncDropOption<AsyncDropArc<FsBlob<'b, B>>>>,
        loading_fn: LFn,
    ) -> Result<AsyncDropGuard<AsyncDropOption<AsyncDropArc<FsBlob<'b, B>>>>, E>
    where
        LFn: FnOnce() -> F,
        F: Future<Output = Result<AsyncDropGuard<AsyncDropOption<FsBlob<'b, B>>>, E>> + Send,
    {
        let loaded = blob
            .get_or_try_init(async move || {
                let blob = loading_fn().await?;
                Ok(AsyncDropOption::map(blob, AsyncDropArc::new))
            })
            .await?;
        let result = Ok(AsyncDropOption::new(
            loaded.as_ref().map(AsyncDropArc::clone),
        ));
        result
    }

    pub fn can_be_pruned(&mut self) -> bool {
        // We're taking a `&mut self` reference to make sure that nobody else has a handle to the `AsyncDropTokioOnceCell`,
        // i.e. nobody is initializing it at the moment.
        match &mut self.blob {
            LoadedBlobImpl::LoadingOrLoaded { blob } => {
                match blob.get() {
                    Some(blob) => {
                        match blob.as_ref() {
                            Some(blob) => {
                                // If the strong count is 1, then there is no task holding a handle to the blob, only the entry in the map itself.
                                AsyncDropArc::strong_count(blob) == 1
                            }
                            None => {
                                panic!("Blob was loaded as None"); // TODO What should we do here?
                            }
                        }
                    }
                    _ => {
                        panic!(
                            "Blob is not loaded and nobody is loading it at the moment. This should never happen."
                        );
                    }
                }
            }
            LoadedBlobImpl::LoadedAndWaitingForRemoval { .. }
            | LoadedBlobImpl::RemovalInProgress { .. } => {
                // If the blob is being removed, then we can't remove it yet
                // The removal task will eventually remove it.
                // TODO Is this the right behavior? Or should we panic here?
                false
            }
        }
    }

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
            LoadedBlobImpl::LoadingOrLoaded { blob } => {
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
    /// Blob is loaded and some task has a handle to it, nothing special.
    LoadingOrLoaded {
        // TODO Do we need the double Arc?
        // TODO futures::Shared might be better than tokio::OnceCell since if the first initialization task gets cancelled, it keeps driving the first initialization attempt from the new task instead of starting a new one.
        //      This means if the first attempt was to create it and the second to load it, it would still complete the creation.
        blob: AsyncDropGuard<AsyncDropTokioOnceCell<AsyncDropOption<AsyncDropArc<FsBlob<'a, B>>>>>,
    },

    /// Blob is loaded and some task has a handle to it, and another task is currently waiting to remove it.
    /// "Remove" in this case means remove the blob from the underlying store, not just unload it.
    /// Any new tasks wanting to re-create the blob need to wait until removal is complete.
    LoadedAndWaitingForRemoval {
        blob: AsyncDropGuard<AsyncDropTokioOnceCell<AsyncDropOption<AsyncDropArc<FsBlob<'a, B>>>>>,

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
            LoadedBlobImpl::LoadingOrLoaded { blob } => f
                .debug_struct("LoadedBlobImpl::LoadingOrLoaded")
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
