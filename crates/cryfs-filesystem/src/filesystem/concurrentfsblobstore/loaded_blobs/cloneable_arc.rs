use std::fmt::Debug;

use cryfs_utils::async_drop::{AsyncDrop, AsyncDropArc, AsyncDropGuard};

/// Wrapper aorund [AsyncDropArc] that implements [Clone] for it.
/// We don't want to implement [Clone] for [AsyncDropArc] directly, because the [AsyncDropArc::clone] API is more explicit.
#[derive(Debug)]
pub struct CloneableAsyncDropArc<T>(AsyncDropGuard<AsyncDropArc<T>>)
where
    T: AsyncDrop + Debug + Send + Sync;

impl<T> Clone for CloneableAsyncDropArc<T>
where
    T: AsyncDrop + Debug + Send + Sync,
{
    fn clone(&self) -> Self {
        Self(AsyncDropArc::clone(&self.0))
    }
}
