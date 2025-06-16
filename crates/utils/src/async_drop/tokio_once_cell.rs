use async_trait::async_trait;
use std::fmt::Debug;

use crate::async_drop::{AsyncDrop, AsyncDropGuard, AsyncDropOption};

#[derive(Debug)]
pub struct AsyncDropTokioOnceCell<T>
where
    T: AsyncDrop + Send + Debug,
{
    cell: tokio::sync::OnceCell<AsyncDropGuard<T>>,
}

impl<T> AsyncDropTokioOnceCell<T>
where
    T: AsyncDrop + Send + Debug,
{
    pub fn new() -> AsyncDropGuard<Self> {
        AsyncDropGuard::new(Self {
            cell: tokio::sync::OnceCell::new(),
        })
    }

    pub async fn get_or_try_init<E, F, Fut>(&self, f: F) -> Result<&AsyncDropGuard<T>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<AsyncDropGuard<T>, E>>,
    {
        self.cell.get_or_try_init(f).await
    }

    pub fn get(&self) -> Option<&AsyncDropGuard<T>> {
        self.cell.get()
    }

    pub fn into_inner(this: AsyncDropGuard<Self>) -> AsyncDropGuard<AsyncDropOption<T>> {
        AsyncDropOption::new(this.unsafe_into_inner_dont_drop().cell.into_inner())
    }
}

#[async_trait]
impl<T> AsyncDrop for AsyncDropTokioOnceCell<T>
where
    T: AsyncDrop + Send + Debug,
{
    type Error = T::Error;

    async fn async_drop_impl(&mut self) -> Result<(), Self::Error> {
        if let Some(value) = self.cell.get_mut() {
            value.async_drop().await?;
        }
        Ok(())
    }
}

// TODO Tests
