use async_trait::async_trait;
use std::fmt::Debug;

use crate::async_drop::{AsyncDrop, AsyncDropGuard};

#[derive(Debug)]
pub struct AsyncDropOption<T>
where
    T: AsyncDrop + Send + Debug,
{
    value: Option<AsyncDropGuard<T>>,
}

impl<T> AsyncDropOption<T>
where
    T: AsyncDrop + Send + Debug,
{
    pub fn new(value: Option<AsyncDropGuard<T>>) -> AsyncDropGuard<Self> {
        AsyncDropGuard::new(Self { value })
    }

    pub fn some(value: AsyncDropGuard<T>) -> AsyncDropGuard<Self> {
        AsyncDropGuard::new(Self { value: Some(value) })
    }

    pub fn none() -> AsyncDropGuard<Self> {
        AsyncDropGuard::new(Self { value: None })
    }

    pub fn map<U, F>(this: AsyncDropGuard<Self>, f: F) -> AsyncDropGuard<AsyncDropOption<U>>
    where
        F: FnOnce(AsyncDropGuard<T>) -> AsyncDropGuard<U>,
        U: AsyncDrop + Send + Debug,
    {
        match this.unsafe_into_inner_dont_drop().value {
            Some(value) => AsyncDropOption::some(f(value)),
            None => AsyncDropOption::none(),
        }
    }

    pub const fn as_ref(&self) -> Option<&AsyncDropGuard<T>> {
        match &self.value {
            Some(x) => Some(x),
            None => None,
        }
    }

    pub fn flatten(
        this: AsyncDropGuard<AsyncDropOption<AsyncDropOption<T>>>,
    ) -> AsyncDropGuard<AsyncDropOption<T>>
    where
        T: AsyncDrop + Send + Debug,
    {
        this.unsafe_into_inner_dont_drop()
            .value
            .map_or_else(|| AsyncDropOption::none(), |inner| inner)
    }
}

#[async_trait]
impl<T> AsyncDrop for AsyncDropOption<T>
where
    T: AsyncDrop + Send + Debug,
{
    type Error = T::Error;

    async fn async_drop_impl(&mut self) -> Result<(), Self::Error> {
        if let Some(mut value) = self.value.take() {
            value.async_drop().await?;
        }
        Ok(())
    }
}

// TODO Tests
