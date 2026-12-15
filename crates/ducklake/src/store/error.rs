use std::error::Error;

/// An error raised by the store which holds the catalog of a DuckLake, e.g. the catalog database.
///
/// The error is opaque as its cause depends on the kind of store that the DuckLake is connected
/// to.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct CatalogStoreError(Box<dyn Error + Send + Sync + 'static>);

impl CatalogStoreError {
    pub(crate) fn new(error: impl Into<Box<dyn Error + Send + Sync + 'static>>) -> Self {
        Self(error.into())
    }

    /// The cause of the error if it has the provided type.
    pub(crate) fn downcast_ref<E: Error + 'static>(&self) -> Option<&E> {
        self.0.downcast_ref()
    }
}
