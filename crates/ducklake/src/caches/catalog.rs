use std::sync::Arc;

use crate::catalog::Catalog;
use crate::primitives::{AsyncLazy, WeakCache};
use crate::store::CatalogStore;

pub(super) type LazyCatalog = AsyncLazy<Arc<Catalog>>;

#[derive(Clone)]
pub(super) struct CatalogCache {
    store: Arc<dyn CatalogStore>,
    /// Mapping from `schema_version` to the catalog for that version of the schema.
    catalogs: Arc<WeakCache<i64, LazyCatalog>>,
}

impl CatalogCache {
    pub(super) fn new(store: Arc<dyn CatalogStore>) -> Self {
        Self {
            store,
            catalogs: Arc::new(WeakCache::new()),
        }
    }

    pub(super) fn get(&self, snapshot_id: i64, schema_version: i64) -> Arc<LazyCatalog> {
        self.catalogs.get_or_insert_with(schema_version, || {
            let store = self.store.clone();
            AsyncLazy::new(move |_| {
                let store = store.clone();
                async move {
                    Catalog::load(store.as_ref(), snapshot_id)
                        .await
                        .map(Arc::new)
                }
            })
        })
    }
}
