use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use itertools::Itertools;

use crate::spec::*;
use crate::store::{CatalogStore, ColumnMappings};
use crate::{DucklakeError, DucklakeResult, NameMapping};

/// A table's name mapping, compared by content.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct NameMappingKey {
    table_id: i64,
    mapping: Arc<Vec<NameMapping>>,
}

impl NameMappingKey {
    pub(crate) fn new(table_id: i64, mut mapping: Vec<NameMapping>) -> Self {
        sort(&mut mapping);
        Self {
            table_id,
            mapping: Arc::new(mapping),
        }
    }
}

#[derive(Clone)]
pub(crate) struct NameMappingCache {
    store: Arc<dyn CatalogStore>,
    state: Arc<RwLock<CacheState>>,
}

#[derive(Default)]
struct CacheState {
    // All mappings below this file ID have been loaded.
    loaded_until: i64,
    by_id: HashMap<i64, Arc<Vec<NameMapping>>>,
    by_mapping: HashMap<NameMappingKey, i64>,
}

impl NameMappingCache {
    pub(super) fn new(store: Arc<dyn CatalogStore>) -> Self {
        Self {
            store,
            state: Arc::new(RwLock::new(CacheState::default())),
        }
    }

    pub(crate) async fn get(
        &self,
        ids: impl IntoIterator<Item = i64>,
        next_file_id: i64,
    ) -> DucklakeResult<HashMap<i64, Arc<Vec<NameMapping>>>> {
        let ids = ids.into_iter().collect_vec();
        let is_cached = {
            let state = self.state.read().unwrap();
            ids.iter().all(|id| state.by_id.contains_key(id))
        };
        if !is_cached {
            self.load(next_file_id).await?;
        }
        let state = self.state.read().unwrap();
        ids.into_iter()
            .map(|id| {
                let mapping = state
                    .by_id
                    .get(&id)
                    .ok_or(DucklakeError::EntityNotFound { id })?;
                Ok((id, mapping.clone()))
            })
            .collect()
    }

    pub(crate) async fn find(
        &self,
        key: &NameMappingKey,
        next_file_id: i64,
    ) -> DucklakeResult<Option<i64>> {
        let is_cached = self.state.read().unwrap().by_mapping.contains_key(key);
        if !is_cached {
            self.load(next_file_id).await?;
        }
        Ok(self.state.read().unwrap().by_mapping.get(key).copied())
    }

    /// Load all mappings below `next_file_id` that have not been loaded yet.
    async fn load(&self, next_file_id: i64) -> DucklakeResult<()> {
        // NOTE: The lock is not held while querying, i.e. concurrent loads may query the same
        //  mappings.
        let loaded_until = self.state.read().unwrap().loaded_until;
        if next_file_id <= loaded_until {
            return Ok(());
        }
        let ColumnMappings { mappings, names } = self
            .store
            .column_mappings(loaded_until..next_file_id)
            .await?;

        let mut loaded: HashMap<_, _> = mappings
            .into_iter()
            .map(|mapping| {
                (
                    mapping.mapping_id,
                    (mapping.table_id, mapping.r#type, Vec::new()),
                )
            })
            .collect();
        for name in names {
            if let Some((_, _, names)) = loaded.get_mut(&name.mapping_id) {
                names.push(name);
            }
        }
        let loaded = loaded
            .into_iter()
            .map(|(mapping_id, (table_id, r#type, names))| {
                if r#type.as_deref() != Some(MAP_BY_NAME) {
                    return Err(DucklakeError::Parsing(format!(
                        "unsupported column mapping type {type:?}"
                    )));
                }
                let names = parse(names).map_err(DucklakeError::Parsing)?;
                Ok((mapping_id, NameMappingKey::new(table_id, names)))
            })
            .collect::<DucklakeResult<Vec<_>>>()?;

        let mut state = self.state.write().unwrap();
        for (mapping_id, key) in loaded {
            state.by_id.insert(mapping_id, key.mapping.clone());
            state.by_mapping.insert(key, mapping_id);
        }
        state.loaded_until = std::cmp::max(state.loaded_until, next_file_id);
        Ok(())
    }
}

// DuckLake compares sibling mappings by name, independent of their physical column order.
fn sort(mapping: &mut [NameMapping]) {
    mapping.sort_unstable_by(|left, right| left.source_name.cmp(&right.source_name));
    for entry in mapping {
        sort(&mut entry.children);
    }
}

fn parse(names: Vec<DucklakeNameMapping>) -> Result<Vec<NameMapping>, String> {
    let mut by_parent = names
        .into_iter()
        .into_group_map_by(|name| name.parent_column);
    parse_children(None, &mut by_parent)
}

fn parse_children(
    parent: Option<i64>,
    by_parent: &mut HashMap<Option<i64>, Vec<DucklakeNameMapping>>,
) -> Result<Vec<NameMapping>, String> {
    by_parent
        .remove(&parent)
        .unwrap_or_default()
        .into_iter()
        .map(|name| {
            Ok(NameMapping {
                source_name: name.source_name.ok_or("missing name mapping source name")?,
                target_field_id: name
                    .target_field_id
                    .ok_or("missing name mapping target field ID")?,
                is_hive_partition: name.is_partition.unwrap_or(false),
                children: parse_children(Some(name.column_id), by_parent)?,
            })
        })
        .collect()
}
