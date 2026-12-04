use std::collections::HashMap;
use std::sync::Arc;

use itertools::Itertools;
use sea_query::{Asterisk, Expr, ExprTrait, IntoColumnRef, IntoTableRef, Query, SelectStatement};
use tokio::sync::Mutex;

use crate::spec::*;
use crate::{DucklakeError, DucklakeResult, NameMapping, db};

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
    pool: db::Pool,
    state: Arc<Mutex<CacheState>>,
}

#[derive(Default)]
struct CacheState {
    // All mappings below this file ID have been loaded.
    loaded_until: i64,
    // Mappings that cannot be read only fail scans of files that reference them.
    by_id: HashMap<i64, Result<Arc<Vec<NameMapping>>, String>>,
    by_mapping: HashMap<NameMappingKey, i64>,
}

impl NameMappingCache {
    pub(super) fn new(pool: db::Pool) -> Self {
        Self {
            pool,
            state: Arc::new(Mutex::new(CacheState::default())),
        }
    }

    pub(crate) async fn get(
        &self,
        ids: impl IntoIterator<Item = i64>,
        next_file_id: i64,
    ) -> DucklakeResult<HashMap<i64, Arc<Vec<NameMapping>>>> {
        let mut ids = ids.into_iter().peekable();
        if ids.peek().is_none() {
            // Scans of tables without name mappings need not wait for the lock.
            return Ok(HashMap::new());
        }
        let mut state = self.state.lock().await;
        let mut result = HashMap::new();
        for id in ids {
            if !state.by_id.contains_key(&id) {
                state.load(&self.pool, next_file_id).await?;
            }
            let mapping = state
                .by_id
                .get(&id)
                .ok_or(DucklakeError::EntityNotFound { id })?
                .clone()
                .map_err(DucklakeError::Parsing)?;
            result.insert(id, mapping);
        }
        Ok(result)
    }

    pub(crate) async fn find(
        &self,
        key: &NameMappingKey,
        next_file_id: i64,
    ) -> DucklakeResult<Option<i64>> {
        let mut state = self.state.lock().await;
        if !state.by_mapping.contains_key(key) {
            state.load(&self.pool, next_file_id).await?;
        }
        Ok(state.by_mapping.get(key).copied())
    }

    pub(crate) async fn insert_committed(
        &self,
        previous_next_file_id: i64,
        next_file_id: i64,
        mappings: HashMap<NameMappingKey, i64>,
    ) {
        let mut state = self.state.lock().await;
        for (key, id) in mappings {
            state.by_id.insert(id, Ok(key.mapping.clone()));
            state.by_mapping.insert(key, id);
        }
        // Our commit contains no unknown mappings, but earlier external commits might.
        if state.loaded_until >= previous_next_file_id {
            state.loaded_until = std::cmp::max(state.loaded_until, next_file_id);
        }
    }
}

impl CacheState {
    async fn load(&mut self, pool: &db::Pool, next_file_id: i64) -> DucklakeResult<()> {
        if next_file_id <= self.loaded_until {
            return Ok(());
        }
        // Filter by ID range rather than ID list to stay within bind parameter limits.
        let (from, until) = (self.loaded_until, next_file_id);
        let mappings_query = mapping_id_range(
            ducklake_column_mapping::Table,
            ducklake_column_mapping::Column::MappingId,
            from,
            until,
        );
        let names_query = mapping_id_range(
            ducklake_name_mapping::Table,
            ducklake_name_mapping::Column::MappingId,
            from,
            until,
        );
        let (mappings, names): (Vec<DucklakeColumnMapping>, Vec<DucklakeNameMapping>) = tokio::try_join!(
            pool.fetch_all(&mappings_query),
            pool.fetch_all(&names_query)
        )?;
        let mut names_by_mapping = names.into_iter().into_group_map_by(|name| name.mapping_id);
        for mapping in mappings {
            let names = names_by_mapping
                .remove(&mapping.mapping_id)
                .unwrap_or_default();
            let key = if mapping.r#type.as_deref() == Some(MAP_BY_NAME) {
                parse(names).map(|names| NameMappingKey::new(mapping.table_id, names))
            } else {
                Err(format!(
                    "unsupported column mapping type {:?}",
                    mapping.r#type
                ))
            };
            if let Ok(key) = &key {
                self.by_mapping.insert(key.clone(), mapping.mapping_id);
            }
            self.by_id
                .insert(mapping.mapping_id, key.map(|key| key.mapping));
        }
        self.loaded_until = next_file_id;
        Ok(())
    }
}

fn mapping_id_range(
    table: impl IntoTableRef,
    column: impl IntoColumnRef,
    from: i64,
    until: i64,
) -> SelectStatement {
    Query::select()
        .column(Asterisk)
        .from(table)
        .and_where(Expr::col(column).between(from, until - 1))
        .to_owned()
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

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;

    #[rstest::fixture]
    async fn pool() -> db::Pool {
        crate::caches::test_pool().await
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn mappings_are_loaded_incrementally_and_reused_without_queries(
        #[future] pool: db::Pool,
    ) {
        // Arrange
        let pool = pool.await;
        let cache = NameMappingCache::new(pool.clone());
        let mut loaded = Vec::new();
        for id in 0..2 {
            let mut tx = pool.begin().await.unwrap();
            tx.insert_entities([DucklakeColumnMapping {
                mapping_id: id,
                table_id: 0,
                r#type: Some(MAP_BY_NAME.into()),
            }])
            .await
            .unwrap();
            tx.insert_entities([DucklakeNameMapping {
                mapping_id: id,
                column_id: 0,
                source_name: Some(format!("field_{id}")),
                target_field_id: Some(0),
                parent_column: None,
                is_partition: Some(false),
            }])
            .await
            .unwrap();
            tx.commit().await.unwrap();
            loaded.push(cache.get(vec![id], id + 1).await.unwrap()[&id].clone());
        }
        let committed = NameMappingKey::new(
            0,
            vec![NameMapping {
                source_name: "committed".into(),
                target_field_id: 0,
                is_hive_partition: false,
                children: Vec::new(),
            }],
        );

        // Act
        cache
            .insert_committed(2, 3, HashMap::from([(committed.clone(), 2)]))
            .await;
        pool.close().await;
        let mappings = cache.get(vec![0, 1, 2], 4).await.unwrap();
        let existing = cache
            .find(&NameMappingKey::new(0, loaded[0].to_vec()), 4)
            .await
            .unwrap();
        let new = cache.find(&committed, 4).await.unwrap();
        let missing = cache
            .find(&NameMappingKey::new(1, committed.mapping.to_vec()), 3)
            .await
            .unwrap();

        // Assert
        assert!(Arc::ptr_eq(&mappings[&0], &loaded[0]));
        assert!(Arc::ptr_eq(&mappings[&1], &loaded[1]));
        assert_eq!(mappings[&2], committed.mapping);
        assert_eq!(existing, Some(0));
        assert_eq!(new, Some(2));
        assert_eq!(missing, None);
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn unsupported_mappings_only_fail_files_referencing_them(#[future] pool: db::Pool) {
        // Arrange
        let pool = pool.await;
        let mut tx = pool.begin().await.unwrap();
        tx.insert_entities([
            DucklakeColumnMapping {
                mapping_id: 0,
                table_id: 0,
                r#type: Some("unknown".into()),
            },
            DucklakeColumnMapping {
                mapping_id: 1,
                table_id: 1,
                r#type: Some(MAP_BY_NAME.into()),
            },
        ])
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let cache = NameMappingCache::new(pool.clone());

        // Act
        let unsupported = cache.get(vec![0], 2).await;
        let supported = cache.get(vec![1], 2).await;
        let found = cache.find(&NameMappingKey::new(1, Vec::new()), 2).await;

        // Assert
        assert!(unsupported.is_err_and(|e| e.to_string().contains("unsupported")));
        assert!(supported.unwrap()[&1].is_empty());
        assert_eq!(found.unwrap(), Some(1));
    }
}
