use std::collections::HashMap;
use std::sync::Arc;

use sea_query::{Asterisk, ExprTrait, Query};
use tokio::sync::Mutex;

use crate::spec::*;
use crate::{DucklakeError, DucklakeResult, NameMapping, db};

#[derive(Clone)]
pub(crate) struct NameMappingCache {
    pool: db::Pool,
    state: Arc<Mutex<CacheState>>,
}

#[derive(Default)]
struct CacheState {
    // All mappings below this file ID have been loaded.
    loaded_until: i64,
    by_id: HashMap<i64, Arc<Vec<NameMapping>>>,
    by_mapping: HashMap<(i64, Vec<NameMapping>), i64>,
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
        ids: Vec<i64>,
        next_file_id: i64,
    ) -> DucklakeResult<HashMap<i64, Arc<Vec<NameMapping>>>> {
        let mut state = self.state.lock().await;
        let mut result = HashMap::new();
        for id in ids {
            if !state.by_id.contains_key(&id) {
                state.load(&self.pool, next_file_id).await?;
            }
            let mapping = state
                .by_id
                .get(&id)
                .ok_or(DucklakeError::EntityNotFound { id })?;
            result.insert(id, mapping.clone());
        }
        Ok(result)
    }

    pub(crate) async fn find(
        &self,
        key: &(i64, Vec<NameMapping>),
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
        mappings: HashMap<(i64, Vec<NameMapping>), i64>,
    ) {
        let mut state = self.state.lock().await;
        for (key, id) in mappings {
            state.by_id.insert(id, Arc::new(key.1.clone()));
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
        let query = Query::select()
            .column(Asterisk)
            .from(ducklake_column_mapping::Table)
            .and_where(
                ducklake_column_mapping::Column::MappingId
                    .col()
                    .gte(self.loaded_until),
            )
            .and_where(
                ducklake_column_mapping::Column::MappingId
                    .col()
                    .lt(next_file_id),
            )
            .to_owned();
        let mappings: Vec<DucklakeColumnMapping> = pool.fetch_all(&query).await?;
        let mut names_by_mapping: HashMap<_, Vec<_>> = HashMap::new();
        if !mappings.is_empty() {
            let query = Query::select()
                .column(Asterisk)
                .from(ducklake_name_mapping::Table)
                .and_where(
                    ducklake_name_mapping::Column::MappingId
                        .col()
                        .is_in(mappings.iter().map(|mapping| mapping.mapping_id)),
                )
                .to_owned();
            let names: Vec<DucklakeNameMapping> = pool.fetch_all(&query).await?;
            for name in names {
                names_by_mapping
                    .entry(name.mapping_id)
                    .or_default()
                    .push(name);
            }
        }
        for mapping in mappings {
            if mapping.r#type.as_deref() != Some("map_by_name") {
                return Err(DucklakeError::Parsing(format!(
                    "unsupported column mapping type {:?}",
                    mapping.r#type
                )));
            }
            let mut names = parse(
                names_by_mapping
                    .remove(&mapping.mapping_id)
                    .unwrap_or_default(),
            )?;
            sort_name_mapping(&mut names);
            self.by_id
                .insert(mapping.mapping_id, Arc::new(names.clone()));
            self.by_mapping
                .insert((mapping.table_id, names), mapping.mapping_id);
        }
        self.loaded_until = next_file_id;
        Ok(())
    }
}

// DuckLake compares sibling mappings by name, independent of their physical column order.
pub(crate) fn sort_name_mapping(mapping: &mut [NameMapping]) {
    mapping.sort_unstable_by(|left, right| left.source_name.cmp(&right.source_name));
    for entry in mapping {
        sort_name_mapping(&mut entry.children);
    }
}

fn parse(names: Vec<DucklakeNameMapping>) -> DucklakeResult<Vec<NameMapping>> {
    let mut by_parent: HashMap<_, Vec<_>> = HashMap::new();
    for name in names {
        by_parent.entry(name.parent_column).or_default().push(name);
    }
    parse_children(None, &mut by_parent)
}

fn parse_children(
    parent: Option<i64>,
    by_parent: &mut HashMap<Option<i64>, Vec<DucklakeNameMapping>>,
) -> DucklakeResult<Vec<NameMapping>> {
    by_parent
        .remove(&parent)
        .unwrap_or_default()
        .into_iter()
        .map(|name| {
            Ok(NameMapping {
                source_name: name.source_name.ok_or_else(|| {
                    DucklakeError::Parsing("missing name mapping source name".into())
                })?,
                target_field_id: name.target_field_id.ok_or_else(|| {
                    DucklakeError::Parsing("missing name mapping target field ID".into())
                })?,
                is_hive_partition: name.is_partition.unwrap_or(false),
                children: parse_children(Some(name.column_id), by_parent)?,
            })
        })
        .collect()
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mappings_are_loaded_incrementally_and_reused_without_queries() {
        // Arrange
        let pool = db::Pool::new("sqlite://:memory:", &Default::default())
            .await
            .unwrap();
        crate::spec::init_catalog(
            &pool,
            crate::spec::InitConfig {
                data_path: "file:///tmp/ducklake-cache-test/".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let cache = NameMappingCache::new(pool.clone());
        let mut loaded = Vec::new();
        for id in 0..2 {
            let mut tx = pool.begin().await.unwrap();
            tx.insert_entities([DucklakeColumnMapping {
                mapping_id: id,
                table_id: 0,
                r#type: Some("map_by_name".into()),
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
        let committed = (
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
            .find(&(0, loaded[0].as_ref().clone()), 4)
            .await
            .unwrap();
        let new = cache.find(&committed, 4).await.unwrap();
        let missing = cache.find(&(1, committed.1.clone()), 3).await.unwrap();

        // Assert
        assert!(Arc::ptr_eq(&mappings[&0], &loaded[0]));
        assert!(Arc::ptr_eq(&mappings[&1], &loaded[1]));
        assert_eq!(*mappings[&2], committed.1);
        assert_eq!(existing, Some(0));
        assert_eq!(new, Some(2));
        assert_eq!(missing, None);
    }
}
