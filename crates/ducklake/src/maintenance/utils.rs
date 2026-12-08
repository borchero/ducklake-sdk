use sea_query::{ColumnDef, Condition, Expr, ExprTrait, Query, Table};

use crate::db::sea_query_ext::EntityColumn;
use crate::spec::{SpecVersion, ducklake_schema};
use crate::{DucklakeError, DucklakeResult, db};

/// Ensure that the catalog does not contain any nested schemas.
///
/// Nested schemas (introduced in DuckLake v1.1) are not supported yet and hidden from the catalog.
/// Maintenance operations which resolve the paths of files cannot correctly resolve the paths of
/// files belonging to tables in nested schemas and must therefore not run.
pub(super) async fn ensure_no_nested_schemas(
    pool: &db::Pool,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    if spec_version < ducklake_schema::Column::ParentSchemaId.since() {
        return Ok(());
    }
    let query = Query::select()
        .column(ducklake_schema::Column::SchemaId)
        .from(ducklake_schema::Table)
        .and_where(ducklake_schema::Column::ParentSchemaId.col().is_not_null())
        .limit(1)
        .to_owned();
    let nested_schema: Option<(i64,)> = pool.fetch_optional(&query).await?;
    match nested_schema {
        Some(_) => Err(DucklakeError::NestedSchemasUnsupported),
        None => Ok(()),
    }
}

/// Handle to a table that can be used for `IS IN` queries targeting IDs.
///
/// This is useful as `IS IN` with a list of values might run into limitations wrt. the parameter
/// count when the number of values exceeds the dialect's maximum number of parameters.
pub(super) struct LookupTableHandle {
    name: String,
}

impl LookupTableHandle {
    pub(super) async fn new(
        tx: &mut db::Transaction<'_>,
        name: &str,
        ids: &[i64],
    ) -> DucklakeResult<Self> {
        // Create the table
        let query = Table::create()
            .table(name.to_string())
            .col(ColumnDef::new_with_type(
                "id",
                tx.dialect().column_type_i64(),
            ))
            .take();
        tx.execute(&query).await?;

        // Insert the IDs
        let rows = ids.iter().map(|id| vec![(*id).into()]).collect();
        tx.insert_rows(name, &["id"], rows).await?;

        // Return the handle
        Ok(Self {
            name: name.to_string(),
        })
    }

    pub(super) fn condition_is_in(&self, expr: Expr) -> Condition {
        expr.in_subquery(Query::select().column("id").from(self.name.clone()).take())
            .into()
    }

    pub(super) async fn drop(self, tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
        let query = Table::drop().table(self.name).take();
        tx.execute(&query).await?;
        Ok(())
    }
}
