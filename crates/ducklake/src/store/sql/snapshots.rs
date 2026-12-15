use chrono::{DateTime, Utc};
use sea_query::{Alias, Asterisk, Expr, ExprTrait, Query, SelectStatement};

use super::db;
use crate::DucklakeResult;
use crate::spec::*;
use crate::store::{SchemaVersionSnapshot, SnapshotSelector};

/// Query the specification version stored in the catalog as a single (nullable) value.
fn catalog_version_query() -> SelectStatement {
    Query::select()
        .expr(ducklake_metadata::Column::Value.col().max())
        .from(ducklake_metadata::Table)
        .and_where(ducklake_metadata::Column::Key.col().eq(metadata::VERSION))
        .to_owned()
}

/// Read the specification version stored in the catalog.
pub(super) async fn catalog_version(conn: &mut db::Connection) -> DucklakeResult<String> {
    // NOTE: We do not load the full metadata here but only the version field to not rely on the
    //  current schema of the ducklake_metadata table. This allows to correctly read this field
    //  for older versions of the catalog (e.g. DuckLake v0.1).
    let (version,): (String,) = conn.fetch_one(&catalog_version_query()).await?;
    Ok(version)
}

pub(super) async fn latest(
    conn: &mut db::Connection,
    spec_version: SpecVersion,
) -> DucklakeResult<DucklakeSnapshot> {
    #[derive(sqlx::FromRow)]
    struct LatestSnapshot {
        #[sqlx(flatten)]
        snapshot: DucklakeSnapshot,
        catalog_version: String,
    }

    // Read the latest snapshot along with the catalog version. The version allows detecting
    // that the catalog was upgraded by another connection without an additional query.
    let query = Query::select()
        .column(Asterisk)
        .expr_as(
            Expr::SubQuery(
                None,
                Box::new(sea_query::SubQueryStatement::SelectStatement(
                    catalog_version_query(),
                )),
            ),
            Alias::new("catalog_version"),
        )
        .from(ducklake_snapshot::Table)
        .order_by(
            ducklake_snapshot::Column::SnapshotId,
            sea_query::Order::Desc,
        )
        .limit(1)
        .to_owned();
    let latest: LatestSnapshot = conn.fetch_one(&query).await?;
    spec_version.check_matches_catalog(&latest.catalog_version)?;
    Ok(latest.snapshot)
}

pub(super) async fn select(
    conn: &mut db::Connection,
    selector: SnapshotSelector,
) -> DucklakeResult<DucklakeSnapshot> {
    match selector {
        SnapshotSelector::Id(snapshot_id) => for_id(conn, snapshot_id).await,
        SnapshotSelector::Timestamp(timestamp) => for_timestamp(conn, timestamp).await,
    }
}

async fn for_id(conn: &mut db::Connection, snapshot_id: i64) -> DucklakeResult<DucklakeSnapshot> {
    // Read the snapshot for the given ID
    let query = Query::select()
        .column(Asterisk)
        .from(ducklake_snapshot::Table)
        .and_where(ducklake_snapshot::Column::SnapshotId.col().eq(snapshot_id))
        .to_owned();
    conn.fetch_one(&query).await
}

async fn for_timestamp(
    conn: &mut db::Connection,
    timestamp: DateTime<Utc>,
) -> DucklakeResult<DucklakeSnapshot> {
    // Read the most recent snapshot at the provided timestamp
    let query = Query::select()
        .column(Asterisk)
        .from(ducklake_snapshot::Table)
        .and_where(ducklake_snapshot::Column::SnapshotTime.col().lte(timestamp))
        .order_by(
            ducklake_snapshot::Column::SnapshotTime,
            sea_query::Order::Desc,
        )
        .limit(1)
        .to_owned();
    conn.fetch_one(&query).await
}

pub(super) async fn for_schema_version(
    pool: &db::Pool,
    schema_version: i64,
) -> DucklakeResult<SchemaVersionSnapshot> {
    // Read the latest live snapshot for the given schema version.
    let query = Query::select()
        .column(Asterisk)
        .from(ducklake_snapshot::Table)
        .and_where(
            ducklake_snapshot::Column::SchemaVersion
                .col()
                .eq(schema_version),
        )
        .order_by(
            ducklake_snapshot::Column::SnapshotId,
            sea_query::Order::Desc,
        )
        .limit(1)
        .to_owned();
    if let Some(snapshot) = pool.fetch_optional(&query).await? {
        return Ok(SchemaVersionSnapshot::Live(snapshot));
    }

    // Fall back to ducklake_schema_versions: expiring snapshots prunes ducklake_snapshot but
    // retains ducklake_schema_versions. We use the earliest begin_snapshot recorded for the
    // schema version.
    let query = Query::select()
        .column(ducklake_schema_versions::Column::BeginSnapshot)
        .from(ducklake_schema_versions::Table)
        .and_where(
            ducklake_schema_versions::Column::SchemaVersion
                .col()
                .eq(schema_version),
        )
        .order_by(
            ducklake_schema_versions::Column::BeginSnapshot,
            sea_query::Order::Asc,
        )
        .limit(1)
        .to_owned();
    let (begin_snapshot,): (i64,) = pool.fetch_one(&query).await?;
    Ok(SchemaVersionSnapshot::Expired { begin_snapshot })
}

pub(super) async fn list(pool: &db::Pool) -> DucklakeResult<Vec<DucklakeSnapshot>> {
    let query = Query::select()
        .column(Asterisk)
        .from(ducklake_snapshot::Table)
        .order_by(
            ducklake_snapshot::Column::SnapshotId,
            sea_query::Order::Desc,
        )
        .to_owned();
    pool.fetch_all(&query).await
}

pub(super) async fn changes(
    pool: &db::Pool,
    after: i64,
    until: i64,
) -> DucklakeResult<Vec<DucklakeSnapshotChanges>> {
    let query = Query::select()
        .column(Asterisk)
        .from(ducklake_snapshot_changes::Table)
        .and_where(
            ducklake_snapshot_changes::Column::SnapshotId
                .col()
                .between(after + 1, until),
        )
        .to_owned();
    pool.fetch_all(&query).await
}
