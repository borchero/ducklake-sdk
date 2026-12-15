use crate::DucklakeResult;
use crate::store::sql::db;

pub(super) async fn upgrade(_tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    Ok(())
}
