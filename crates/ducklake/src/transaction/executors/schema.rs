use crate::catalog::SchemaRef;
use crate::spec::*;
use crate::transaction::{CommitState, TransactionChanges};
use crate::{DucklakeResult, db, io};

pub(crate) fn create_schema<'a>(
    changes: &mut TransactionChanges,
    state: &mut CommitState<'a>,
    schema_ref: &SchemaRef,
    parent_ref: Option<&SchemaRef>,
    name: &str,
    uuid: db::UuidText,
    path: &io::DucklakePath,
) -> DucklakeResult<()> {
    let schema_id = state.schema_id(*schema_ref);
    let parent_schema_id = parent_ref.map(|parent_ref| state.schema_id(*parent_ref));

    // Create the schema
    let schema = DucklakeSchema {
        schema_id,
        begin_snapshot: state.snapshot_id(),
        end_snapshot: None,
        schema_uuid: Some(uuid),
        schema_name: name.to_owned(),
        path: path.to_string(),
        path_is_relative: path.is_relative(),
        parent_schema_id,
    };
    changes.new_schemas.push(schema);

    Ok(())
}

pub(crate) fn delete_schema<'a>(
    changes: &mut TransactionChanges,
    state: &mut CommitState<'a>,
    schema_ref: &SchemaRef,
) -> DucklakeResult<()> {
    let schema_id = state.schema_id(*schema_ref);

    changes.dropped_schemas.insert(schema_id);

    Ok(())
}
