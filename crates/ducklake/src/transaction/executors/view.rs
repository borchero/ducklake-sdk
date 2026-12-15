use std::collections::HashMap;

use crate::catalog::{SchemaRef, ViewRef};
use crate::spec::*;
use crate::transaction::transaction_changes::TagChange;
use crate::transaction::{CommitState, TransactionChanges};
use crate::{DucklakeResult, db};

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_view<'a>(
    changes: &mut TransactionChanges,
    state: &mut CommitState<'a>,
    schema_ref: &SchemaRef,
    view_ref: &ViewRef,
    name: &crate::QualifiedName,
    sql: &str,
    dialect: &str,
    column_aliases: &Option<Vec<String>>,
    tags: &crate::Tags,
    column_tags: &HashMap<String, crate::Tags>,
) -> DucklakeResult<()> {
    let view_id = state.view_id(*view_ref);

    // 1/3) Create the view
    let view = DucklakeView {
        view_id,
        view_uuid: Some(db::UuidText::now_v7()),
        begin_snapshot: state.snapshot_id(),
        end_snapshot: None,
        schema_id: state.schema_id(*schema_ref),
        view_name: name.name().to_string(),
        dialect: dialect.to_string(),
        sql: sql.to_string(),
        column_aliases: Some(crate::utils::format_identifier_list(
            column_aliases.as_deref().unwrap_or_default(),
        )),
    };
    changes.new_views.push(view);

    // 2/3) Optionally add tags to the view
    if !tags.is_empty() {
        let snapshot_id = state.snapshot_id();
        let ducklake_tags = tags.iter().map(|(key, value)| DucklakeTag {
            object_id: view_id,
            begin_snapshot: snapshot_id,
            end_snapshot: None,
            key: key.to_owned(),
            value: value.to_owned(),
        });
        changes.new_tags.extend(ducklake_tags);
    }

    // 3/3) Optionally add tags to the view's columns
    let snapshot_id = state.snapshot_id();
    let ducklake_column_tags = column_tags.iter().flat_map(|(column, tags)| {
        tags.iter().map(move |(key, value)| DucklakeViewColumnTag {
            view_id,
            column_name: column.to_owned(),
            begin_snapshot: snapshot_id,
            end_snapshot: None,
            key: key.to_owned(),
            value: value.to_owned(),
        })
    });
    changes.new_view_column_tags.extend(ducklake_column_tags);

    Ok(())
}

pub(crate) fn delete_view<'a>(
    changes: &mut TransactionChanges,
    state: &mut CommitState<'a>,
    view_ref: &ViewRef,
) -> DucklakeResult<()> {
    let view_id = state.view_id(*view_ref);

    changes.dropped_views.insert(view_id);

    Ok(())
}

pub(crate) fn add_view_column_tag<'a>(
    changes: &mut TransactionChanges,
    state: &mut CommitState<'a>,
    view_ref: &ViewRef,
    column: &str,
    tag: &crate::Tag,
) -> DucklakeResult<()> {
    let view_id = state.view_id(*view_ref);
    changes
        .view_column_tags
        .entry((view_id, column.to_owned()))
        .or_default()
        .push(TagChange::set(tag));
    Ok(())
}

pub(crate) fn remove_view_column_tag<'a>(
    changes: &mut TransactionChanges,
    state: &mut CommitState<'a>,
    view_ref: &ViewRef,
    column: &str,
    key: &str,
) -> DucklakeResult<()> {
    let view_id = state.view_id(*view_ref);
    changes
        .view_column_tags
        .entry((view_id, column.to_owned()))
        .or_default()
        .push(TagChange::unset(key));
    Ok(())
}
