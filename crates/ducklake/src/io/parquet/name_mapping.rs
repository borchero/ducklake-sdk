use std::collections::HashMap;

use arrow_schema::{DataType as ArrowType, Field, Fields, Schema};

use crate::{
    Column,
    DataFileStatistics,
    DataType,
    DucklakeError,
    DucklakeResult,
    FileColumnStats,
    NameMapping,
    io,
};

/// The table's field IDs of the leaf columns of the file, in the order of the columns.
type FieldIds = Vec<i64>;

/// Map the columns of a file without field IDs to the table's `columns` by name, re-keying its
/// `statistics` from the indices of the leaf columns of its `schema` (see
/// [`super::read_file_statistics`]) to the table's field IDs. Arrow already handles the different
/// physical Parquet list/map layouts.
///
/// Like DuckLake, this rejects files that the table cannot be read from: columns that are unknown
/// to the table, that match the same table column, or whose type is incompatible, as well as
/// files that lack a required column.
///
/// Top-level columns that name one of the `hive_partitions` of the file's path are mapped to that
/// partition, whether or not the file contains the column.
pub(crate) fn map_statistics_by_name(
    statistics: &mut DataFileStatistics,
    schema: &Schema,
    columns: &[&Column],
    hive_partitions: &HashMap<&str, &str>,
) -> DucklakeResult<Vec<NameMapping>> {
    let (mapping, field_ids) = map_by_name(schema, columns, hive_partitions)?;
    statistics.column_stats = std::mem::take(&mut statistics.column_stats)
        .into_iter()
        .map(|(index, stats)| (field_ids[index as usize], stats))
        .collect();

    // Columns that are read from Hive partitions are constant, even if they exist in the file
    for entry in mapping.iter().filter(|entry| entry.is_hive_partition) {
        let column = columns
            .iter()
            .find(|column| column.field_id == Some(entry.target_field_id))
            .unwrap();
        let value =
            io::hive::parse_value(hive_partitions[entry.source_name.as_str()], &column.dtype)
                .map_err(|err| {
                    DucklakeError::InvalidChanges(format!(
                        "column '{}' cannot be read from the Hive partition of the file: {err}",
                        column.name
                    ))
                })?;
        let stats = FileColumnStats {
            size_bytes: None,
            null_count: Some(if value.is_none() {
                statistics.num_rows
            } else {
                0
            }),
            min_value: value.clone(),
            max_value: value,
            contains_nan: None,
        };
        statistics.column_stats.insert(entry.target_field_id, stats);
    }
    Ok(mapping)
}

fn map_by_name(
    schema: &Schema,
    columns: &[&Column],
    hive_partitions: &HashMap<&str, &str>,
) -> DucklakeResult<(Vec<NameMapping>, FieldIds)> {
    let mut field_ids = Vec::new();
    let mapping = map_fields(schema.fields(), columns, hive_partitions, &mut field_ids)?;
    Ok((mapping, field_ids))
}

fn map_fields(
    fields: &Fields,
    columns: &[&Column],
    hive_partitions: &HashMap<&str, &str>,
    field_ids: &mut FieldIds,
) -> DucklakeResult<Vec<NameMapping>> {
    let hive_entry = |key: &str, column: &Column| NameMapping {
        source_name: key.into(),
        target_field_id: column.field_id.unwrap(),
        is_hive_partition: true,
        children: Vec::new(),
    };
    let mut mapping = Vec::with_capacity(fields.len());
    let mut unmapped = columns.to_vec();
    for field in fields {
        let matches = |column: &&Column| column.name.eq_ignore_ascii_case(field.name());
        let Some(index) = unmapped.iter().position(matches) else {
            let reason = if columns.iter().any(matches) {
                "matches the same table column as another column of the file"
            } else {
                "does not exist in the table"
            };
            return Err(DucklakeError::InvalidChanges(format!(
                "column '{}' from the file {reason}",
                field.name()
            )));
        };
        let column = unmapped.swap_remove(index);
        let mut entry = map_field(field, column, field_ids)?;
        // Like in DuckLake, a Hive partition takes precedence over the file's column.
        if hive_partitions.contains_key(field.name().as_str()) {
            entry = hive_entry(field.name(), column);
        }
        mapping.push(entry);
    }
    unmapped.retain(|column| {
        let is_hive_partition = hive_partitions.contains_key(column.name.as_str());
        if is_hive_partition {
            mapping.push(hive_entry(&column.name, column));
        }
        !is_hive_partition
    });
    // Any other columns that are missing from the file are read as their initial default, i.e.
    // as null without one.
    if let Some(column) = unmapped
        .iter()
        .find(|column| !column.nullable && column.initial_default.is_none())
    {
        return Err(DucklakeError::InvalidChanges(format!(
            "column '{}' is not nullable and has no default but is missing from the file",
            column.name
        )));
    }
    Ok(mapping)
}

fn map_field(
    field: &Field,
    column: &Column,
    field_ids: &mut FieldIds,
) -> DucklakeResult<NameMapping> {
    let field_id = column.field_id.unwrap();
    let children = match (field.data_type(), &column.dtype) {
        (ArrowType::Struct(fields), DataType::Struct(columns)) => {
            // NOTE: Hive partitions only name top-level columns.
            let columns = columns.iter().collect::<Vec<_>>();
            map_fields(fields, &columns, &HashMap::new(), field_ids)?
        }
        (ArrowType::List(inner) | ArrowType::LargeList(inner), DataType::List(column)) => {
            let mut entry = map_field(inner, column, field_ids)?;
            // DuckDB's Parquet reader uses `list` for the logical element.
            entry.source_name = "list".into();
            vec![entry]
        }
        (ArrowType::Map(entries, _), DataType::Map(key, value)) => {
            let ArrowType::Struct(fields) = entries.data_type() else {
                unreachable!()
            };
            map_fields(fields, &[key, value], &HashMap::new(), field_ids)?
        }
        (_, target) => {
            // A dictionary is read just like its values.
            let source = match field.data_type() {
                ArrowType::Dictionary(_, values) => {
                    Column::try_from(&field.clone().with_data_type(values.as_ref().clone()))
                }
                _ => Column::try_from(field),
            }?
            .dtype;
            if !source.can_read_as(target) {
                return Err(DucklakeError::InvalidChanges(format!(
                    "column '{}' from the file has type {source} but the table expects {target}",
                    field.name()
                )));
            }
            // NOTE: Fields are visited in the order of the leaf columns.
            field_ids.push(field_id);
            Vec::new()
        }
    };
    Ok(NameMapping {
        source_name: field.name().clone(),
        target_field_id: field_id,
        is_hive_partition: false,
        children,
    })
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn columns() -> Vec<Column> {
        vec![
            Column::new("id".into(), DataType::Int64).field_id(Some(1)),
            Column::new("value".into(), DataType::Varchar).field_id(Some(2)),
            Column::new("required".into(), DataType::Float64)
                .nullable(false)
                .field_id(Some(3)),
        ]
    }

    #[rstest]
    #[case::unknown_column(&[("required", ArrowType::Float64), ("other", ArrowType::Int64)], "does not exist")]
    #[case::duplicate_column(
        &[("required", ArrowType::Float64), ("id", ArrowType::Int64), ("ID", ArrowType::Int64)],
        "matches the same table column"
    )]
    #[case::incompatible_type(&[("required", ArrowType::Float64), ("id", ArrowType::Utf8)], "has type")]
    #[case::missing_required_column(&[("id", ArrowType::Int64)], "missing from the file")]
    fn test_map_by_name_rejects_incompatible_files(
        #[case] fields: &[(&str, ArrowType)],
        #[case] message: &str,
    ) {
        // Arrange
        let columns = columns();
        let schema = Schema::new(
            fields
                .iter()
                .map(|(name, dtype)| Field::new(*name, dtype.clone(), true))
                .collect::<Vec<_>>(),
        );

        // Act
        let result = map_by_name(
            &schema,
            &columns.iter().collect::<Vec<_>>(),
            &HashMap::new(),
        );

        // Assert
        assert!(result.is_err_and(|err| err.to_string().contains(message)));
    }
}
