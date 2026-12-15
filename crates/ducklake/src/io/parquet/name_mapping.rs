use std::collections::HashMap;

use arrow_schema::{DataType as ArrowType, Field, Fields, Schema};

use crate::{
    Bound,
    Column,
    DataFileStatistics,
    DataType,
    DucklakeError,
    DucklakeResult,
    FileColumnStats,
    NameMapping,
    io,
};

/// Map the columns of a file without field IDs to the table's `columns` by name, re-keying its
/// `statistics` from the indices of the leaf columns of its `schema` (see
/// [`super::read_file_statistics`]) to the table's field IDs. Arrow already handles the different
/// physical Parquet list/map layouts.
///
/// Top-level columns that name one of the `hive_partitions` of the file's path are mapped to that
/// partition, whether or not the file contains the column.
pub(crate) fn map_statistics_by_name(
    statistics: &mut DataFileStatistics,
    schema: &Schema,
    columns: &[&Column],
    hive_partitions: &HashMap<&str, &str>,
) -> DucklakeResult<Vec<NameMapping>> {
    // The table's field IDs of the leaf columns of the file, in the order of the columns
    let mut leaves = Leaves::default();
    let mapping = map_fields(
        schema.fields(),
        columns,
        hive_partitions,
        false,
        &mut leaves,
    )?;
    statistics.column_stats = std::mem::take(&mut statistics.column_stats)
        .into_iter()
        .map(|(index, stats)| (leaves.field_ids[index as usize], stats))
        .collect();

    // Like in DuckLake, the leaf columns of columns that are missing from the file are recorded
    // as null unless they are read as an initial default whose statistics are unknown. Columns
    // within list or map elements do not have one value per row, so their null count is unknown.
    for (column, repeated) in leaves.missing {
        let reads_null = column.initial_default.is_none() && !repeated;
        let stats = FileColumnStats {
            size_bytes: Some(0),
            value_count: reads_null.then_some(0),
            null_count: reads_null.then_some(statistics.num_rows),
            min: None,
            max: None,
            contains_nan: None,
        };
        for leaf in column.walk().filter(|c| !c.dtype.is_nested()) {
            statistics
                .column_stats
                .insert(leaf.field_id.unwrap(), stats.clone());
        }
    }

    // Columns that are read from Hive partitions are constant, even if they exist in the file
    for entry in mapping.iter().filter(|entry| entry.is_hive_partition) {
        let column = columns
            .iter()
            .find(|column| column.field_id == Some(entry.target_field_id))
            .unwrap();
        let value =
            io::hive::parse_value(hive_partitions[entry.source_name.as_str()], &column.dtype)?;
        let null_count = if value.is_none() {
            statistics.num_rows
        } else {
            0
        };
        let stats = FileColumnStats {
            size_bytes: None,
            value_count: Some(statistics.num_rows - null_count),
            null_count: Some(null_count),
            min: value.clone().map(Bound::exact),
            max: value.map(Bound::exact),
            contains_nan: None,
        };
        statistics.column_stats.insert(entry.target_field_id, stats);
    }
    Ok(mapping)
}

/// The leaf columns of the table encountered while mapping the fields of a file.
#[derive(Default)]
struct Leaves<'a> {
    /// The table's field IDs of the leaf columns of the file, in the order of the columns.
    field_ids: Vec<i64>,
    /// The columns that are missing from the file along with whether they are repeated, i.e.
    /// within the element of a list or map.
    missing: Vec<(&'a Column, bool)>,
}

/// Map the `fields` of a file to the table's `columns`, collecting the encountered `leaves`.
/// Columns are `repeated` if they are within the element of a list or map.
fn map_fields<'a>(
    fields: &Fields,
    columns: &[&'a Column],
    hive_partitions: &HashMap<&str, &str>,
    repeated: bool,
    leaves: &mut Leaves<'a>,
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
        // NOTE: Like in DuckLake, a table column is matched by a single column of the file.
        let Some(index) = unmapped.iter().position(matches) else {
            return Err(DucklakeError::InvalidChanges(format!(
                "column '{}' from the file does not exist in the table",
                field.name()
            )));
        };
        let column = unmapped.swap_remove(index);
        let mut entry = map_field(field, column, repeated, leaves)?;
        // Like in DuckLake, a Hive partition takes precedence over the file's column.
        if hive_partitions.contains_key(field.name().as_str()) {
            entry = hive_entry(field.name(), column);
        }
        mapping.push(entry);
    }
    // Columns that are missing from the file are read from a Hive partition or else as their
    // initial default, i.e. as null without one.
    for column in unmapped {
        if hive_partitions.contains_key(column.name.as_str()) {
            mapping.push(hive_entry(&column.name, column));
        } else if !column.nullable && column.initial_default.is_none() {
            return Err(DucklakeError::InvalidChanges(format!(
                "column '{}' is not nullable and has no default but is missing from the file",
                column.name
            )));
        } else {
            leaves.missing.push((column, repeated));
        }
    }
    Ok(mapping)
}

fn map_field<'a>(
    field: &Field,
    column: &'a Column,
    repeated: bool,
    leaves: &mut Leaves<'a>,
) -> DucklakeResult<NameMapping> {
    let field_id = column.field_id.unwrap();
    let children = match (field.data_type(), &column.dtype) {
        (ArrowType::Struct(fields), DataType::Struct(columns)) => {
            // NOTE: Hive partitions only name top-level columns.
            let columns = columns.iter().collect::<Vec<_>>();
            map_fields(fields, &columns, &HashMap::new(), repeated, leaves)?
        }
        (ArrowType::List(inner) | ArrowType::LargeList(inner), DataType::List(column)) => {
            let mut entry = map_field(inner, column, true, leaves)?;
            // DuckDB's Parquet reader uses `list` for the logical element.
            entry.source_name = "list".into();
            vec![entry]
        }
        (ArrowType::Map(entries, _), DataType::Map(key, value)) => {
            let ArrowType::Struct(fields) = entries.data_type() else {
                unreachable!()
            };
            map_fields(fields, &[key, value], &HashMap::new(), true, leaves)?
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
            leaves.field_ids.push(field_id);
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
        "does not exist"
    )]
    #[case::incompatible_type(&[("required", ArrowType::Float64), ("id", ArrowType::Utf8)], "has type")]
    #[case::missing_required_column(&[("id", ArrowType::Int64)], "missing from the file")]
    fn test_map_fields_rejects_incompatible_files(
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
        let columns = columns.iter().collect::<Vec<_>>();
        let result = map_fields(
            schema.fields(),
            &columns,
            &HashMap::new(),
            false,
            &mut Leaves::default(),
        );

        // Assert
        assert!(result.is_err_and(|err| err.to_string().contains(message)));
    }

    #[rstest]
    #[case::top_level(5, Some(2))]
    #[case::list_element(4, None)]
    fn test_map_statistics_by_name_records_missing_columns(
        #[case] field_id: i64,
        #[case] expected_null_count: Option<usize>,
    ) {
        // Arrange
        let element = DataType::Struct(vec![
            Column::new("a".into(), DataType::Int64).field_id(Some(3)),
            Column::new("b".into(), DataType::Int64).field_id(Some(4)),
        ]);
        let columns = [
            Column::new("id".into(), DataType::Int64).field_id(Some(1)),
            Column::new(
                "l".into(),
                DataType::List(Box::new(
                    Column::new("element".into(), element).field_id(Some(6)),
                )),
            )
            .field_id(Some(2)),
            Column::new("v".into(), DataType::Varchar).field_id(Some(5)),
        ];
        let inner = Fields::from(vec![Field::new("a", ArrowType::Int64, true)]);
        let schema = Schema::new(vec![
            Field::new("id", ArrowType::Int64, true),
            Field::new_list(
                "l",
                Field::new("element", ArrowType::Struct(inner), true),
                true,
            ),
        ]);
        let mut statistics = DataFileStatistics {
            num_rows: 2,
            file_size_bytes: None,
            footer_size_bytes: None,
            num_row_groups: None,
            column_stats: HashMap::new(),
        };

        // Act
        let columns = columns.iter().collect::<Vec<_>>();
        map_statistics_by_name(&mut statistics, &schema, &columns, &HashMap::new()).unwrap();

        // Assert
        let stats = &statistics.column_stats[&field_id];
        assert_eq!(stats.null_count, expected_null_count);
        assert!(stats.min.is_none() && stats.max.is_none());
    }
}
