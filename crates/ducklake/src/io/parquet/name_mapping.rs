use arrow_schema::{DataType as ArrowType, Field, Fields, Schema};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use super::statistics::logical_dtype;
use crate::{Column, DataType, DucklakeError, DucklakeResult, NameMapping};

/// Assign table field IDs to the file's Arrow schema for statistics, retaining the physical names
/// in a catalog mapping. Arrow already handles the different physical Parquet list/map layouts.
///
/// Like DuckLake, this rejects files that the table cannot be read from: columns that are unknown
/// to the table, that match the same table column, or whose type is incompatible, as well as
/// files that lack a required column.
pub(super) fn map_by_name(
    schema: &Schema,
    columns: &[&Column],
) -> DucklakeResult<(Schema, Vec<NameMapping>)> {
    let (fields, mapping) = map_fields(schema.fields(), columns)?;
    Ok((
        Schema::new_with_metadata(fields, schema.metadata().clone()),
        mapping,
    ))
}

fn map_fields(fields: &Fields, columns: &[&Column]) -> DucklakeResult<(Fields, Vec<NameMapping>)> {
    let mut mapped_fields = Vec::with_capacity(fields.len());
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
        let (field, entry) = map_field(field, unmapped.swap_remove(index))?;
        mapped_fields.push(field);
        mapping.push(entry);
    }
    // Columns that are missing from the file are read as their initial default, i.e. as null
    // without one.
    if let Some(column) = unmapped
        .iter()
        .find(|column| !column.nullable && column.initial_default.is_none())
    {
        return Err(DucklakeError::InvalidChanges(format!(
            "column '{}' is not nullable and has no default but is missing from the file",
            column.name
        )));
    }
    Ok((mapped_fields.into(), mapping))
}

fn map_field(field: &Field, column: &Column) -> DucklakeResult<(Field, NameMapping)> {
    let (dtype, children) = match (field.data_type(), &column.dtype) {
        (ArrowType::Struct(fields), DataType::Struct(columns)) => {
            let (fields, children) = map_fields(fields, &columns.iter().collect::<Vec<_>>())?;
            (ArrowType::Struct(fields), children)
        }
        (ArrowType::List(inner) | ArrowType::LargeList(inner), DataType::List(column)) => {
            let (inner, mut entry) = map_field(inner, column)?;
            // DuckDB's Parquet reader uses `list` for the logical element.
            entry.source_name = "list".into();
            let dtype = match field.data_type() {
                ArrowType::List(_) => ArrowType::List(inner.into()),
                _ => ArrowType::LargeList(inner.into()),
            };
            (dtype, vec![entry])
        }
        (ArrowType::Map(entries, sorted), DataType::Map(key, value)) => {
            let ArrowType::Struct(fields) = entries.data_type() else {
                unreachable!()
            };
            let (fields, children) = map_fields(fields, &[key, value])?;
            let entries = entries
                .as_ref()
                .clone()
                .with_data_type(ArrowType::Struct(fields));
            (ArrowType::Map(entries.into(), *sorted), children)
        }
        (dtype, target) => {
            let source = logical_dtype(field)?;
            if !source.can_read_as(target) {
                return Err(DucklakeError::InvalidChanges(format!(
                    "column '{}' from the file has type {source} but the table expects {target}",
                    field.name()
                )));
            }
            (dtype.clone(), Vec::new())
        }
    };
    let field_id = column.field_id.unwrap();
    let mut metadata = field.metadata().clone();
    metadata.insert(PARQUET_FIELD_ID_META_KEY, field_id.to_string());
    Ok((
        field.clone().with_data_type(dtype).with_metadata(metadata),
        NameMapping {
            source_name: field.name().clone(),
            target_field_id: field_id,
            // NOTE: All fields mapped via the Arrow schema are guaranteed to not be omitted as
            //  hive partition path components.
            is_hive_partition: false,
            children,
        },
    ))
}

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

    #[test]
    fn test_map_by_name() {
        // Arrange
        let columns = columns();
        let schema = Schema::new(vec![
            Field::new("required", ArrowType::Float32, false),
            Field::new("ID", ArrowType::Int32, true),
        ]);

        // Act
        let (_, mapping) = map_by_name(&schema, &columns.iter().collect::<Vec<_>>()).unwrap();

        // Assert
        let mapped = mapping
            .iter()
            .map(|entry| (entry.source_name.as_str(), entry.target_field_id))
            .collect::<Vec<_>>();
        assert_eq!(mapped, [("required", 3), ("ID", 1)]);
    }

    #[rstest]
    #[case::unknown_column(&[("required", ArrowType::Float64), ("other", ArrowType::Int64)], "does not exist")]
    #[case::duplicate_column(
        &[("required", ArrowType::Float64), ("id", ArrowType::Int64), ("ID", ArrowType::Int64)],
        "matches the same table column"
    )]
    #[case::incompatible_type(&[("required", ArrowType::Float64), ("id", ArrowType::Utf8)], "has type")]
    #[case::narrower_type(&[("required", ArrowType::Float64), ("value", ArrowType::Int64)], "has type")]
    #[case::nested_type(
        &[("required", ArrowType::Float64), ("id", ArrowType::Struct(Fields::empty()))],
        "has type"
    )]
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
        let result = map_by_name(&schema, &columns.iter().collect::<Vec<_>>());

        // Assert
        assert!(result.is_err_and(|err| err.to_string().contains(message)));
    }
}
