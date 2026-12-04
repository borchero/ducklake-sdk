use arrow_schema::{DataType as ArrowType, Field, Fields, Schema};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::{Column, DataType, DucklakeError, DucklakeResult, NameMapping};

/// Assign table field IDs to the file's Arrow schema for statistics, retaining the physical names
/// in a catalog mapping. Arrow already handles the different physical Parquet list/map layouts.
pub(super) fn map_by_name(
    schema: &Schema,
    columns: &[Column],
) -> DucklakeResult<(Schema, Vec<NameMapping>)> {
    let (fields, mapping) = map_fields(schema.fields(), &columns.iter().collect::<Vec<_>>())?;
    Ok((
        Schema::new_with_metadata(fields, schema.metadata().clone()),
        mapping,
    ))
}

fn map_fields(fields: &Fields, columns: &[&Column]) -> DucklakeResult<(Fields, Vec<NameMapping>)> {
    let mut mapped_fields = Vec::new();
    let mut mapping = Vec::new();
    for field in fields {
        let column = columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(field.name()))
            .ok_or_else(|| {
                DucklakeError::InvalidChanges(format!(
                    "column '{}' from the file does not exist in the table",
                    field.name()
                ))
            })?;
        let (field, entry) = map_field(field, column)?;
        mapped_fields.push(field);
        mapping.push(entry);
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
        (dtype, _) => (dtype.clone(), Vec::new()),
    };
    let field_id = column.field_id.unwrap();
    let mut metadata = field.metadata().clone();
    metadata.insert(PARQUET_FIELD_ID_META_KEY.into(), field_id.to_string());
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
