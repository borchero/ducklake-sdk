use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType as ArrowDataType, Field, FieldRef, Schema, TimeUnit};
use ducklake::DucklakeResult;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use pyo3::prelude::*;
use pyo3_arrow::PySchema as ArrowPySchema;
use serde::{Deserialize, Serialize};

use crate::conversion::Wrap;
use crate::error;

const COMMENT_TAG: &str = "comment";
const SOURCE_KEY: &str = "ducklake-sdk:arrow-field-metadata:v1";

#[derive(Serialize, Deserialize)]
struct ArrowFieldMetadata {
    /// The true "key" of the tag. Currently, the official DuckLake DuckDB extension does not
    /// support any key but 'comment'.
    source: String,
    /// Optional data type for dictionary columns which are not currently supported by DuckLake.
    /// Stores the full data type and whether it is ordered.
    dictionary: Option<(ArrowDataType, bool)>,
    /// Arbitrary metadata attached to the field.
    metadata: HashMap<String, String>,
}

/* -------------------------------------- SCHEMA -> ARROW -------------------------------------- */

/// Convert a list of columns to an object implementing the Arrow PyCapsule interface.
#[pyfunction]
pub(crate) fn schema_to_arrow(columns: Vec<Wrap<ducklake::Column>>) -> PyResult<ArrowPySchema> {
    let fields: Vec<_> = columns
        .into_iter()
        .map(|c| arrow_field_from_column(&c.0))
        .collect();
    let schema = Schema::new(fields);
    Ok(Arc::new(schema).into())
}

fn arrow_field_from_column(column: &ducklake::Column) -> Field {
    // First, we translate the column into its direct Arrow representation
    let field = column.to_arrow_field_with(&arrow_field_from_column);

    // Then, we check for the comment tag to see if we need to attach metadata and/or convert to
    // a dictionary type
    let comment_tag = column.tags.get(COMMENT_TAG);
    if let Some(tag) = comment_tag
        && let Ok(metadata) = serde_json::from_str::<ArrowFieldMetadata>(tag)
        && metadata.source == SOURCE_KEY
    {
        let field = if metadata.metadata.is_empty() {
            field
        } else {
            let mut new_metadata = field.metadata().clone();
            new_metadata.extend(metadata.metadata);
            field.with_metadata(new_metadata)
        };
        if let Some((data_type, ordered)) = metadata.dictionary {
            return field
                .with_data_type(data_type)
                .with_dict_is_ordered(ordered);
        }
        return field;
    }
    field
}

/* -------------------------------------- ARROW -> SCHEMA -------------------------------------- */

#[pyfunction]
pub(crate) fn schema_from_arrow(schema: ArrowPySchema) -> PyResult<Vec<Wrap<ducklake::Column>>> {
    let schema = schema.into_inner();
    let columns = schema
        .fields()
        .iter()
        .map(|f| column_from_arrow_field(f).map(Wrap))
        .collect::<Result<Vec<_>, _>>()
        .map_err(error::into_pyerr)?;
    Ok(columns)
}

fn column_from_arrow_field(field: &Field) -> DucklakeResult<ducklake::Column> {
    // If we encounter a dictionary type, we want to treat it just like the value type
    // (typically a string), but persist metadata about it
    let (mut column, dictionary) = match field.data_type() {
        ArrowDataType::Dictionary(_, value_type) => {
            let original_dtype = (field.data_type().clone(), field.dict_is_ordered().unwrap());
            let field = field.clone().with_data_type((**value_type).clone());
            (
                ducklake::Column::try_from_arrow_field_with(&field, &column_from_arrow_field)?,
                Some(original_dtype),
            )
        }
        _ => (
            ducklake::Column::try_from_arrow_field_with(field, &column_from_arrow_field)?,
            None,
        ),
    };

    // In any case, we persist field metadata if there is any
    if dictionary.is_some() || !field.metadata().is_empty() {
        let metadata = ArrowFieldMetadata {
            source: SOURCE_KEY.to_string(),
            dictionary,
            metadata: field.metadata().into(),
        };
        column = column.tags(
            [ducklake::Tag {
                key: COMMENT_TAG.to_string(),
                value: serde_json::to_string(&metadata).unwrap(),
            }]
            .into_iter()
            .collect(),
        );
    }
    Ok(column)
}

/* ----------------------------------------- FIELD IDS ----------------------------------------- */

/// Extract a mapping from parquet field IDs to column names from an Arrow schema.
#[pyfunction]
pub(crate) fn arrow_schema_field_ids(schema: ArrowPySchema) -> PyResult<HashMap<i64, String>> {
    let schema = schema.into_inner();
    let mut result = HashMap::new();
    for field in schema.fields() {
        collect_field_ids(field, &mut result)?;
    }
    Ok(result)
}

fn collect_field_ids(field: &Field, result: &mut HashMap<i64, String>) -> PyResult<()> {
    if let Some(raw) = field.metadata().get(PARQUET_FIELD_ID_META_KEY)
        && let Ok(id) = raw.parse::<i64>()
    {
        result.insert(id, field.name().clone());
    }
    match field.data_type() {
        ArrowDataType::LargeList(inner) | ArrowDataType::Map(inner, _) => {
            collect_field_ids(inner, result)?
        }
        ArrowDataType::Struct(fields) => {
            for f in fields {
                collect_field_ids(f, result)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/* -------------------------------------- TIME PRECISION --------------------------------------- */

/// Truncate nanosecond times in columns of type `time` to microseconds.
///
/// Polars represents all times with nanosecond precision and truncates them to the precision of
/// the table's Arrow schema when writing Parquet files. This applies the same truncation to data
/// that is inlined, which is otherwise rejected as nanosecond times cannot be read as `time`.
pub(crate) fn truncate_nanosecond_times(
    batches: Vec<RecordBatch>,
    columns: &[ducklake::Column],
) -> DucklakeResult<Vec<RecordBatch>> {
    let dtypes: HashMap<_, _> = columns
        .iter()
        .map(|c| (c.name.as_str(), &c.dtype))
        .collect();
    batches
        .into_iter()
        .map(|batch| {
            let schema = batch.schema();
            let mut fields = Vec::with_capacity(batch.num_columns());
            let mut arrays = Vec::with_capacity(batch.num_columns());
            for (field, array) in schema.fields().iter().zip(batch.columns()) {
                let field = match dtypes.get(field.name().as_str()) {
                    Some(dtype) => truncated_field(field, dtype),
                    None => field.clone(),
                };
                arrays.push(if field.data_type() == array.data_type() {
                    array.clone()
                } else {
                    arrow_cast::cast(array, field.data_type())?
                });
                fields.push(field);
            }
            let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
            Ok(RecordBatch::try_new(Arc::new(schema), arrays)?)
        })
        .collect()
}

fn truncated_field(field: &FieldRef, dtype: &ducklake::DataType) -> FieldRef {
    use ducklake::DataType;
    let data_type = match (field.data_type(), dtype) {
        (ArrowDataType::Time64(TimeUnit::Nanosecond), DataType::Time) => {
            ArrowDataType::Time64(TimeUnit::Microsecond)
        }
        (ArrowDataType::List(inner), DataType::List(column)) => {
            ArrowDataType::List(truncated_field(inner, &column.dtype))
        }
        (ArrowDataType::LargeList(inner), DataType::List(column)) => {
            ArrowDataType::LargeList(truncated_field(inner, &column.dtype))
        }
        (ArrowDataType::Struct(fields), DataType::Struct(columns)) => ArrowDataType::Struct(
            fields
                .iter()
                .map(|f| match columns.iter().find(|c| c.name == *f.name()) {
                    Some(column) => truncated_field(f, &column.dtype),
                    None => f.clone(),
                })
                .collect(),
        ),
        _ => return field.clone(),
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}
