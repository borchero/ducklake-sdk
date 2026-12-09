use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType as ArrowDataType;

use super::aggregate;
use crate::{ArrayColumnStats, DataType, RecordBatchStatistics};

pub(crate) fn compute_record_batch_statistics(
    schema: &crate::Schema,
    record_batch: &RecordBatch,
) -> RecordBatchStatistics {
    let mut column_stats = HashMap::new();
    for (field, data) in record_batch
        .schema()
        .fields()
        .iter()
        .zip(record_batch.columns())
    {
        let Some(column) = schema.columns.get(field.name()) else {
            continue;
        };
        compute_array_statistics(column, data, &mut column_stats);
    }
    RecordBatchStatistics { column_stats }
}

fn compute_array_statistics(
    column: &crate::Column,
    array: &Arc<dyn Array>,
    result: &mut HashMap<i64, ArrayColumnStats>,
) {
    // Nested types do not have table stats on their own. Instead, we simply recurse into their
    // children. Primitive leaves always generate stats.
    match column.dtype {
        DataType::List(ref inner) => {
            // For a sliced list array, `.values()` returns the full underlying child array,
            // ignoring the slice. We must restrict the child to the range actually covered by
            // the (possibly sliced) parent's offsets.
            macro_rules! sliced_list_values {
                ($ty:ty) => {{
                    let list = array.as_any().downcast_ref::<$ty>().unwrap();
                    let offsets = list.offsets();
                    let start = offsets[0] as usize;
                    let end = offsets[list.len()] as usize;
                    list.values().slice(start, end - start)
                }};
            }
            let child = match array.data_type() {
                ArrowDataType::List(_) => sliced_list_values!(arrow_array::ListArray),
                ArrowDataType::LargeList(_) => sliced_list_values!(arrow_array::LargeListArray),
                _ => unreachable!(),
            };
            compute_array_statistics(inner, &child, result);
        }
        DataType::Struct(ref fields) => {
            let struct_array = array
                .as_any()
                .downcast_ref::<arrow_array::StructArray>()
                .unwrap();
            for (field, column) in fields.iter().zip(struct_array.columns()) {
                compute_array_statistics(field, column, result);
            }
        }
        DataType::Map(ref key, ref value) => {
            let map_array = array
                .as_any()
                .downcast_ref::<arrow_array::MapArray>()
                .unwrap();
            // NOTE: Like for lists, the entries of a sliced map array are not sliced.
            let offsets = map_array.value_offsets();
            let start = offsets[0] as usize;
            let end = offsets[map_array.len()] as usize;
            let entries = map_array.entries().slice(start, end - start);
            let key_column = entries
                .as_any()
                .downcast_ref::<arrow_array::StructArray>()
                .unwrap()
                .column(0);
            let value_column = entries
                .as_any()
                .downcast_ref::<arrow_array::StructArray>()
                .unwrap()
                .column(1);
            compute_array_statistics(key, key_column, result);
            compute_array_statistics(value, value_column, result);
        }
        _ => {
            let Some(id) = column.field_id else { return };
            let stats = ArrayColumnStats {
                min_value: aggregate::find_min(&column.dtype, array),
                max_value: aggregate::find_max(&column.dtype, array),
                null_count: Some(array.logical_null_count()),
                contains_nan: contains_nan(array),
            };
            result.insert(id, stats);
        }
    }
}

/// Determine whether a floating point array contains NaN values. For other arrays, this is not
/// applicable and returns `None`.
fn contains_nan(array: &dyn Array) -> Option<bool> {
    match array.data_type() {
        ArrowDataType::Float32 => Some(
            array
                .as_primitive::<Float32Type>()
                .iter()
                .flatten()
                .any(f32::is_nan),
        ),
        ArrowDataType::Float64 => Some(
            array
                .as_primitive::<Float64Type>()
                .iter()
                .flatten()
                .any(f64::is_nan),
        ),
        _ => None,
    }
}
