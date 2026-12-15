use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use arrow_arith::aggregate;
use arrow_array::{Array, ArrayRef, BooleanArray};
use arrow_schema::{DataType, Field, Schema};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use object_store::ObjectStoreExt;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::encryption::decrypt::FileDecryptionProperties;
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::schema::types::{SchemaDescriptor, Type};

use super::async_reader::ObjectStoreReader;
use crate::{Bound, DucklakeError, DucklakeResult, FileColumnStats, io};

/// Read Parquet footer statistics keyed by field ID. Unless all top-level fields have IDs, the
/// statistics are keyed by the index of the leaf column instead and the Arrow schema of the file
/// is returned to map them by name, see [`super::map_statistics_by_name`].
pub(crate) async fn read_file_statistics(
    path: io::Path,
    io_options: Option<Vec<(String, String)>>,
    encryption_key: Option<&str>,
) -> DucklakeResult<(crate::DataFileStatistics, Option<Schema>)> {
    let mut options = ArrowReaderOptions::new();
    if let Some(key) = encryption_key {
        let key = STANDARD
            .decode(key)
            .map_err(|_| DucklakeError::InvalidEncryptionKey)?;
        let properties = FileDecryptionProperties::builder(key).build()?;
        options = options.with_file_decryption_properties(properties);
    }

    // Get the store to read the file
    let store = path.object_store(io_options);
    let object_path = path.path();
    let file_meta = store.head(&object_path).await?;

    // Read the parquet metadata using the async reader
    let mut reader = ObjectStoreReader::new(store, object_path, file_meta.size);
    let metadata = reader.get_metadata(Some(&options)).await?;

    // Read column statistics from the metadata
    let file_metadata = metadata.file_metadata();
    let arrow_schema = parquet_to_arrow_schema(
        file_metadata.schema_descr(),
        file_metadata.key_value_metadata(),
    )?;

    let mut column_stats = HashMap::new();
    let parquet_schema = file_metadata.schema_descr();
    // NOTE: Like DuckLake, this ignores ANY field IDs of a file that is mapped by name.
    let fields = parquet_schema.root_schema().get_fields();
    let all_fields_have_ids = fields.iter().all(|field| field.get_basic_info().has_id());

    let leaf_fields = leaf_fields(&arrow_schema);
    for (col_idx, col_desc) in parquet_schema.columns().iter().enumerate() {
        // Get the field ID and the Arrow field, which has the position of the column
        let basic_info = col_desc.self_type().get_basic_info();
        let field_id = match all_fields_have_ids {
            false => col_idx as i64,
            true if basic_info.has_id() => basic_info.id() as i64,
            true => continue,
        };
        let Some(&field) = leaf_fields.get(col_idx) else {
            continue;
        };

        // Compute column statistics for the column
        let stats = if col_desc.path().parts().len() == 1 {
            // Fast path: top-level primitive parquet columns can be looked up directly in
            // the original arrow/parquet schemas, and statistics can be read straight off
            // the original row groups.
            let converter =
                StatisticsConverter::try_new(col_desc.name(), &arrow_schema, parquet_schema)?;
            derive_column_stats(field, &converter, metadata.row_groups(), &metadata, col_idx)?
        } else {
            // `StatisticsConverter::try_new` only resolves top-level columns and
            // explicitly refuses nested arrow types. Work around that by giving it a
            // synthetic flat schema (one arrow leaf, one parquet leaf) and synthetic
            // single-column row groups so that the rest of its machinery just works
            // for nested leaves too.
            let fake_schema = Schema::new(vec![field.clone().with_name("c")]);
            let fake_parquet_descr = Arc::new(SchemaDescriptor::new(Arc::new(
                Type::group_type_builder("schema")
                    .with_fields(vec![col_desc.self_type_ptr()])
                    .build()?,
            )));
            let converter = StatisticsConverter::try_new("c", &fake_schema, &fake_parquet_descr)?;
            let fake_row_groups = metadata
                .row_groups()
                .iter()
                .map(|rg| {
                    RowGroupMetaData::builder(fake_parquet_descr.clone())
                        .set_num_rows(rg.num_rows())
                        .set_column_metadata(vec![rg.column(col_idx).clone()])
                        .build()
                })
                .collect::<parquet::errors::Result<Vec<_>>>()?;
            derive_column_stats(field, &converter, &fake_row_groups, &metadata, col_idx)?
        };

        column_stats.insert(field_id, stats);
    }

    // Return the statistics
    let statistics = crate::DataFileStatistics {
        num_rows: metadata.file_metadata().num_rows() as usize,
        file_size_bytes: Some(file_meta.size as usize),
        footer_size_bytes: reader.footer_size(),
        num_row_groups: Some(metadata.num_row_groups()),
        column_stats,
    };
    Ok((statistics, (!all_fields_have_ids).then_some(arrow_schema)))
}

fn leaf_fields(schema: &Schema) -> Vec<&Field> {
    fn walk<'a>(field: &'a Field, out: &mut Vec<&'a Field>) {
        match field.data_type() {
            DataType::Struct(fields) => {
                for f in fields {
                    walk(f, out);
                }
            }
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::FixedSizeList(f, _)
            | DataType::ListView(f)
            | DataType::LargeListView(f)
            | DataType::Map(f, _) => walk(f, out),
            _ => out.push(field),
        }
    }

    let mut out = Vec::new();
    for f in schema.fields() {
        walk(f, &mut out);
    }
    out
}

fn derive_column_stats(
    field: &Field,
    converter: &StatisticsConverter<'_>,
    row_groups: &[RowGroupMetaData],
    metadata: &ParquetMetaData,
    column_index: usize,
) -> DucklakeResult<FileColumnStats> {
    // Compute the size (always available)
    let size_bytes: i64 = metadata
        .row_groups()
        .iter()
        .map(|rg| rg.column(column_index).compressed_size())
        .sum();

    // Compute min, max, null count statistics
    let mut field = field.clone();
    // NOTE: if we encounter a dictionary, we can treat it just like its value type as the
    //  statistics store the logical values.
    if let DataType::Dictionary(_, value_type) = field.data_type() {
        let value_type = (**value_type).clone();
        field = field.with_data_type(value_type);
    }

    let data_type = crate::Column::try_from(&field)?.dtype;
    let null_counts = converter.row_group_null_counts(row_groups).ok();
    // NOTE: Writers may omit the bounds of row groups with values, e.g. of long strings.
    let has_values = |row_group: usize| {
        let num_values = metadata
            .row_group(row_group)
            .column(column_index)
            .num_values();
        null_counts.as_ref().is_none_or(|counts| {
            counts.is_null(row_group) || (counts.value(row_group) as i64) < num_values
        })
    };
    let min = find_bound(
        converter.row_group_mins(row_groups).ok(),
        converter.row_group_is_min_value_exact(row_groups).ok(),
        has_values,
        Ordering::Less,
        |mins| io::arrow::aggregate::find_min(&data_type, mins),
    );
    let max = find_bound(
        converter.row_group_maxes(row_groups).ok(),
        converter.row_group_is_max_value_exact(row_groups).ok(),
        has_values,
        Ordering::Greater,
        |maxes| io::arrow::aggregate::find_max(&data_type, maxes),
    );
    let null_count = null_counts
        .and_then(|counts| aggregate::sum(&counts))
        .map(|c| c as usize);
    // NOTE: Like in DuckLake, the number of values is the number of entries of the column chunks
    //  (including nulls) without the nulls.
    let num_values: i64 = metadata
        .row_groups()
        .iter()
        .map(|rg| rg.column(column_index).num_values())
        .sum();
    let value_count = null_count.and_then(|c| (num_values as usize).checked_sub(c));

    // Aggregate everything
    Ok(FileColumnStats {
        size_bytes: Some(size_bytes as usize),
        min,
        max,
        value_count,
        null_count,
        contains_nan: None,
    })
}

/// Merge the bounds of the row groups like DuckLake does. The bound is unknown if a row group
/// with values per `has_values` lacks a bound.
fn find_bound(
    bounds: Option<ArrayRef>,
    is_exact: Option<BooleanArray>,
    has_values: impl Fn(usize) -> bool,
    keep: Ordering,
    find: impl Fn(&ArrayRef) -> Option<crate::Value>,
) -> Option<Bound> {
    let bounds = bounds?;
    let mut result: Option<Bound> = None;
    for row_group in 0..bounds.len() {
        let Some(value) = find(&bounds.slice(row_group, 1)) else {
            if has_values(row_group) {
                return None;
            }
            continue;
        };
        // NOTE: The Parquet reader reports absent exactness flags as inexact. Hence, only exact
        //  flags are reliable and the exactness is unknown otherwise.
        let is_exact = is_exact
            .as_ref()
            .is_some_and(|is_exact| is_exact.is_valid(row_group) && is_exact.value(row_group));
        let bound = Bound::new(value, is_exact.then_some(true));
        result = Some(match result {
            Some(result) => result.merge(bound, keep)?,
            None => bound,
        });
    }
    result
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::StringArray;
    use rstest::rstest;

    use super::*;
    use crate::Value;

    #[rstest]
    #[case::exact(vec![Some("b"), Some("a")], vec![true, true], vec![true, true], Some(("a", true)))]
    #[case::inexact_bound(vec![Some("b"), Some("a")], vec![true, false], vec![true, true], Some(("a", false)))]
    #[case::inexact_other(vec![Some("b"), Some("a")], vec![false, true], vec![true, true], Some(("a", true)))]
    #[case::equal(vec![Some("a"), Some("a")], vec![true, false], vec![true, true], Some(("a", false)))]
    #[case::all_null(vec![Some("b"), None], vec![true, false], vec![true, false], Some(("b", true)))]
    #[case::missing(vec![Some("b"), None], vec![true, false], vec![true, true], None)]
    fn test_find_bound(
        #[case] mins: Vec<Option<&str>>,
        #[case] is_exact: Vec<bool>,
        #[case] has_values: Vec<bool>,
        #[case] expected: Option<(&str, bool)>,
    ) {
        // Arrange
        let mins: ArrayRef = Arc::new(StringArray::from(mins));

        // Act
        let bound = find_bound(
            Some(mins),
            Some(BooleanArray::from(is_exact)),
            |row_group| has_values[row_group],
            Ordering::Less,
            |array| io::arrow::aggregate::find_min(&crate::DataType::Varchar, array),
        );

        // Assert
        let expected = expected.map(|(value, is_exact)| Bound {
            value: Value::Varchar(value.into()),
            is_exact,
        });
        assert_eq!(bound, expected);
    }
}
