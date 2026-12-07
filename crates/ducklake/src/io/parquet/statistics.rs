use std::collections::HashMap;
use std::sync::Arc;

use arrow_arith::aggregate;
use arrow_schema::{DataType, Field, Schema};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use object_store::ObjectStoreExt;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, parquet_to_arrow_schema};
use parquet::encryption::decrypt::FileDecryptionProperties;
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::schema::types::{SchemaDescriptor, Type};

use super::async_reader::ObjectStoreReader;
use crate::{DucklakeError, DucklakeResult, FileColumnStats, io};

/// Read Parquet footer statistics keyed by field ID. Unless all top-level fields have IDs, match
/// names against `columns` and return the generated name mapping alongside the statistics. The
/// mapping reads columns that name one of the `hive_partitions` of the file's path from there.
pub(crate) async fn read_file_statistics(
    path: io::Path,
    io_options: Option<Vec<(String, String)>>,
    encryption_key: Option<&str>,
    columns: &[&crate::Column],
    hive_partitions: &HashMap<&str, &str>,
) -> DucklakeResult<(crate::DataFileStatistics, Option<Vec<crate::NameMapping>>)> {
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
    let parquet_schema = file_metadata.schema_descr();
    let mut arrow_schema =
        parquet_to_arrow_schema(parquet_schema, file_metadata.key_value_metadata())?;

    let fields = parquet_schema.root_schema().get_fields();
    let name_mapping = if fields.iter().all(|field| field.get_basic_info().has_id()) {
        None
    } else {
        // NOTE: Like DuckLake, this ignores any field IDs that the file has: readers resolve a
        //  name mapping by name only.
        let (schema, mapping) =
            super::name_mapping::map_by_name(&arrow_schema, columns, hive_partitions)?;
        arrow_schema = schema;
        Some(mapping)
    };

    let mut column_stats = HashMap::new();
    let leaf_fields = leaf_fields(&arrow_schema);
    if leaf_fields.len() != parquet_schema.num_columns() {
        return Err(DucklakeError::Parsing(format!(
            "Arrow schema has {} leaf fields but Parquet schema has {} columns",
            leaf_fields.len(),
            parquet_schema.num_columns()
        )));
    }

    for (col_idx, (col_desc, field)) in
        parquet_schema.columns().iter().zip(leaf_fields).enumerate()
    {
        let Some(field_id) = field
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .and_then(|id| id.parse::<i64>().ok())
        else {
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

    // Columns that are read from Hive partitions are constant, even if they exist in the file
    let num_rows = metadata.file_metadata().num_rows() as usize;
    for entry in name_mapping.iter().flatten() {
        if !entry.is_hive_partition {
            continue;
        }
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
            null_count: Some(if value.is_none() { num_rows } else { 0 }),
            min_value: value.clone(),
            max_value: value,
            contains_nan: None,
        };
        column_stats.insert(entry.target_field_id, stats);
    }

    // Return the statistics
    Ok((
        crate::DataFileStatistics {
            num_rows,
            file_size_bytes: Some(file_meta.size as usize),
            footer_size_bytes: reader.footer_size(),
            column_stats,
        },
        name_mapping,
    ))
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

/// The type of the values of a leaf field. A dictionary is treated just like its value type as
/// the statistics store the logical values.
pub(super) fn logical_dtype(field: &Field) -> DucklakeResult<crate::DataType> {
    let field = match field.data_type() {
        DataType::Dictionary(_, values) => field.clone().with_data_type(values.as_ref().clone()),
        _ => field.clone(),
    };
    Ok(crate::Column::try_from(&field)?.dtype)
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
    let data_type = logical_dtype(field)?;
    let min_value = converter
        .row_group_mins(row_groups)
        .ok()
        .and_then(|mins| io::arrow::aggregate::find_min(&data_type, &mins));
    let max_value = converter
        .row_group_maxes(row_groups)
        .ok()
        .and_then(|maxes| io::arrow::aggregate::find_max(&data_type, &maxes));
    let null_count = converter
        .row_group_null_counts(row_groups)
        .ok()
        .and_then(|counts| aggregate::sum(&counts));

    // Aggregate everything
    Ok(FileColumnStats {
        size_bytes: Some(size_bytes as usize),
        min_value,
        max_value,
        null_count: null_count.map(|c| c as usize),
        contains_nan: None,
    })
}
