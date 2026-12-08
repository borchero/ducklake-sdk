use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};

use super::DataFileStatistics;
use crate::Value;

/// Result of scanning a table at a specific snapshot.
pub struct ScanResult {
    /// The data files that need to be read to produce the table contents.
    pub data_files: Vec<ScanDataFile>,
    /// Record batches whose contents are inlined in the catalog.
    pub inline_data: Vec<RecordBatch>,
}

/// A data file that needs to be read as part of a [`ScanResult`].
pub struct ScanDataFile {
    /// The path of the data file.
    pub path: String,
    /// The encryption key stored in the catalog, or `None` for an unencrypted file.
    pub encryption_key: Option<String>,
    /// Statistics describing the contents of the data file.
    pub statistics: DataFileStatistics,
    /// Delete files that need to be applied to the data file.
    pub delete_files: Vec<ScanDeleteFile>,
    /// Row indices that have been deleted via inline deletes.
    pub inline_deletes: Option<Arc<Int64Array>>,
    /// The catalog ID of the name mapping, shared by all files with the same mapping.
    pub mapping_id: Option<i64>,
    /// Name-based mapping for this file. When absent, use the Parquet field IDs.
    pub name_mapping: Option<Arc<Vec<NameMapping>>>,
    /// Constant values of the fields that the name mapping reads from Hive partitions in the
    /// file's path, by field ID.
    pub hive_partition_values: HashMap<i64, Option<Value>>,
}

/// A physical field mapped to a stable table field ID.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NameMapping {
    /// The name of the field in the file, or of the Hive partition key.
    pub source_name: String,
    /// The corresponding field ID in the table schema.
    pub target_field_id: i64,
    /// Whether the value comes from a Hive partition in the file path.
    pub is_hive_partition: bool,
    /// Mappings for children of a nested field.
    pub children: Vec<NameMapping>,
}

/// A delete file that needs to be applied to a data file.
pub struct ScanDeleteFile {
    /// The path of the delete file.
    pub path: String,
    /// The encryption key stored in the catalog, or `None` for an unencrypted file.
    pub encryption_key: Option<String>,
    /// The number of rows deleted by the delete file.
    pub num_deletes: usize,
    /// The size of the delete file in bytes.
    pub file_size_bytes: Option<usize>,
    /// The size of the delete file's footer in bytes.
    pub footer_size_bytes: Option<usize>,
    /// The number of row groups in the delete file.
    pub num_row_groups: Option<usize>,
}
