use std::collections::HashMap;
use std::sync::Arc;

use crate::catalog::ColumnRef;
use crate::{ArrayColumnStats, FileColumnStats, io};

#[derive(Debug, Clone)]
pub(super) struct CommitDataFile {
    pub path: io::DucklakePath,
    pub encryption_key: Option<String>,
    pub partition_values: Option<Vec<Option<String>>>,
    pub num_rows: usize,
    pub file_size_bytes: Option<usize>,
    pub footer_size_bytes: Option<usize>,
    pub num_row_groups: Option<usize>,
    pub column_stats: HashMap<ColumnRef, FileColumnStats>,
    pub delete_files: Vec<CommitDeleteFile>,
    pub inline_deletes: Vec<i64>,
    pub name_mapping: Option<Arc<Vec<crate::NameMapping>>>,
}

#[derive(Debug, Clone)]
pub(super) struct CommitDeleteFile {
    pub path: io::DucklakePath,
    pub encryption_key: Option<String>,
    pub num_deletes: usize,
    pub file_size_bytes: Option<usize>,
    pub footer_size_bytes: Option<usize>,
    pub num_row_groups: Option<usize>,
}

pub(crate) struct TransferDataFile {
    pub data_file: crate::WriteDataFile,
    pub partition_values: Option<Vec<Option<String>>>,
    pub delete_files: Vec<crate::ScanDeleteFile>,
    pub inline_deletes: Vec<i64>,
    pub name_mapping: Option<Arc<Vec<crate::NameMapping>>>,
}

#[derive(Debug, Clone)]
pub(super) struct CommitInlineData {
    pub record_batch: arrow_array::RecordBatch,
    pub column_stats: HashMap<ColumnRef, ArrayColumnStats>,
}
