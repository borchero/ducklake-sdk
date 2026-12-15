#![feature(trait_alias)]
#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

#[macro_use]
mod io;

mod caches;
mod catalog;
mod delete;
mod ducklake;
mod error;
mod macro_;
mod maintenance;
mod migrations;
mod options;
mod primitives;
mod scan;
mod spec;
mod store;
mod table;
mod table_statistics;
mod transaction;
mod transfer;
mod typedefs;
mod utils;
mod view;

pub use caches::{GlobalMetadata, TableMetadata};
pub use ducklake::{Ducklake, SnapshotMetadata};
pub use error::{DucklakeError, DucklakeResult};
pub use macro_::*;
pub use maintenance::*;
pub use migrations::AppliedMigration;
pub use options::*;
pub use primitives::{Interval, TimeWithTimezone};
pub use store::CatalogStoreError;
pub use table::*;
pub use table_statistics::TableStatistics;
pub use transaction::{
    AuthorInfo,
    IfExistsStrategy,
    Transaction,
    TransactionTable,
    TransactionView,
};
pub use transfer::TableTransfer;
pub use typedefs::*;
pub use utils::DataFilePathGenerator;
pub use view::*;
