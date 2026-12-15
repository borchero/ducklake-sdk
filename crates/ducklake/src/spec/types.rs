use chrono::{DateTime, Utc};
use uuid::Uuid;

/// A wrapper around `DateTime<Utc>` used for DuckLake catalog entities.
///
/// This is necessary because catalog stores do not necessarily encode datetimes in a format that
/// their drivers support natively. For example, DuckDB writes a datetime format to SQLite which
/// requires custom parsing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct UtcDateTime(pub DateTime<Utc>);

impl UtcDateTime {
    pub(crate) fn now() -> Self {
        UtcDateTime(Utc::now())
    }
}

/// A wrapper around [`Uuid`] used for DuckLake catalog entities.
///
/// This is necessary because catalog stores do not agree on the encoding of UUIDs. For example,
/// the DuckDB SQLite extension expects UUIDs to be stored as TEXT. First and foremost, we want to
/// be compatible with the DuckLake DuckDB extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct UuidText(pub Uuid);

impl UuidText {
    pub(crate) fn now_v7() -> Self {
        UuidText(Uuid::now_v7())
    }
}
