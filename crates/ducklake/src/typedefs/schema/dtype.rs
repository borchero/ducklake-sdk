use std::fmt::Display;
use std::sync::LazyLock;

use regex::Regex;

use super::Column;
use crate::spec::{SpecVersion, VersionedFeature};

/// A DuckLake data type.
#[derive(Debug, Clone, PartialEq)]
pub enum DataType {
    Null,
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Int128,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    UInt128,
    Float32,
    Float64,
    Decimal { precision: u8, scale: u8 },
    Time,
    TimeNs,
    TimeTz,
    Date,
    Timestamp { precision: TimestampPrecision },
    TimestampTz,
    TimestampTzNs,
    Interval,
    Varchar,
    Blob,
    Json,
    Variant,
    Geometry,
    Uuid,
    List(Box<Column>),
    Struct(Vec<Column>),
    Map(Box<Column>, Box<Column>),
}

/// The precision of a [`DataType::Timestamp`] value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TimestampPrecision {
    Seconds,
    Milliseconds,
    #[default]
    Microseconds,
    Nanoseconds,
}

impl DataType {
    /// Construct a [`DataType::Null`] value.
    pub fn null() -> Self {
        DataType::Null
    }

    /// Construct a [`DataType::Boolean`] value.
    pub fn boolean() -> Self {
        DataType::Boolean
    }

    /// Construct a [`DataType::Int8`] value.
    pub fn int8() -> Self {
        DataType::Int8
    }

    /// Construct a [`DataType::Int16`] value.
    pub fn int16() -> Self {
        DataType::Int16
    }

    /// Construct a [`DataType::Int32`] value.
    pub fn int32() -> Self {
        DataType::Int32
    }

    /// Construct a [`DataType::Int64`] value.
    pub fn int64() -> Self {
        DataType::Int64
    }

    /// Construct a [`DataType::Int128`] value.
    pub fn int128() -> Self {
        DataType::Int128
    }

    /// Construct a [`DataType::UInt8`] value.
    pub fn uint8() -> Self {
        DataType::UInt8
    }

    /// Construct a [`DataType::UInt16`] value.
    pub fn uint16() -> Self {
        DataType::UInt16
    }

    /// Construct a [`DataType::UInt32`] value.
    pub fn uint32() -> Self {
        DataType::UInt32
    }

    /// Construct a [`DataType::UInt64`] value.
    pub fn uint64() -> Self {
        DataType::UInt64
    }

    /// Construct a [`DataType::UInt128`] value.
    pub fn uint128() -> Self {
        DataType::UInt128
    }

    /// Construct a [`DataType::Float32`] value.
    pub fn float32() -> Self {
        DataType::Float32
    }

    /// Construct a [`DataType::Float64`] value.
    pub fn float64() -> Self {
        DataType::Float64
    }

    /// Construct a [`DataType::Decimal`] value with the provided precision and scale.
    pub fn decimal(precision: u8, scale: u8) -> Self {
        DataType::Decimal { precision, scale }
    }

    /// Construct a [`DataType::Time`] value.
    pub fn time() -> Self {
        DataType::Time
    }

    /// Construct a [`DataType::TimeNs`] value.
    pub fn time_ns() -> Self {
        DataType::TimeNs
    }

    /// Construct a [`DataType::TimeTz`] value.
    pub fn time_tz() -> Self {
        DataType::TimeTz
    }

    /// Construct a [`DataType::Date`] value.
    pub fn date() -> Self {
        DataType::Date
    }

    /// Construct a [`DataType::Timestamp`] value with the provided precision.
    pub fn timestamp(precision: TimestampPrecision) -> Self {
        DataType::Timestamp { precision }
    }

    /// Construct a [`DataType::TimestampTz`] value.
    pub fn timestamp_tz() -> Self {
        DataType::TimestampTz
    }

    /// Construct a [`DataType::TimestampTzNs`] value.
    pub fn timestamp_tz_ns() -> Self {
        DataType::TimestampTzNs
    }

    /// Construct a [`DataType::Interval`] value.
    pub fn interval() -> Self {
        DataType::Interval
    }

    /// Construct a [`DataType::Varchar`] value.
    pub fn varchar() -> Self {
        DataType::Varchar
    }

    /// Construct a [`DataType::Blob`] value.
    pub fn blob() -> Self {
        DataType::Blob
    }

    /// Construct a [`DataType::Json`] value.
    pub fn json() -> Self {
        DataType::Json
    }

    /// Construct a [`DataType::Variant`] value.
    pub fn variant() -> Self {
        DataType::Variant
    }

    /// Construct a [`DataType::Geometry`] value.
    pub fn geometry() -> Self {
        DataType::Geometry
    }

    /// Construct a [`DataType::Uuid`] value.
    pub fn uuid() -> Self {
        DataType::Uuid
    }

    /// Construct a [`DataType::List`] value with the provided element type.
    pub fn list(inner: DataType) -> Self {
        let column = Column::new("element".into(), inner);
        DataType::List(Box::new(column))
    }

    /// Construct a [`DataType::Struct`] value with the provided fields.
    pub fn struct_(fields: Vec<Column>) -> Self {
        DataType::Struct(fields)
    }

    /// Construct a [`DataType::Map`] value with the provided key and value types.
    pub fn map(key: DataType, value: DataType) -> Self {
        let key_col = Column::new("key".into(), key);
        let value_col = Column::new("value".into(), value);
        DataType::Map(Box::new(key_col), Box::new(value_col))
    }
}

impl DataType {
    /// Whether this type can be widened to the target type during schema evolution.
    pub(crate) fn can_promote_to(&self, target: &Self) -> bool {
        use DataType::*;

        // https://ducklake.select/docs/stable/duckdb/usage/schema_evolution#type-promotion
        // NOTE: Like DuckDB, the variant type is considered nested here.
        matches!(
            (self, target),
            (Null, target) if !target.is_nested() && !matches!(target, Null | Variant)
        ) || matches!(
            (self, target),
            (Int8, Int16 | Int32 | Int64)
                | (Int16, Int32 | Int64)
                | (Int32, Int64)
                | (UInt8, UInt16 | UInt32 | UInt64)
                | (UInt16, UInt32 | UInt64)
                | (UInt32, UInt64)
                | (Float32, Float64)
        )
    }

    /// Whether values of this type can be read as values of the target type.
    pub(crate) fn can_read_as(&self, target: &Self) -> bool {
        self == target
            || self.can_promote_to(target)
            || matches!(
                (self, target),
                // NOTE: Arrow's nanosecond times are read as `time` (e.g. all times from Polars).
                (DataType::Varchar, DataType::Json) | (DataType::Time, DataType::TimeNs)
            )
    }

    /// Whether the data type is a nested type (i.e. list, struct, or map).
    pub fn is_nested(&self) -> bool {
        matches!(
            self,
            DataType::List(_) | DataType::Struct(_) | DataType::Map(_, _)
        )
    }

    /// Whether values of this type have scalar min/max statistics.
    pub(crate) fn has_scalar_bounds(&self) -> bool {
        use DataType::*;
        !matches!(
            self,
            Null | Variant | Geometry | List(_) | Struct(_) | Map(_, _)
        )
    }

    /// Whether this type can be encoded in an inline data table by the SDK for catalogs that
    /// implement the provided version of the specification.
    pub(crate) fn supports_data_inlining(&self, version: SpecVersion) -> bool {
        let supported = match self {
            DataType::Geometry => false,
            // NOTE: Catalogs store variants in their Parquet encoding since v1.1.
            DataType::Variant => version >= SpecVersion::V1_1,
            _ => true,
        };
        supported
            && self
                .children()
                .into_iter()
                .all(|child| child.supports_data_inlining(version))
    }
}

impl DataType {
    /// The nested types of this type, i.e. the types of its elements, fields, or keys and values.
    fn children(&self) -> Vec<&DataType> {
        match self {
            DataType::List(inner) => vec![&inner.dtype],
            DataType::Struct(fields) => fields.iter().map(|field| &field.dtype).collect(),
            DataType::Map(key, value) => vec![&key.dtype, &value.dtype],
            _ => vec![],
        }
    }

    /// A human-readable representation of this type including all nested types, e.g. `list[int8]`.
    fn full_name(&self) -> String {
        match self {
            DataType::List(inner) => format!("list[{}]", inner.dtype.full_name()),
            DataType::Struct(fields) => {
                let fields = fields
                    .iter()
                    .map(|field| format!("{}: {}", field.name, field.dtype.full_name()))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("struct[{fields}]")
            }
            DataType::Map(key, value) => {
                format!(
                    "map[{}, {}]",
                    key.dtype.full_name(),
                    value.dtype.full_name()
                )
            }
            _ => self.to_string(),
        }
    }
}

impl VersionedFeature for DataType {
    fn since(&self) -> SpecVersion {
        let since = match self {
            DataType::Null | DataType::TimeNs | DataType::TimestampTzNs => SpecVersion::V1_1,
            _ => SpecVersion::V1_0,
        };
        self.children()
            .into_iter()
            .map(DataType::since)
            .fold(since, |a, b| if b > a { b } else { a })
    }

    fn describe(&self) -> String {
        format!("the {} type", self.full_name())
    }
}

impl DataType {
    /// Parse a non-nested DuckLake type name.
    pub(crate) fn parse_primitive(s: &str) -> crate::DucklakeResult<Self> {
        use crate::DataType::*;
        match s {
            "null" => Ok(Null),
            "boolean" => Ok(Boolean),
            "int8" => Ok(Int8),
            "int16" => Ok(Int16),
            "int32" => Ok(Int32),
            "int64" => Ok(Int64),
            "int128" => Ok(Int128),
            "uint8" => Ok(UInt8),
            "uint16" => Ok(UInt16),
            "uint32" => Ok(UInt32),
            "uint64" => Ok(UInt64),
            "uint128" => Ok(UInt128),
            "float32" => Ok(Float32),
            "float64" => Ok(Float64),
            "time" => Ok(Time),
            "time_ns" => Ok(TimeNs),
            "timetz" => Ok(TimeTz),
            "date" => Ok(Date),
            "timestamp" => Ok(Timestamp {
                precision: crate::TimestampPrecision::Microseconds,
            }),
            "timestamp_s" => Ok(Timestamp {
                precision: crate::TimestampPrecision::Seconds,
            }),
            "timestamp_ms" => Ok(Timestamp {
                precision: crate::TimestampPrecision::Milliseconds,
            }),
            "timestamp_ns" => Ok(Timestamp {
                precision: crate::TimestampPrecision::Nanoseconds,
            }),
            "timestamptz" => Ok(TimestampTz),
            "timestamptz_ns" => Ok(TimestampTzNs),
            "interval" => Ok(Interval),
            "varchar" => Ok(Varchar),
            "blob" => Ok(Blob),
            "json" => Ok(Json),
            "variant" => Ok(Variant),
            "geometry" => Ok(Geometry),
            "uuid" => Ok(Uuid),
            s => {
                static RE_DECIMAL: LazyLock<Regex> =
                    LazyLock::new(|| Regex::new(r"^decimal\((\d+),\s*(\d+)\)$").unwrap());
                if let Some(caps) = RE_DECIMAL.captures(s)
                    && let Ok(precision) = caps[1].parse::<u8>()
                    && let Ok(scale) = caps[2].parse::<u8>()
                {
                    Ok(Decimal { precision, scale })
                } else {
                    Err(crate::DucklakeError::InvalidDataType(s.into()))
                }
            }
        }
    }
}

impl Display for DataType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use DataType::*;
        match self {
            Null => write!(f, "null"),
            Boolean => write!(f, "boolean"),
            Int8 => write!(f, "int8"),
            Int16 => write!(f, "int16"),
            Int32 => write!(f, "int32"),
            Int64 => write!(f, "int64"),
            Int128 => write!(f, "int128"),
            UInt8 => write!(f, "uint8"),
            UInt16 => write!(f, "uint16"),
            UInt32 => write!(f, "uint32"),
            UInt64 => write!(f, "uint64"),
            UInt128 => write!(f, "uint128"),
            Float32 => write!(f, "float32"),
            Float64 => write!(f, "float64"),
            Decimal { precision, scale } => {
                write!(f, "decimal({}, {})", precision, scale)
            }
            Time => write!(f, "time"),
            TimeNs => write!(f, "time_ns"),
            TimeTz => write!(f, "timetz"),
            Date => write!(f, "date"),
            Timestamp { precision } => match precision {
                TimestampPrecision::Seconds => write!(f, "timestamp_s"),
                TimestampPrecision::Milliseconds => write!(f, "timestamp_ms"),
                TimestampPrecision::Microseconds => write!(f, "timestamp"),
                TimestampPrecision::Nanoseconds => write!(f, "timestamp_ns"),
            },
            TimestampTz => write!(f, "timestamptz"),
            TimestampTzNs => write!(f, "timestamptz_ns"),
            Interval => write!(f, "interval"),
            Varchar => write!(f, "varchar"),
            Blob => write!(f, "blob"),
            Json => write!(f, "json"),
            Variant => write!(f, "variant"),
            Geometry => write!(f, "geometry"),
            Uuid => write!(f, "uuid"),
            List(_) => write!(f, "list"),
            Struct(_) => write!(f, "struct"),
            Map(_, _) => write!(f, "map"),
        }
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case(DataType::null(), "null")]
    #[case(DataType::boolean(), "boolean")]
    #[case(DataType::int8(), "int8")]
    #[case(DataType::int16(), "int16")]
    #[case(DataType::int32(), "int32")]
    #[case(DataType::int64(), "int64")]
    #[case(DataType::int128(), "int128")]
    #[case(DataType::uint8(), "uint8")]
    #[case(DataType::uint16(), "uint16")]
    #[case(DataType::uint32(), "uint32")]
    #[case(DataType::uint64(), "uint64")]
    #[case(DataType::uint128(), "uint128")]
    #[case(DataType::float32(), "float32")]
    #[case(DataType::float64(), "float64")]
    #[case(DataType::time(), "time")]
    #[case(DataType::time_ns(), "time_ns")]
    #[case(DataType::time_tz(), "timetz")]
    #[case(DataType::date(), "date")]
    #[case(DataType::timestamp_tz(), "timestamptz")]
    #[case(DataType::timestamp_tz_ns(), "timestamptz_ns")]
    #[case(DataType::interval(), "interval")]
    #[case(DataType::varchar(), "varchar")]
    #[case(DataType::blob(), "blob")]
    #[case(DataType::json(), "json")]
    #[case(DataType::variant(), "variant")]
    #[case(DataType::geometry(), "geometry")]
    #[case(DataType::uuid(), "uuid")]
    fn test_primitive_display(#[case] dtype: DataType, #[case] expected: &str) {
        assert_eq!(dtype.to_string(), expected);
    }

    #[rstest]
    #[case(DataType::decimal(10, 2), "decimal(10, 2)")]
    #[case(DataType::decimal(38, 0), "decimal(38, 0)")]
    fn test_decimal_display(#[case] dtype: DataType, #[case] expected: &str) {
        assert_eq!(dtype.to_string(), expected);
    }

    #[rstest]
    #[case(TimestampPrecision::Seconds, "timestamp_s")]
    #[case(TimestampPrecision::Milliseconds, "timestamp_ms")]
    #[case(TimestampPrecision::Microseconds, "timestamp")]
    #[case(TimestampPrecision::Nanoseconds, "timestamp_ns")]
    fn test_timestamp_display(#[case] precision: TimestampPrecision, #[case] expected: &str) {
        assert_eq!(DataType::timestamp(precision).to_string(), expected);
    }

    #[test]
    fn test_nested_display() {
        assert_eq!(DataType::list(DataType::int32()).to_string(), "list");
        assert_eq!(
            DataType::struct_(vec![Column::new("a".into(), DataType::int32())]).to_string(),
            "struct"
        );
        assert_eq!(
            DataType::map(DataType::varchar(), DataType::int32()).to_string(),
            "map"
        );
    }

    #[rstest]
    #[case(DataType::boolean(), false)]
    #[case(DataType::int32(), false)]
    #[case(DataType::varchar(), false)]
    #[case(DataType::list(DataType::int32()), true)]
    #[case(DataType::struct_(vec![Column::new("a".into(), DataType::int32())]), true)]
    #[case(DataType::map(DataType::varchar(), DataType::int32()), true)]
    fn test_is_nested(#[case] dtype: DataType, #[case] expected: bool) {
        assert_eq!(dtype.is_nested(), expected);
    }

    #[rstest]
    #[case(DataType::int8(), DataType::int64(), true)]
    #[case(DataType::null(), DataType::varchar(), true)]
    #[case(DataType::null(), DataType::variant(), false)]
    #[case(DataType::null(), DataType::list(DataType::int32()), false)]
    fn test_can_promote_to(
        #[case] source: DataType,
        #[case] target: DataType,
        #[case] expected: bool,
    ) {
        assert_eq!(source.can_promote_to(&target), expected);
    }

    #[rstest]
    #[case(DataType::int32(), SpecVersion::V1_0, true)]
    #[case(DataType::list(DataType::int32()), SpecVersion::V1_0, true)]
    #[case(DataType::variant(), SpecVersion::V1_0, false)]
    #[case(DataType::list(DataType::variant()), SpecVersion::V1_0, false)]
    #[case(
        DataType::struct_(vec![Column::new("v".into(), DataType::variant())]),
        SpecVersion::V1_0,
        false
    )]
    #[case(
        DataType::map(DataType::varchar(), DataType::variant()),
        SpecVersion::V1_0,
        false
    )]
    #[case(DataType::geometry(), SpecVersion::V1_0, false)]
    #[case(DataType::list(DataType::geometry()), SpecVersion::V1_0, false)]
    #[case(
        DataType::struct_(vec![Column::new("g".into(), DataType::geometry())]),
        SpecVersion::V1_0,
        false
    )]
    #[case(
        DataType::map(DataType::varchar(), DataType::geometry()),
        SpecVersion::V1_0,
        false
    )]
    #[case(
        DataType::map(DataType::geometry(), DataType::int32()),
        SpecVersion::V1_0,
        false
    )]
    #[case(DataType::variant(), SpecVersion::V1_1, true)]
    #[case(DataType::list(DataType::variant()), SpecVersion::V1_1, true)]
    #[case(
        DataType::struct_(vec![Column::new("v".into(), DataType::variant())]),
        SpecVersion::V1_1,
        true
    )]
    #[case(
        DataType::map(DataType::varchar(), DataType::variant()),
        SpecVersion::V1_1,
        true
    )]
    #[case(DataType::geometry(), SpecVersion::V1_1, false)]
    #[case(DataType::list(DataType::geometry()), SpecVersion::V1_1, false)]
    fn test_supports_data_inlining(
        #[case] dtype: DataType,
        #[case] version: SpecVersion,
        #[case] expected: bool,
    ) {
        assert_eq!(dtype.supports_data_inlining(version), expected);
    }

    #[rstest]
    #[case(DataType::int32(), SpecVersion::V1_0, "the int32 type")]
    #[case(
        DataType::list(DataType::int32()),
        SpecVersion::V1_0,
        "the list[int32] type"
    )]
    #[case(DataType::null(), SpecVersion::V1_1, "the null type")]
    #[case(
        DataType::list(DataType::null()),
        SpecVersion::V1_1,
        "the list[null] type"
    )]
    #[case(DataType::time_ns(), SpecVersion::V1_1, "the time_ns type")]
    #[case(
        DataType::list(DataType::timestamp_tz_ns()),
        SpecVersion::V1_1,
        "the list[timestamptz_ns] type"
    )]
    #[case(
        DataType::struct_(vec![
            Column::new("a".into(), DataType::int32()),
            Column::new("b".into(), DataType::map(DataType::int32(), DataType::null())),
        ]),
        SpecVersion::V1_1,
        "the struct[a: int32, b: map[int32, null]] type"
    )]
    fn test_versioned_feature(
        #[case] dtype: DataType,
        #[case] since: SpecVersion,
        #[case] description: &str,
    ) {
        assert_eq!(dtype.since(), since);
        assert_eq!(dtype.describe(), description);
    }

    #[test]
    fn test_list_wraps_in_element_column() {
        let dtype = DataType::list(DataType::int32());
        match dtype {
            DataType::List(inner) => {
                assert_eq!(inner.name, "element");
                assert_eq!(inner.dtype, DataType::int32());
            }
            _ => panic!("expected List"),
        }
    }

    #[test]
    fn test_map_wraps_in_key_value_columns() {
        let dtype = DataType::map(DataType::varchar(), DataType::int32());
        match dtype {
            DataType::Map(key, value) => {
                assert_eq!(key.name, "key");
                assert_eq!(key.dtype, DataType::varchar());
                assert_eq!(value.name, "value");
                assert_eq!(value.dtype, DataType::int32());
            }
            _ => panic!("expected Map"),
        }
    }

    #[test]
    fn test_timestamp_precision_default_is_microseconds() {
        assert_eq!(
            TimestampPrecision::default(),
            TimestampPrecision::Microseconds
        );
    }

    #[test]
    fn test_decimal_constructor() {
        assert_eq!(
            DataType::decimal(15, 4),
            DataType::Decimal {
                precision: 15,
                scale: 4
            }
        );
    }
}
