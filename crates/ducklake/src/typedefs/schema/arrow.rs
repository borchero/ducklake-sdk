use std::sync::Arc;

use arrow_schema::{
    DataType as ArrowDataType,
    Field as ArrowField,
    Schema as ArrowSchema,
    TimeUnit as ArrowTimeUnit,
    extension,
};
use itertools::Itertools;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use super::{Column, ColumnDefault, DataType, Schema, TimestampPrecision};
use crate::DucklakeError;

/* ------------------------------------------- SCHEMA ------------------------------------------ */

impl Schema {
    pub(crate) fn to_arrow(&self) -> ArrowSchema {
        let fields = self
            .columns
            .values()
            .map(|col| col.to_arrow_field())
            .collect_vec();
        ArrowSchema::new(fields)
    }
}

/* -------------------------------------- COLUMN -> ARROW -------------------------------------- */

impl Column {
    pub fn to_arrow_field(&self) -> ArrowField {
        self.to_arrow_field_with(&Column::to_arrow_field)
    }

    #[doc(hidden)]
    pub fn to_arrow_field_with(
        &self,
        convert_child: &impl Fn(&Column) -> ArrowField,
    ) -> ArrowField {
        const PARQUET_FIELD_ID_KEY: &str = "PARQUET:field_id";

        let data_type = match &self.dtype {
            DataType::Null => ArrowDataType::Null,
            DataType::Boolean => ArrowDataType::Boolean,
            DataType::Int8 => ArrowDataType::Int8,
            DataType::Int16 => ArrowDataType::Int16,
            DataType::Int32 => ArrowDataType::Int32,
            DataType::Int64 => ArrowDataType::Int64,
            DataType::Int128 => ArrowDataType::FixedSizeBinary(16),
            DataType::UInt8 => ArrowDataType::UInt8,
            DataType::UInt16 => ArrowDataType::UInt16,
            DataType::UInt32 => ArrowDataType::UInt32,
            DataType::UInt64 => ArrowDataType::UInt64,
            DataType::UInt128 => ArrowDataType::FixedSizeBinary(16),
            DataType::Float32 => ArrowDataType::Float32,
            DataType::Float64 => ArrowDataType::Float64,
            DataType::Decimal { precision, scale } => {
                ArrowDataType::Decimal128(*precision, *scale as i8)
            }
            DataType::Time => ArrowDataType::Time64(ArrowTimeUnit::Microsecond),
            DataType::TimeNs => ArrowDataType::Time64(ArrowTimeUnit::Nanosecond),
            DataType::TimeTz => ArrowDataType::FixedSizeBinary(8),
            DataType::Date => ArrowDataType::Date32,
            DataType::Timestamp { precision } => {
                ArrowDataType::Timestamp((*precision).into(), None)
            }
            DataType::TimestampTz => {
                ArrowDataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into()))
            }
            DataType::TimestampTzNs => {
                ArrowDataType::Timestamp(ArrowTimeUnit::Nanosecond, Some("UTC".into()))
            }
            DataType::Interval => {
                ArrowDataType::Interval(arrow_schema::IntervalUnit::MonthDayNano)
            }
            DataType::Varchar => ArrowDataType::Utf8View,
            DataType::Blob | DataType::Geometry => ArrowDataType::LargeBinary,
            DataType::Json => ArrowDataType::Utf8View,
            DataType::Variant => ArrowDataType::Struct(
                vec![
                    ArrowField::new("metadata", ArrowDataType::Binary, false),
                    ArrowField::new("value", ArrowDataType::Binary, true),
                ]
                .into(),
            ),
            DataType::Uuid => ArrowDataType::FixedSizeBinary(16),
            DataType::List(inner) => ArrowDataType::LargeList(Arc::new(convert_child(inner))),
            DataType::Struct(fields) => {
                let fields = fields.iter().map(convert_child).collect();
                ArrowDataType::Struct(fields)
            }
            DataType::Map(key, value) => {
                // NOTE: Arrow requires map keys to be non-nullable while DuckLake does not
                //  prevent null keys in its catalog.
                let entries = ArrowField::new_struct(
                    "entries",
                    vec![
                        convert_child(key).with_nullable(false),
                        convert_child(value),
                    ],
                    false,
                );
                ArrowDataType::Map(Arc::new(entries), false)
            }
        };

        let field = {
            let field = ArrowField::new(&self.name, data_type, self.nullable);
            match &self.dtype {
                DataType::Int128 => {
                    field.with_extension_type(extension::Opaque::new("hugeint", "DuckLake"))
                }
                DataType::UInt128 => {
                    field.with_extension_type(extension::Opaque::new("uhugeint", "DuckLake"))
                }
                DataType::TimeTz => {
                    field.with_extension_type(extension::Opaque::new("time_tz", "DuckLake"))
                }
                DataType::Json => field.with_extension_type(extension::Json::default()),
                DataType::Variant => {
                    field.with_metadata([("ARROW:extension:name", "arrow.parquet.variant")])
                }
                DataType::Geometry => field.with_metadata([
                    ("ARROW:extension:name", "geoarrow.wkb"),
                    ("ARROW:extension:metadata", "{}"),
                ]),
                DataType::Uuid => field.with_extension_type(extension::Uuid),
                _ => field,
            }
        };
        if let Some(field_id) = self.field_id {
            let mut metadata = field.metadata().clone();
            metadata.insert(PARQUET_FIELD_ID_KEY.to_string(), field_id.to_string());
            field.with_metadata(metadata)
        } else {
            field
        }
    }
}

impl From<TimestampPrecision> for ArrowTimeUnit {
    fn from(precision: TimestampPrecision) -> Self {
        match precision {
            TimestampPrecision::Seconds => ArrowTimeUnit::Second,
            TimestampPrecision::Milliseconds => ArrowTimeUnit::Millisecond,
            TimestampPrecision::Microseconds => ArrowTimeUnit::Microsecond,
            TimestampPrecision::Nanoseconds => ArrowTimeUnit::Nanosecond,
        }
    }
}

/* -------------------------------------- ARROW -> COLUMN -------------------------------------- */

impl Column {
    #[doc(hidden)]
    pub fn try_from_arrow_field_with(
        field: &ArrowField,
        convert_child: &impl Fn(&ArrowField) -> Result<Column, DucklakeError>,
    ) -> Result<Self, DucklakeError> {
        let dtype = match field.data_type() {
            ArrowDataType::Null => Ok(DataType::null()),
            ArrowDataType::Boolean => Ok(DataType::boolean()),
            ArrowDataType::Int8 => Ok(DataType::int8()),
            ArrowDataType::Int16 => Ok(DataType::int16()),
            ArrowDataType::Int32 => Ok(DataType::int32()),
            ArrowDataType::Int64 => Ok(DataType::int64()),
            ArrowDataType::UInt8 => Ok(DataType::uint8()),
            ArrowDataType::UInt16 => Ok(DataType::uint16()),
            ArrowDataType::UInt32 => Ok(DataType::uint32()),
            ArrowDataType::UInt64 => Ok(DataType::uint64()),
            ArrowDataType::Float32 => Ok(DataType::float32()),
            ArrowDataType::Float64 => Ok(DataType::float64()),
            ArrowDataType::Decimal128(precision, scale) => {
                Ok(DataType::decimal(*precision, *scale as u8))
            }
            ArrowDataType::Date32 => Ok(DataType::date()),
            ArrowDataType::Time64(ArrowTimeUnit::Microsecond) => Ok(DataType::time()),
            ArrowDataType::Time64(ArrowTimeUnit::Nanosecond) => Ok(DataType::time_ns()),
            ArrowDataType::FixedSizeBinary(8)
                if field.try_extension_type::<extension::Opaque>().is_ok() =>
            {
                Ok(DataType::time_tz())
            }
            ArrowDataType::Timestamp(time_unit, None) => {
                let precision = match time_unit {
                    ArrowTimeUnit::Second => TimestampPrecision::Seconds,
                    ArrowTimeUnit::Millisecond => TimestampPrecision::Milliseconds,
                    ArrowTimeUnit::Microsecond => TimestampPrecision::Microseconds,
                    ArrowTimeUnit::Nanosecond => TimestampPrecision::Nanoseconds,
                };
                Ok(DataType::timestamp(precision))
            }
            ArrowDataType::Timestamp(ArrowTimeUnit::Microsecond, Some(_)) => {
                Ok(DataType::timestamp_tz())
            }
            ArrowDataType::Timestamp(ArrowTimeUnit::Nanosecond, Some(_)) => {
                Ok(DataType::timestamp_tz_ns())
            }
            ArrowDataType::Interval(_) => Ok(DataType::interval()),
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
                if field.try_extension_type::<extension::Json>().is_ok() {
                    Ok(DataType::json())
                } else {
                    Ok(DataType::varchar())
                }
            }
            ArrowDataType::Binary | ArrowDataType::LargeBinary | ArrowDataType::BinaryView => {
                if field.extension_type_name() == Some("geoarrow.wkb") {
                    Ok(DataType::geometry())
                } else {
                    Ok(DataType::blob())
                }
            }
            ArrowDataType::FixedSizeBinary(16)
                if field.try_extension_type::<extension::Opaque>().is_ok() =>
            {
                match field.try_extension_type::<extension::Opaque>()?.type_name() {
                    "hugeint" => Ok(DataType::int128()),
                    "uhugeint" => Ok(DataType::uint128()),
                    other => Err(DucklakeError::UnsupportedArrowDataType(other.to_string())),
                }
            }
            ArrowDataType::FixedSizeBinary(16)
                if field.try_extension_type::<extension::Uuid>().is_ok() =>
            {
                Ok(DataType::uuid())
            }
            ArrowDataType::List(inner) | ArrowDataType::LargeList(inner) => {
                let mut inner_type = convert_child(inner)?;
                inner_type.name = "element".to_string();
                Ok(DataType::List(Box::new(inner_type)))
            }
            ArrowDataType::Struct(_)
                if field
                    .metadata()
                    .get("ARROW:extension:name")
                    .map(String::as_str)
                    == Some("arrow.parquet.variant") =>
            {
                Ok(DataType::variant())
            }
            ArrowDataType::Struct(fields) => Ok(DataType::struct_(
                fields
                    .iter()
                    .map(|field| convert_child(field))
                    .try_collect()?,
            )),
            ArrowDataType::Map(entries, _) => {
                let ArrowDataType::Struct(fields) = entries.data_type() else {
                    panic!("map entries field must have a struct data type")
                };
                // NOTE: Arrow requires map keys to be non-nullable. Like DuckDB, the SDK
                //  nonetheless records map keys as nullable in the catalog.
                let key_type = Column {
                    nullable: true,
                    ..convert_child(&fields[0])?
                };
                let value_type = convert_child(&fields[1])?;
                Ok(DataType::Map(Box::new(key_type), Box::new(value_type)))
            }
            other => Err(DucklakeError::UnsupportedArrowDataType(format!(
                "{other:?}"
            ))),
        }?;
        Ok(Column {
            name: field.name().clone(),
            dtype,
            nullable: field.is_nullable(),
            tags: Default::default(),
            initial_default: None,
            default_value: ColumnDefault::Literal(None),
            field_id: field
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .and_then(|id_str| id_str.parse().ok()),
        })
    }
}

impl TryFrom<&ArrowField> for Column {
    type Error = DucklakeError;

    fn try_from(field: &ArrowField) -> Result<Self, Self::Error> {
        Self::try_from_arrow_field_with(field, &|field| Column::try_from(field))
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::time(DataType::time())]
    #[case::time_ns(DataType::time_ns())]
    #[case::timestamp_tz(DataType::timestamp_tz())]
    #[case::timestamp_tz_ns(DataType::timestamp_tz_ns())]
    fn test_temporal_arrow_field_roundtrip(#[case] dtype: DataType) {
        // Arrange
        let column = Column::new("t".into(), dtype);

        // Act
        let parsed = Column::try_from(&column.to_arrow_field()).unwrap();

        // Assert
        assert_eq!(parsed, column);
    }

    #[test]
    fn test_variant_arrow_field_roundtrip() {
        let column = Column::new("payload".into(), DataType::Variant).field_id(Some(7));

        let field = column.to_arrow_field();
        let parsed = Column::try_from(&field).unwrap();
        let parquet_schema = parquet::arrow::ArrowSchemaConverter::new()
            .convert(&ArrowSchema::new(vec![field.clone()]))
            .unwrap();

        assert_eq!(
            field.metadata().get("ARROW:extension:name").unwrap(),
            "arrow.parquet.variant"
        );
        assert_eq!(
            field.metadata().get(PARQUET_FIELD_ID_META_KEY).unwrap(),
            "7"
        );
        let ArrowDataType::Struct(fields) = field.data_type() else {
            panic!("expected VARIANT storage struct")
        };
        assert!(!fields[0].is_nullable());
        assert!(fields[1].is_nullable());
        assert!(matches!(
            parquet_schema.root_schema().get_fields()[0]
                .get_basic_info()
                .logical_type_ref(),
            Some(parquet::basic::LogicalType::Variant(_))
        ));
        assert_eq!(parsed, column);
    }

    #[test]
    fn test_geometry_arrow_field_roundtrip() {
        let column = Column::new("shape".into(), DataType::geometry()).field_id(Some(7));

        let field = column.to_arrow_field();
        let parsed = Column::try_from(&field).unwrap();
        let parquet_schema = parquet::arrow::ArrowSchemaConverter::new()
            .convert(&ArrowSchema::new(vec![field.clone()]))
            .unwrap();

        assert_eq!(field.extension_type_name(), Some("geoarrow.wkb"));
        assert_eq!(field.data_type(), &ArrowDataType::LargeBinary);
        assert!(matches!(
            parquet_schema.root_schema().get_fields()[0]
                .get_basic_info()
                .logical_type_ref(),
            Some(parquet::basic::LogicalType::Geometry(_))
        ));
        assert_eq!(parsed, column);
    }

    #[rstest]
    #[case(ArrowDataType::Binary)]
    #[case(ArrowDataType::LargeBinary)]
    #[case(ArrowDataType::BinaryView)]
    fn test_parse_geometry_arrow_field(#[case] storage_type: ArrowDataType) {
        let binary = ArrowField::new("shape", storage_type, true);
        let geometry = binary
            .clone()
            .with_metadata([("ARROW:extension:name", "geoarrow.wkb")]);

        assert_eq!(
            Column::try_from(&geometry).unwrap().dtype,
            DataType::geometry()
        );
        assert_eq!(Column::try_from(&binary).unwrap().dtype, DataType::blob());
    }
}
