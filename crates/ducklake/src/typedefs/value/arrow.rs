use std::sync::Arc;

use arrow_array::*;
use arrow_schema::TimeUnit;

use super::Value;
use crate::io::arrow::conversion::{IntoPhysical, IntoPhysicalWithContext};
use crate::{Column, DataType, DucklakeError, DucklakeResult};

impl Value {
    pub(crate) fn broadcast(&self, dtype: &DataType, len: usize) -> DucklakeResult<ArrayRef> {
        // Build one scalar first, so view arrays share large default strings across all rows.
        let scalar: ArrayRef = match self {
            Value::Boolean(v) => Arc::new(BooleanArray::from(vec![*v])),
            Value::Int8(v) => Arc::new(Int8Array::from_value(*v, 1)),
            Value::Int16(v) => Arc::new(Int16Array::from_value(*v, 1)),
            Value::Int32(v) => Arc::new(Int32Array::from_value(*v, 1)),
            Value::Int64(v) => Arc::new(Int64Array::from_value(*v, 1)),
            Value::UInt8(v) => Arc::new(UInt8Array::from_value(*v, 1)),
            Value::UInt16(v) => Arc::new(UInt16Array::from_value(*v, 1)),
            Value::UInt32(v) => Arc::new(UInt32Array::from_value(*v, 1)),
            Value::UInt64(v) => Arc::new(UInt64Array::from_value(*v, 1)),
            Value::Float32(v) => Arc::new(Float32Array::from_value(*v, 1)),
            Value::Float64(v) => Arc::new(Float64Array::from_value(*v, 1)),
            Value::Int128(v) => Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::once(
                v.into_physical(),
            ))?),
            Value::UInt128(v) => Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::once(
                v.into_physical(),
            ))?),
            Value::TimeTz(v) => Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::once(
                v.clone().into_physical(),
            ))?),
            Value::Uuid(v) => Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::once(
                v.into_physical(),
            ))?),
            Value::Decimal(v) => Arc::new(
                Decimal128Array::from_value(v.mantissa(), 1)
                    .with_precision_and_scale(38, v.scale() as i8)?,
            ),
            Value::Date(v) => Arc::new(Date32Array::from_value(v.into_physical(), 1)),
            // NOTE: Times are built with nanosecond precision and cast to the target precision.
            Value::Time(v) => Arc::new(Time64NanosecondArray::from_value(
                v.into_physical_with_context(&TimeUnit::Nanosecond),
                1,
            )),
            Value::Timestamp(v) => {
                let DataType::Timestamp { precision } = dtype else {
                    return Err(DucklakeError::SchemaError(
                        "timestamp default requires a timestamp column".into(),
                    ));
                };
                Arc::new(Int64Array::from_value(
                    v.into_physical_with_context(&(*precision).into()),
                    1,
                ))
            }
            Value::TimestampTz(v) => {
                let unit = match dtype {
                    DataType::TimestampTz => TimeUnit::Microsecond,
                    DataType::TimestampTzNs => TimeUnit::Nanosecond,
                    _ => {
                        return Err(DucklakeError::SchemaError(
                            "timestamptz default requires a timestamptz column".into(),
                        ));
                    }
                };
                Arc::new(Int64Array::from_value(
                    v.naive_utc().into_physical_with_context(&unit),
                    1,
                ))
            }
            Value::Interval(v) => Arc::new(IntervalMonthDayNanoArray::from_value(
                v.clone().into_physical(),
                1,
            )),
            Value::Varchar(v) | Value::Json(v) => {
                Arc::new(StringViewArray::from(vec![v.as_str()]))
            }
            Value::Blob(v) => Arc::new(LargeBinaryArray::from_iter_values([v.as_slice()])),
            Value::List(_) | Value::Struct(_) | Value::Map(_) => {
                return Err(DucklakeError::SchemaError(
                    "nested literal defaults are unsupported".into(),
                ));
            }
        };

        // Build the final array
        let field = Column::new(String::new(), dtype.clone()).to_arrow_field();
        let scalar = arrow_cast::cast_with_options(
            &scalar,
            field.data_type(),
            &arrow_cast::CastOptions {
                safe: false,
                ..Default::default()
            },
        )?;
        Ok(arrow_select::take::take(
            scalar.as_ref(),
            &UInt32Array::from_value(0, len),
            None,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::decimal(DataType::Decimal { precision: 6, scale: 2 }, Value::Decimal(rust_decimal::Decimal::new(123, 1)))]
    #[case::timestamp(DataType::Timestamp { precision: crate::TimestampPrecision::Nanoseconds }, Value::Timestamp(chrono::DateTime::from_timestamp(-123, 456_789).unwrap().naive_utc()))]
    #[case::time(DataType::Time, Value::Time(chrono::NaiveTime::from_hms_micro_opt(1, 2, 3, 456_789).unwrap()))]
    #[case::time_ns(DataType::TimeNs, Value::Time(chrono::NaiveTime::from_hms_nano_opt(1, 2, 3, 456_789_123).unwrap()))]
    #[case::timestamp_tz(DataType::TimestampTz, Value::TimestampTz(chrono::DateTime::from_timestamp(253_402_300_799, 999_999_000).unwrap()))]
    #[case::timestamp_tz_ns(DataType::TimestampTzNs, Value::TimestampTz(chrono::DateTime::from_timestamp(-123, 456_789_123).unwrap()))]
    #[case::string(DataType::Varchar, Value::Varchar("a default string longer than twelve bytes".into()))]
    fn broadcast_defaults(#[case] dtype: DataType, #[case] value: Value) {
        // Arrange
        let field = Column::new("x".into(), dtype.clone()).to_arrow_field();

        // Act
        let array = value.broadcast(&dtype, 3).unwrap();

        // Assert
        assert_eq!(array.len(), 3);
        assert_eq!(array.data_type(), field.data_type());
        assert_eq!(
            crate::io::arrow::aggregate::find_min(&dtype, &array),
            Some(value)
        );
    }
}
