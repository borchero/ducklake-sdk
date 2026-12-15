use std::sync::Arc;

use arrow_schema::Field;
use itertools::Itertools;

use super::nested::*;
use super::primitive::*;
pub(super) use super::{ArrayAppender, TypeDecoder};
use crate::{DataType, DucklakeResult, TimestampPrecision};

pub(in crate::store::sql::db) fn make_array_appender<D: TypeDecoder>(
    field: &Field,
) -> DucklakeResult<Box<dyn ArrayAppender<D>>> {
    let column = crate::Column::try_from(field)?;
    let appender: Box<dyn ArrayAppender<D>> = match &column.dtype {
        DataType::Null => Box::new(NullArrayAppender::default()),
        DataType::Boolean => Box::new(BooleanArrayAppender::new()),
        DataType::Int8 => Box::new(Int8ArrayAppender::new()),
        DataType::Int16 => Box::new(Int16ArrayAppender::new()),
        DataType::Int32 => Box::new(Int32ArrayAppender::new()),
        DataType::Int64 => Box::new(Int64ArrayAppender::new()),
        DataType::Int128 => Box::new(Int128ArrayAppender::new()),
        DataType::UInt8 => Box::new(UInt8ArrayAppender::new()),
        DataType::UInt16 => Box::new(UInt16ArrayAppender::new()),
        DataType::UInt32 => Box::new(UInt32ArrayAppender::new()),
        DataType::UInt64 => Box::new(UInt64ArrayAppender::new()),
        DataType::UInt128 => Box::new(UInt128ArrayAppender::new()),
        DataType::Float32 => Box::new(Float32ArrayAppender::new()),
        DataType::Float64 => Box::new(Float64ArrayAppender::new()),
        DataType::Decimal { precision, scale } => {
            Box::new(DecimalArrayAppender::new(*precision, *scale as i8)?)
        }
        DataType::Date => Box::new(DateArrayAppender::new()),
        DataType::Time => Box::new(TimeArrayAppender::new()),
        DataType::TimeNs => Box::new(TimeNsArrayAppender::new()),
        DataType::TimeTz => Box::new(TimeTzArrayAppender::new()),
        DataType::Timestamp { precision } => match precision {
            TimestampPrecision::Seconds => Box::new(TimestampSecondArrayAppender::new()),
            TimestampPrecision::Milliseconds => Box::new(TimestampMillisecondArrayAppender::new()),
            TimestampPrecision::Microseconds => Box::new(TimestampMicrosecondArrayAppender::new()),
            TimestampPrecision::Nanoseconds => Box::new(TimestampNanosecondArrayAppender::new()),
        },
        DataType::TimestampTz => Box::new(TimestampTzArrayAppender::new()),
        DataType::TimestampTzNs => Box::new(TimestampTzNsArrayAppender::new()),
        DataType::Interval => Box::new(IntervalArrayAppender::new()),
        DataType::Varchar => Box::new(StringViewArrayAppender::new()),
        DataType::Blob => Box::new(LargeBinaryArrayAppender::new()),
        DataType::Json => Box::new(StringViewArrayAppender::new()),
        DataType::Variant => Box::new(VariantArrayAppender::new(field)),
        DataType::Geometry => {
            return Err(crate::DucklakeError::UnsupportedArrowDataType(format!(
                "{} inline data",
                column.dtype
            )));
        }
        DataType::Uuid => Box::new(UuidArrayAppender::new()),
        DataType::List(inner) => Box::new(LargeListArrayAppender::<D>::new(Arc::new(
            inner.to_arrow_field(),
        ))?),
        DataType::Struct(fields) => Box::new(StructArrayAppender::<D>::new(
            &fields
                .iter()
                .map(|f| f.to_arrow_field())
                .collect_vec()
                .into(),
        )?),
        DataType::Map(_, _) => {
            let arrow_schema::DataType::Map(entries, _) = field.data_type() else {
                unreachable!("maps are represented as Arrow maps")
            };
            Box::new(MapArrayAppender::<D>::new(entries.clone())?)
        }
    };
    Ok(appender)
}
