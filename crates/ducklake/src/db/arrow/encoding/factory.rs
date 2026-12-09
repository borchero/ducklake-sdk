use arrow_array::ArrayRef;

use super::nested::*;
use super::primitive::*;
use super::{ArrayExtractor, TypeEncoder};
use crate::{Column, DataType, DucklakeResult, TimestampPrecision};

pub(in crate::db) fn make_column_encoder<E: TypeEncoder>(
    column: &Column,
    array: ArrayRef,
) -> DucklakeResult<Box<dyn ArrayExtractor<E>>> {
    let encoder: Box<dyn ArrayExtractor<E>> = match &column.dtype {
        DataType::Null => Box::new(NullArrayExtractor),
        DataType::Boolean => Box::new(BooleanArrayExtractor::new(&array)),
        DataType::Int8 => Box::new(Int8ArrayExtractor::new(&array)),
        DataType::Int16 => Box::new(Int16ArrayExtractor::new(&array)),
        DataType::Int32 => Box::new(Int32ArrayExtractor::new(&array)),
        DataType::Int64 => Box::new(Int64ArrayExtractor::new(&array)),
        DataType::Int128 => Box::new(Int128ArrayExtractor::new(&array)),
        DataType::UInt8 => Box::new(UInt8ArrayExtractor::new(&array)),
        DataType::UInt16 => Box::new(UInt16ArrayExtractor::new(&array)),
        DataType::UInt32 => Box::new(UInt32ArrayExtractor::new(&array)),
        DataType::UInt64 => Box::new(UInt64ArrayExtractor::new(&array)),
        DataType::UInt128 => Box::new(UInt128ArrayExtractor::new(&array)),
        DataType::Float32 => Box::new(Float32ArrayExtractor::new(&array)),
        DataType::Float64 => Box::new(Float64ArrayExtractor::new(&array)),
        DataType::Decimal {
            precision: _,
            scale,
        } => Box::new(DecimalArrayExtractor::new(&array, *scale)),
        DataType::Date => Box::new(DateArrayExtractor::new(&array)),
        DataType::Time => Box::new(TimeArrayExtractor::new(&array)),
        DataType::TimeNs => Box::new(TimeNsArrayExtractor::new(&array)),
        DataType::TimeTz => Box::new(TimeTzArrayExtractor::new(&array)),
        DataType::Timestamp { precision } => {
            use TimestampPrecision::*;
            match precision {
                Seconds => Box::new(TimestampSecondArrayExtractor::new(&array)),
                Milliseconds => Box::new(TimestampMillisecondArrayExtractor::new(&array)),
                Microseconds => Box::new(TimestampMicrosecondArrayExtractor::new(&array)),
                Nanoseconds => Box::new(TimestampNanosecondArrayExtractor::new(&array)),
            }
        }
        DataType::TimestampTz => Box::new(TimestampTzArrayExtractor::new(&array)),
        DataType::TimestampTzNs => Box::new(TimestampTzNsArrayExtractor::new(&array)),
        DataType::Interval => Box::new(IntervalArrayExtractor::new(&array)),
        DataType::Varchar => Box::new(StringArrayExtractor::new(&array)),
        DataType::Blob => Box::new(BinaryArrayExtractor::new(&array)),
        DataType::Json => Box::new(StringArrayExtractor::new(&array)),
        DataType::Variant => Box::new(VariantArrayExtractor::new(&array)),
        DataType::Geometry => {
            return Err(crate::DucklakeError::UnsupportedArrowDataType(format!(
                "{} inline data",
                column.dtype
            )));
        }
        DataType::Uuid => Box::new(UuidArrayExtractor::new(&array)),
        DataType::List(inner) => Box::new(LargeListArrayExtractor::<E>::new(&array, inner)?),
        DataType::Struct(fields) => Box::new(StructArrayExtractor::<E>::new(&array, fields)?),
        DataType::Map(key, value) => Box::new(MapArrayExtractor::<E>::new(&array, key, value)?),
    };
    Ok(encoder)
}
