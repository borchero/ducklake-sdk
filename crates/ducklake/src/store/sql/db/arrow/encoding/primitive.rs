use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_schema::TimeUnit;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use rust_decimal::Decimal;
use sqlx::Arguments;
use uuid::Uuid;

use super::{ArrayExtractor, TypeEncoder};
use crate::DucklakeResult;
use crate::io::arrow::conversion::{IntoLogical, IntoLogicalWithContext};
use crate::primitives::{Interval, TimeWithTimezone};
use crate::spec::literals;
use crate::store::sql::db::encode_error;

macro_rules! impl_array_extractor {
    ($name:ident, $encode_fn:ident, $value_ty:ty) => {
        impl $name {
            #[inline]
            fn option_value(&self, row_idx: usize) -> Option<$value_ty> {
                if self.array.is_null(row_idx) {
                    None
                } else {
                    Some(self.value(row_idx))
                }
            }
        }

        impl<E: TypeEncoder> ArrayExtractor<E> for $name {
            fn extract(&self, args: &mut E::Arguments, row_idx: usize) -> DucklakeResult<()> {
                let value = E::$encode_fn(self.option_value(row_idx));
                args.add(value).map_err(encode_error)?;
                Ok(())
            }

            fn extract_text(&self, row_idx: usize) -> Option<String> {
                self.option_value(row_idx)
                    .map(|v| literals::Literal::format(&v))
            }
        }
    };
}

/* ----------------------------------------- PRIMITIVES ---------------------------------------- */

macro_rules! primitive_extractor {
    ($name:ident, $array:ty, $value_ty:ty, $encode_fn:ident) => {
        pub(in crate::store::sql::db) struct $name {
            array: $array,
        }

        impl $name {
            pub(in crate::store::sql::db) fn new(array: &ArrayRef) -> Self {
                Self {
                    array: array.as_any().downcast_ref::<$array>().unwrap().clone(),
                }
            }

            #[inline]
            fn value(&self, row_idx: usize) -> $value_ty {
                self.array.value(row_idx).into_logical()
            }
        }

        impl_array_extractor!($name, $encode_fn, $value_ty);
    };
}

primitive_extractor! {BooleanArrayExtractor, arrow_array::BooleanArray, bool, encode_bool}
primitive_extractor! {Int8ArrayExtractor, arrow_array::Int8Array, i8, encode_i8}
primitive_extractor! {Int16ArrayExtractor, arrow_array::Int16Array, i16, encode_i16}
primitive_extractor! {Int32ArrayExtractor, arrow_array::Int32Array, i32, encode_i32}
primitive_extractor! {Int64ArrayExtractor, arrow_array::Int64Array, i64, encode_i64}
primitive_extractor! {UInt8ArrayExtractor, arrow_array::UInt8Array, u8, encode_u8}
primitive_extractor! {UInt16ArrayExtractor, arrow_array::UInt16Array, u16, encode_u16}
primitive_extractor! {UInt32ArrayExtractor, arrow_array::UInt32Array, u32, encode_u32}
primitive_extractor! {UInt64ArrayExtractor, arrow_array::UInt64Array, u64, encode_u64}
primitive_extractor! {Float32ArrayExtractor, arrow_array::Float32Array, f32, encode_f32}
primitive_extractor! {Float64ArrayExtractor, arrow_array::Float64Array, f64, encode_f64}
primitive_extractor! {Int128ArrayExtractor, arrow_array::FixedSizeBinaryArray, i128, encode_i128}
primitive_extractor! {UInt128ArrayExtractor, arrow_array::FixedSizeBinaryArray, u128, encode_u128}
primitive_extractor! {TimeTzArrayExtractor, arrow_array::FixedSizeBinaryArray, TimeWithTimezone, encode_time_tz}
primitive_extractor! {DateArrayExtractor, arrow_array::Date32Array, NaiveDate, encode_date}
primitive_extractor! {TimestampTzArrayExtractor, arrow_array::TimestampMicrosecondArray, DateTime<Utc>, encode_timestamp_tz}
primitive_extractor! {IntervalArrayExtractor, arrow_array::IntervalMonthDayNanoArray, Interval, encode_interval}
primitive_extractor! {UuidArrayExtractor, arrow_array::FixedSizeBinaryArray, Uuid, encode_uuid}

/* -------------------------------------------- NULL ------------------------------------------- */

pub(super) struct NullArrayExtractor;

impl<E: TypeEncoder> ArrayExtractor<E> for NullArrayExtractor {
    fn extract(&self, args: &mut E::Arguments, _row_idx: usize) -> DucklakeResult<()> {
        args.add(E::encode_i32(None)).map_err(encode_error)?;
        Ok(())
    }

    fn extract_text(&self, _row_idx: usize) -> Option<String> {
        None
    }
}

/* ------------------------------------------ DECIMAL ------------------------------------------ */

pub(super) struct DecimalArrayExtractor {
    array: arrow_array::Decimal128Array,
    scale: u32,
}

impl DecimalArrayExtractor {
    pub(super) fn new(array: &ArrayRef, scale: u8) -> Self {
        Self {
            array: array
                .as_any()
                .downcast_ref::<arrow_array::Decimal128Array>()
                .unwrap()
                .clone(),
            scale: scale as u32,
        }
    }

    fn value(&self, row_idx: usize) -> Decimal {
        Decimal::from_i128_with_scale(self.array.value(row_idx), self.scale)
    }
}

impl_array_extractor!(DecimalArrayExtractor, encode_decimal, Decimal);

/* -------------------------------------------- TIME ------------------------------------------- */

macro_rules! primitive_time_unit_extractor {
    ($name:ident, $array:ty, $value_ty:ty, $encode_fn:ident, $unit:expr) => {
        pub(in crate::store::sql::db) struct $name {
            array: $array,
        }

        impl $name {
            pub(in crate::store::sql::db) fn new(array: &ArrayRef) -> Self {
                Self {
                    array: array.as_any().downcast_ref::<$array>().unwrap().clone(),
                }
            }

            #[inline]
            fn value(&self, row_idx: usize) -> $value_ty {
                self.array.value(row_idx).into_logical_with_context(&$unit)
            }
        }

        impl_array_extractor!($name, $encode_fn, $value_ty);
    };
}

primitive_time_unit_extractor! {TimeArrayExtractor, arrow_array::Time64MicrosecondArray, NaiveTime, encode_time, TimeUnit::Microsecond}

// NOTE: Times with nanosecond precision are stored as text since no catalog database supports
//  nanosecond precision natively. Timestamps with time zone are always stored as text.
primitive_time_unit_extractor! {TimeNsArrayExtractor, arrow_array::Time64NanosecondArray, NaiveTime, encode_literal, TimeUnit::Nanosecond}
primitive_time_unit_extractor! {TimestampTzNsArrayExtractor, arrow_array::TimestampNanosecondArray, DateTime<Utc>, encode_timestamp_tz, TimeUnit::Nanosecond}

/* ----------------------------------------- TIMESTAMP ----------------------------------------- */

primitive_time_unit_extractor! {TimestampSecondArrayExtractor, arrow_array::TimestampSecondArray, NaiveDateTime, encode_timestamp, TimeUnit::Second}
primitive_time_unit_extractor! {TimestampMillisecondArrayExtractor, arrow_array::TimestampMillisecondArray, NaiveDateTime, encode_timestamp, TimeUnit::Millisecond}
primitive_time_unit_extractor! {TimestampMicrosecondArrayExtractor, arrow_array::TimestampMicrosecondArray, NaiveDateTime, encode_timestamp, TimeUnit::Microsecond}
primitive_time_unit_extractor! {TimestampNanosecondArrayExtractor, arrow_array::TimestampNanosecondArray, NaiveDateTime, encode_timestamp, TimeUnit::Nanosecond}

/* ------------------------------------------ STRING ------------------------------------------- */

pub(super) struct StringArrayExtractor {
    array: arrow_array::StringViewArray,
}

impl StringArrayExtractor {
    pub(super) fn new(array: &ArrayRef) -> Self {
        Self {
            array: array
                .as_any()
                .downcast_ref::<arrow_array::StringViewArray>()
                .unwrap()
                .clone(),
        }
    }

    fn value(&self, row_idx: usize) -> &str {
        self.array.value(row_idx)
    }

    fn option_value(&self, row_idx: usize) -> Option<&str> {
        if self.array.is_null(row_idx) {
            None
        } else {
            Some(self.value(row_idx))
        }
    }
}

impl<E: TypeEncoder> ArrayExtractor<E> for StringArrayExtractor {
    fn extract(&self, args: &mut E::Arguments, row_idx: usize) -> DucklakeResult<()> {
        let value = E::encode_string(self.option_value(row_idx));
        args.add(value).map_err(encode_error)?;
        Ok(())
    }

    fn extract_text(&self, row_idx: usize) -> Option<String> {
        self.option_value(row_idx).map(str::to_string)
    }
}

/* ------------------------------------------ BINARY ------------------------------------------- */

pub(super) struct BinaryArrayExtractor {
    array: arrow_array::LargeBinaryArray,
}

impl BinaryArrayExtractor {
    pub(super) fn new(array: &ArrayRef) -> Self {
        Self {
            array: array
                .as_any()
                .downcast_ref::<arrow_array::LargeBinaryArray>()
                .unwrap()
                .clone(),
        }
    }

    fn value(&self, row_idx: usize) -> &[u8] {
        self.array.value(row_idx)
    }

    fn option_value(&self, row_idx: usize) -> Option<&[u8]> {
        if self.array.is_null(row_idx) {
            None
        } else {
            Some(self.value(row_idx))
        }
    }
}

impl<E: TypeEncoder> ArrayExtractor<E> for BinaryArrayExtractor {
    fn extract(&self, args: &mut E::Arguments, row_idx: usize) -> DucklakeResult<()> {
        let value = E::encode_binary(self.option_value(row_idx));
        args.add(value).map_err(encode_error)?;
        Ok(())
    }

    fn extract_text(&self, row_idx: usize) -> Option<String> {
        self.option_value(row_idx).map(|bytes| {
            let mut out = String::with_capacity(bytes.len());
            literals::BlobText::write(bytes, &mut out);
            out
        })
    }
}

/* ------------------------------------------ VARIANT ------------------------------------------ */

/// Encodes variants in their Parquet encoding as the concatenation of their metadata and value.
pub(super) struct VariantArrayExtractor {
    array: arrow_array::StructArray,
    metadata: arrow_array::BinaryArray,
    value: arrow_array::BinaryArray,
}

impl VariantArrayExtractor {
    pub(super) fn new(array: &ArrayRef) -> Self {
        let array = array.as_struct().clone();
        let metadata = array.column(0).as_binary::<i32>().clone();
        let value = array.column(1).as_binary::<i32>().clone();
        Self {
            array,
            metadata,
            value,
        }
    }

    fn option_parts(&self, row_idx: usize) -> Option<[&[u8]; 2]> {
        (!self.array.is_null(row_idx))
            .then(|| [self.metadata.value(row_idx), self.value.value(row_idx)])
    }
}

impl<E: TypeEncoder> ArrayExtractor<E> for VariantArrayExtractor {
    fn extract(&self, args: &mut E::Arguments, row_idx: usize) -> DucklakeResult<()> {
        let value = self.option_parts(row_idx).map(|parts| parts.concat());
        let value = E::encode_binary(value.as_deref());
        args.add(value).map_err(encode_error)?;
        Ok(())
    }

    fn extract_text(&self, row_idx: usize) -> Option<String> {
        self.option_parts(row_idx).map(|parts| {
            let mut out = String::with_capacity(parts.iter().map(|part| part.len()).sum());
            parts
                .iter()
                .for_each(|part| literals::BlobText::write(part, &mut out));
            out
        })
    }
}
