use std::sync::Arc;

use arrow_array::{ArrayRef, builder as arrow_builder};
use arrow_schema::TimeUnit;
use rust_decimal::Decimal;

use super::{ArrayAppender, TypeDecoder};
use crate::DucklakeResult;
use crate::io::arrow::conversion::{IntoPhysical, IntoPhysicalWithContext};
use crate::primitives::{Interval, TimeWithTimezone};
use crate::spec::literals::{self, Literal};

macro_rules! impl_array_appender {
    ($name:ident, $decode_fn:ident) => {
        impl_array_appender!(@impl $name, $decode_fn, text => Literal::parse(text)?);
    };
    ($name:ident, $decode_fn:ident, text = $text_ty:ty) => {
        impl_array_appender!(@impl $name, $decode_fn, text => <$text_ty>::parse(text)?.into());
    };
    (@impl $name:ident, $decode_fn:ident, $text:ident => $parse:expr) => {
        impl<D: TypeDecoder> ArrayAppender<D> for $name {
            fn append(&mut self, row: &D::Row, name: &str) -> DucklakeResult<()> {
                self.append_option(D::$decode_fn(row, name)?);
                Ok(())
            }

            fn append_text(&mut self, $text: &str) -> DucklakeResult<()> {
                self.append_option(Some($parse));
                Ok(())
            }

            fn append_null(&mut self) {
                self.builder.append_null();
            }

            fn finish(&mut self) -> ArrayRef {
                Arc::new(self.builder.finish())
            }
        }
    };
}

macro_rules! impl_array_appender_into_physical {
    ($name:ident, $decode_fn:ident, $decode_ty:ty $(, text = $text_ty:ty)?) => {
        impl $name {
            #[inline]
            fn append_option(&mut self, value: Option<$decode_ty>) {
                self.builder.append_option(value.map(|v| v.into_physical()));
            }
        }

        impl_array_appender!($name, $decode_fn $(, text = $text_ty)?);
    };
}

/* -------------------------------------------- NULL ------------------------------------------- */

#[derive(Default)]
pub(in crate::store::sql::db) struct NullArrayAppender {
    len: usize,
}

impl<D: TypeDecoder> ArrayAppender<D> for NullArrayAppender {
    fn append(&mut self, _row: &D::Row, _name: &str) -> DucklakeResult<()> {
        self.len += 1;
        Ok(())
    }

    fn append_text(&mut self, _text: &str) -> DucklakeResult<()> {
        self.len += 1;
        Ok(())
    }

    fn append_null(&mut self) {
        self.len += 1;
    }

    fn finish(&mut self) -> ArrayRef {
        Arc::new(arrow_array::NullArray::new(std::mem::take(&mut self.len)))
    }
}

/* ----------------------------------------- PRIMITIVES ---------------------------------------- */

macro_rules! primitive_appender {
    ($name:ident, $builder:ty, $decode_fn:ident, $decode_ty:ty $(, text = $text_ty:ty)?) => {
        pub(in crate::store::sql::db) struct $name {
            builder: $builder,
        }

        impl $name {
            pub(in crate::store::sql::db) fn new() -> Self {
                Self {
                    builder: <$builder>::new(),
                }
            }
        }

        impl_array_appender_into_physical!($name, $decode_fn, $decode_ty $(, text = $text_ty)?);
    };
}

primitive_appender! {BooleanArrayAppender, arrow_builder::BooleanBuilder, decode_bool, bool}
primitive_appender! {Int8ArrayAppender, arrow_builder::Int8Builder, decode_i8, i8}
primitive_appender! {Int16ArrayAppender, arrow_builder::Int16Builder, decode_i16, i16}
primitive_appender! {Int32ArrayAppender, arrow_builder::Int32Builder, decode_i32, i32}
primitive_appender! {Int64ArrayAppender, arrow_builder::Int64Builder, decode_i64, i64}
primitive_appender! {UInt8ArrayAppender, arrow_builder::UInt8Builder, decode_u8, u8}
primitive_appender! {UInt16ArrayAppender, arrow_builder::UInt16Builder, decode_u16, u16}
primitive_appender! {UInt32ArrayAppender, arrow_builder::UInt32Builder, decode_u32, u32}
primitive_appender! {UInt64ArrayAppender, arrow_builder::UInt64Builder, decode_u64, u64}
primitive_appender! {Float32ArrayAppender, arrow_builder::Float32Builder, decode_f32, f32}
primitive_appender! {Float64ArrayAppender, arrow_builder::Float64Builder, decode_f64, f64}
primitive_appender! {DateArrayAppender, arrow_builder::Date32Builder, decode_date, chrono::NaiveDate}
primitive_appender! {TimeArrayAppender, arrow_builder::Time64MicrosecondBuilder, decode_time, chrono::NaiveTime}
primitive_appender! {IntervalArrayAppender, arrow_builder::IntervalMonthDayNanoBuilder, decode_interval, Interval}
primitive_appender! {StringViewArrayAppender, arrow_builder::StringViewBuilder, decode_string, String}

/* ------------------------------------------- BLOBS ------------------------------------------- */

// NOTE: Blobs nested in other types are encoded in DuckDB's blob text format rather than in hex.
primitive_appender! {LargeBinaryArrayAppender, arrow_builder::LargeBinaryBuilder, decode_binary, Vec<u8>, text = literals::BlobText}

/* ------------------------------------------ BINARIES ----------------------------------------- */

macro_rules! binary_appender {
    ($name:ident, $size:expr, $decode_fn:ident, $decode_ty:ty) => {
        pub(in crate::store::sql::db) struct $name {
            builder: arrow_builder::FixedSizeBinaryBuilder,
        }

        impl $name {
            pub(in crate::store::sql::db) fn new() -> Self {
                Self {
                    builder: arrow_builder::FixedSizeBinaryBuilder::new($size),
                }
            }

            #[inline]
            fn append_option(&mut self, value: Option<$decode_ty>) {
                if let Some(value) = value {
                    self.builder.append_value(value.into_physical()).unwrap();
                } else {
                    self.builder.append_null();
                }
            }
        }

        impl_array_appender!($name, $decode_fn);
    };
}

binary_appender! {Int128ArrayAppender, 16, decode_i128, i128}
binary_appender! {UInt128ArrayAppender, 16, decode_u128, u128}
binary_appender! {TimeTzArrayAppender, 8, decode_time_tz, TimeWithTimezone}
binary_appender! {UuidArrayAppender, 16, decode_uuid, uuid::Uuid}

/* ------------------------------------------ DECIMAL ------------------------------------------ */

pub(super) struct DecimalArrayAppender {
    builder: arrow_builder::Decimal128Builder,
}

impl DecimalArrayAppender {
    pub(super) fn new(precision: u8, scale: i8) -> DucklakeResult<Self> {
        let builder =
            arrow_builder::Decimal128Builder::new().with_precision_and_scale(precision, scale)?;
        Ok(Self { builder })
    }

    fn append_option(&mut self, value: Option<Decimal>) {
        self.builder.append_option(value.map(|v| v.into_physical()));
    }
}

impl_array_appender!(DecimalArrayAppender, decode_decimal);

/* ----------------------------------------- TIMESTAMP ----------------------------------------- */

macro_rules! timestamp_appender {
    ($name:ident, $builder:ty, $unit:expr) => {
        pub(in crate::store::sql::db) struct $name {
            builder: $builder,
        }

        impl $name {
            pub(in crate::store::sql::db) fn new() -> Self {
                Self {
                    builder: <$builder>::new(),
                }
            }

            fn append_option(&mut self, value: Option<chrono::NaiveDateTime>) {
                self.builder
                    .append_option(value.map(|v| v.into_physical_with_context(&$unit)));
            }
        }

        impl_array_appender!($name, decode_timestamp);
    };
}

timestamp_appender! {TimestampSecondArrayAppender, arrow_builder::TimestampSecondBuilder, TimeUnit::Second}
timestamp_appender! {TimestampMillisecondArrayAppender, arrow_builder::TimestampMillisecondBuilder, TimeUnit::Millisecond}
timestamp_appender! {TimestampMicrosecondArrayAppender, arrow_builder::TimestampMicrosecondBuilder, TimeUnit::Microsecond}
timestamp_appender! {TimestampNanosecondArrayAppender, arrow_builder::TimestampNanosecondBuilder, TimeUnit::Nanosecond}

/* ---------------------------------------- TIMESTAMPTZ ---------------------------------------- */

pub(super) struct TimestampTzArrayAppender {
    builder: arrow_builder::TimestampMicrosecondBuilder,
}

impl TimestampTzArrayAppender {
    pub(super) fn new() -> Self {
        Self {
            builder: arrow_builder::TimestampMicrosecondBuilder::new().with_timezone("UTC"),
        }
    }
}

impl_array_appender_into_physical!(
    TimestampTzArrayAppender,
    decode_timestamp_tz,
    chrono::DateTime<chrono::Utc>
);

/* ----------------------------------- NANOSECOND PRECISION ------------------------------------ */

// NOTE: Times with nanosecond precision are stored as text since no catalog database supports
//  nanosecond precision natively. Timestamps with time zone are always stored as text.

pub(super) struct TimeNsArrayAppender {
    builder: arrow_builder::Time64NanosecondBuilder,
}

impl TimeNsArrayAppender {
    pub(super) fn new() -> Self {
        Self {
            builder: arrow_builder::Time64NanosecondBuilder::new(),
        }
    }

    fn append_option(&mut self, value: Option<chrono::NaiveTime>) {
        self.builder
            .append_option(value.map(|v| v.into_physical_with_context(&TimeUnit::Nanosecond)));
    }
}

impl_array_appender!(TimeNsArrayAppender, decode_literal);

pub(super) struct TimestampTzNsArrayAppender {
    builder: arrow_builder::TimestampNanosecondBuilder,
}

impl TimestampTzNsArrayAppender {
    pub(super) fn new() -> Self {
        Self {
            builder: arrow_builder::TimestampNanosecondBuilder::new().with_timezone("UTC"),
        }
    }

    fn append_option(&mut self, value: Option<chrono::DateTime<chrono::Utc>>) {
        self.builder.append_option(value.map(|v| {
            v.naive_utc()
                .into_physical_with_context(&TimeUnit::Nanosecond)
        }));
    }
}

impl_array_appender!(TimestampTzNsArrayAppender, decode_timestamp_tz);

/* ------------------------------------------ VARIANT ------------------------------------------ */

/// Decodes variants from their Parquet encoding, i.e. the concatenation of their metadata and
/// value.
pub(in crate::store::sql::db) struct VariantArrayAppender {
    fields: arrow_schema::Fields,
    metadata: arrow_builder::BinaryBuilder,
    value: arrow_builder::BinaryBuilder,
    nulls: arrow_builder::NullBufferBuilder,
}

impl VariantArrayAppender {
    pub(in crate::store::sql::db) fn new(field: &arrow_schema::Field) -> Self {
        let arrow_schema::DataType::Struct(fields) = field.data_type() else {
            unreachable!("variants are represented as structs")
        };
        Self {
            fields: fields.clone(),
            metadata: arrow_builder::BinaryBuilder::new(),
            value: arrow_builder::BinaryBuilder::new(),
            nulls: arrow_builder::NullBufferBuilder::new(0),
        }
    }

    fn append_option(&mut self, value: Option<Vec<u8>>) -> DucklakeResult<()> {
        match value {
            Some(bytes) => {
                let (metadata, value) = split_variant(&bytes)?;
                self.metadata.append_value(metadata);
                self.value.append_value(value);
                self.nulls.append_non_null();
            }
            None => self.append_null_value(),
        }
        Ok(())
    }

    fn append_null_value(&mut self) {
        // NOTE: The metadata is not nullable, even for null variants.
        self.metadata.append_value([]);
        self.value.append_null();
        self.nulls.append_null();
    }
}

impl<D: TypeDecoder> ArrayAppender<D> for VariantArrayAppender {
    fn append(&mut self, row: &D::Row, name: &str) -> DucklakeResult<()> {
        self.append_option(D::decode_binary(row, name)?)
    }

    fn append_text(&mut self, text: &str) -> DucklakeResult<()> {
        self.append_option(Some(literals::BlobText::parse(text)?.into()))
    }

    fn append_null(&mut self) {
        self.append_null_value();
    }

    fn finish(&mut self) -> ArrayRef {
        Arc::new(arrow_array::StructArray::new(
            self.fields.clone(),
            vec![
                Arc::new(self.metadata.finish()),
                Arc::new(self.value.finish()),
            ],
            self.nulls.finish(),
        ))
    }
}

/// Split the Parquet encoding of a variant into its metadata and value.
fn split_variant(bytes: &[u8]) -> DucklakeResult<(&[u8], &[u8])> {
    let metadata = parquet::variant::VariantMetadata::try_new(bytes)?;
    Ok(bytes.split_at(metadata.size()))
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::scalar("010000142a000000", "010000", "142a000000")]
    #[case::object(
        "01020001026b7a02020001000f11030200050a140100000014020000000561",
        "01020001026b7a",
        "02020001000f11030200050a140100000014020000000561"
    )]
    fn test_split_variant(#[case] bytes: &str, #[case] metadata: &str, #[case] value: &str) {
        // Arrange
        let bytes = hex::decode(bytes).unwrap();

        // Act
        let (actual_metadata, actual_value) = split_variant(&bytes).unwrap();

        // Assert
        assert_eq!(hex::encode(actual_metadata), metadata);
        assert_eq!(hex::encode(actual_value), value);
    }
}
