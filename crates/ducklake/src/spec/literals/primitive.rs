// Literal encoding/decoding follows the ducklake specs statistics encoding
// https://ducklake.select/docs/stable/specification/data_types#type-encoding-for-statistics
use std::fmt::Write;

use chrono::{NaiveDate, NaiveTime};
use rust_decimal::Decimal;
use uuid::Uuid;

use super::Literal;
use crate::{DucklakeError, DucklakeResult};

macro_rules! str_literal {
    ($name:ident) => {
        impl Literal for $name {
            fn parse(s: &str) -> DucklakeResult<Self> {
                Ok(s.parse()?)
            }

            fn format(&self) -> String {
                self.to_string()
            }
        }
    };
}

str_literal!(i8);
str_literal!(i16);
str_literal!(i32);
str_literal!(i64);
str_literal!(i128);
str_literal!(u8);
str_literal!(u16);
str_literal!(u32);
str_literal!(u64);
str_literal!(u128);
str_literal!(Decimal);
str_literal!(NaiveTime);
str_literal!(NaiveDate);
str_literal!(String);
str_literal!(Uuid);

macro_rules! float_literal {
    ($name:ident) => {
        impl Literal for $name {
            fn parse(s: &str) -> DucklakeResult<Self> {
                Ok(s.parse()?)
            }

            fn format(&self) -> String {
                // NOTE: Rust formats NaN as `NaN` while DuckDB uses `nan`.
                if self.is_nan() {
                    "nan".to_string()
                } else {
                    self.to_string()
                }
            }
        }
    };
}

float_literal!(f32);
float_literal!(f64);

impl Literal for bool {
    fn parse(s: &str) -> DucklakeResult<Self> {
        match s.to_ascii_lowercase().as_str() {
            // DuckDB also writes `true`/`false`, e.g. in the statistics of Hive partitions.
            "1" | "true" => Ok(true),
            "0" | "false" => Ok(false),
            _ => Err(DucklakeError::Parsing(s.to_string())),
        }
    }

    fn format(&self) -> String {
        if *self {
            "1".to_string()
        } else {
            "0".to_string()
        }
    }
}

/* -------------------------------------------- BLOB ------------------------------------------- */

impl Literal for Vec<u8> {
    fn parse(s: &str) -> DucklakeResult<Self> {
        Ok(hex::decode(s)?)
    }

    fn format(&self) -> String {
        hex::encode(self)
    }
}

/// A blob in DuckDB's text representation, which nested values use for their blob fields:
/// printable ASCII characters are kept while all other bytes are escaped as `\xHH`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct BlobText(pub Vec<u8>);

impl BlobText {
    /// Write the blob text representation of the provided bytes to `out`.
    pub(crate) fn write(bytes: &[u8], out: &mut String) {
        for &byte in bytes {
            if (32..=126).contains(&byte) && !matches!(byte, b'\\' | b'\'' | b'"') {
                out.push(byte as char);
            } else {
                write!(out, "\\x{byte:02X}").expect("writing to a string never fails");
            }
        }
    }
}

impl From<BlobText> for Vec<u8> {
    fn from(blob: BlobText) -> Self {
        blob.0
    }
}

impl Literal for BlobText {
    fn parse(s: &str) -> DucklakeResult<Self> {
        let bytes = s.as_bytes();
        let mut result = Vec::with_capacity(bytes.len());
        let mut idx = 0;
        while idx < bytes.len() {
            if bytes[idx] == b'\\' {
                let escape = bytes
                    .get(idx..idx + 4)
                    .filter(|escape| escape[1] == b'x')
                    .ok_or_else(|| DucklakeError::Parsing(format!("invalid blob literal: {s}")))?;
                let mut byte = [0u8];
                hex::decode_to_slice(&escape[2..], &mut byte)?;
                result.push(byte[0]);
                idx += 4;
            } else {
                result.push(bytes[idx]);
                idx += 1;
            }
        }
        Ok(Self(result))
    }

    fn format(&self) -> String {
        let mut out = String::with_capacity(self.0.len());
        Self::write(&self.0, &mut out);
        out
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use std::str::FromStr;

    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("1", true)]
    #[case("0", false)]
    fn test_bool_roundtrip(#[case] input: &str, #[case] expected: bool) {
        let parsed = <bool as Literal>::parse(input).unwrap();
        assert_eq!(parsed, expected);
        assert_eq!(parsed.format(), input);
    }

    #[rstest]
    #[case("true", true)]
    #[case("FALSE", false)]
    fn test_bool_parse_words(#[case] input: &str, #[case] expected: bool) {
        assert_eq!(<bool as Literal>::parse(input).unwrap(), expected);
    }

    #[rstest]
    #[case("0", 0i32)]
    #[case("42", 42i32)]
    #[case("-7", -7i32)]
    #[case("2147483647", i32::MAX)]
    #[case("-2147483648", i32::MIN)]
    fn test_i32_roundtrip(#[case] input: &str, #[case] expected: i32) {
        let parsed = <i32 as Literal>::parse(input).unwrap();
        assert_eq!(parsed, expected);
        assert_eq!(parsed.format(), input);
    }

    #[rstest]
    #[case("0", 0u64)]
    #[case("18446744073709551615", u64::MAX)]
    fn test_u64_roundtrip(#[case] input: &str, #[case] expected: u64) {
        let parsed = <u64 as Literal>::parse(input).unwrap();
        assert_eq!(parsed, expected);
        assert_eq!(parsed.format(), input);
    }

    #[rstest]
    #[case("0", 0.0f64)]
    #[case("3.14", 3.14f64)]
    #[case("-2.5", -2.5f64)]
    fn test_f64_roundtrip(#[case] input: &str, #[case] expected: f64) {
        let parsed = <f64 as Literal>::parse(input).unwrap();
        assert_eq!(parsed, expected);
        assert_eq!(parsed.format().parse::<f64>().unwrap(), expected);
    }

    #[rstest]
    #[case("nan")]
    #[case("NaN")]
    fn test_f64_nan_formatted_like_duckdb(#[case] input: &str) {
        let parsed = <f64 as Literal>::parse(input).unwrap();
        assert!(parsed.is_nan());
        assert_eq!(parsed.format(), "nan");
    }

    #[rstest]
    #[case("0")]
    #[case("3.14")]
    #[case("-123.456")]
    #[case("1000000000000.000001")]
    fn test_decimal_roundtrip(#[case] input: &str) {
        let parsed = <Decimal as Literal>::parse(input).unwrap();
        assert_eq!(parsed, Decimal::from_str(input).unwrap());
        assert_eq!(parsed.format(), input);
    }

    #[rstest]
    #[case("2024-01-15")]
    #[case("1999-12-31")]
    fn test_naive_date_roundtrip(#[case] input: &str) {
        let parsed = <NaiveDate as Literal>::parse(input).unwrap();
        assert_eq!(Literal::format(&parsed), input);
    }

    #[rstest]
    #[case("12:34:56")]
    #[case("00:00:00")]
    #[case("23:59:59")]
    fn test_naive_time_roundtrip(#[case] input: &str) {
        let parsed = <NaiveTime as Literal>::parse(input).unwrap();
        assert_eq!(Literal::format(&parsed), input);
    }

    #[rstest]
    #[case("hello")]
    #[case("")]
    #[case("with spaces and symbols !@#")]
    fn test_string_roundtrip(#[case] input: &str) {
        let parsed = <String as Literal>::parse(input).unwrap();
        assert_eq!(parsed, input);
        assert_eq!(parsed.format(), input);
    }

    #[rstest]
    #[case("550e8400-e29b-41d4-a716-446655440000")]
    #[case("00000000-0000-0000-0000-000000000000")]
    fn test_uuid_roundtrip(#[case] input: &str) {
        let parsed = <Uuid as Literal>::parse(input).unwrap();
        assert_eq!(parsed, Uuid::from_str(input).unwrap());
        assert_eq!(parsed.format(), input);
    }

    #[rstest]
    #[case(r"\x01a\x5C\x27\x22 ~\x7F\xFF\x0A", vec![0x01, b'a', b'\\', b'\'', b'"', b' ', b'~', 0x7f, 0xff, b'\n'])]
    #[case("", vec![])]
    fn test_blob_text_roundtrip(#[case] input: &str, #[case] expected: Vec<u8>) {
        // Act
        let parsed = BlobText::parse(input).unwrap();
        let formatted = parsed.format();

        // Assert
        assert_eq!(parsed.0, expected);
        assert_eq!(formatted, input);
    }

    #[rstest]
    #[case(r"\x0")]
    #[case(r"\y01")]
    #[case(r"\xZZ")]
    fn test_blob_text_invalid(#[case] input: &str) {
        // Act
        let result = BlobText::parse(input);

        // Assert
        assert!(result.is_err());
    }

    #[rstest]
    #[case("", vec![])]
    #[case("00", vec![0x00])]
    #[case("deadbeef", vec![0xde, 0xad, 0xbe, 0xef])]
    #[case("0123456789abcdef", vec![0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef])]
    fn test_blob_roundtrip(#[case] input: &str, #[case] expected: Vec<u8>) {
        let parsed = <Vec<u8> as Literal>::parse(input).unwrap();
        assert_eq!(parsed, expected);
        assert_eq!(parsed.format(), input);
    }

    #[test]
    fn test_blob_parse_invalid_hex() {
        assert!(<Vec<u8> as Literal>::parse("zz").is_err());
        assert!(<Vec<u8> as Literal>::parse("0").is_err());
    }

    #[test]
    fn test_bool_parse_invalid() {
        assert!(<bool as Literal>::parse("yes").is_err());
    }

    #[test]
    fn test_i32_parse_invalid() {
        assert!(<i32 as Literal>::parse("not_a_number").is_err());
    }
}
