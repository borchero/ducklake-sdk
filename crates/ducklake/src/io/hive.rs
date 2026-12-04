//! Hive partitions, i.e. `key=value` directories in the paths of data files.

use std::collections::HashMap;
use std::str::FromStr;

use percent_encoding::percent_decode_str;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::{Decimal, RoundingStrategy};

use super::DucklakePath;
use crate::{DataType, DucklakeError, DucklakeResult, NameMapping, Value};

/// Parse the Hive partitions of the directories of a file location. Readers use the first
/// occurrence of a key, so later occurrences are ignored.
pub(crate) fn partitions(location: &str) -> HashMap<&str, &str> {
    let mut result = HashMap::new();
    let Some((directory, _)) = location.rsplit_once(['/', '\\']) else {
        return result;
    };
    for component in directory.split(['/', '\\']) {
        let Some((key, value)) = component.split_once('=') else {
            continue;
        };
        if key.is_empty() || value.contains('=') || component.contains(['?', '\n']) {
            continue;
        }
        result.entry(key).or_insert(value);
    }
    result
}

/// The raw (escaped) values of the Hive partitions that `mapping` references, in mapping order.
pub(crate) fn mapped_partitions<'a>(
    location: &'a str,
    mapping: &'a [NameMapping],
) -> Result<Vec<(&'a NameMapping, &'a str)>, String> {
    let partitions = partitions(location);
    mapping
        .iter()
        .filter(|entry| entry.is_hive_partition)
        .map(|entry| {
            partitions
                .get(entry.source_name.as_str())
                .map(|value| (entry, *value))
                .ok_or_else(|| {
                    format!(
                        "Hive partition '{}' is missing from '{location}'",
                        entry.source_name
                    )
                })
        })
        .collect()
}

/// The typed values of the Hive partitions that `mapping` references, by target field ID. Fields
/// without a type in `dtypes`, i.e. dropped columns, are skipped.
pub(crate) fn partition_values(
    path: &DucklakePath,
    mapping: &[NameMapping],
    dtypes: &HashMap<i64, DataType>,
) -> DucklakeResult<HashMap<i64, Option<Value>>> {
    if !mapping.iter().any(|entry| entry.is_hive_partition) {
        return Ok(HashMap::new());
    }
    // NOTE: Partitions are parsed from the path as is, such that any scheme is supported.
    let location = path.to_native_string();
    mapped_partitions(&location, mapping)
        .map_err(DucklakeError::Parsing)?
        .into_iter()
        .filter_map(|(entry, value)| {
            let dtype = dtypes.get(&entry.target_field_id)?;
            Some(parse_value(value, dtype).map(|value| (entry.target_field_id, value)))
        })
        .collect()
}

/// Parse the value of a Hive partition like DuckDB, i.e. by casting the unescaped string to the
/// type of the column. This differs from the encoding of values in the catalog.
fn parse_value(value: &str, dtype: &DataType) -> DucklakeResult<Option<Value>> {
    // NOTE: Nulls are identified prior to unescaping, i.e. an escaped `NULL` is a string.
    if value == "__HIVE_DEFAULT_PARTITION__" || value.eq_ignore_ascii_case("NULL") {
        return Ok(None);
    }
    let value = percent_decode_str(value)
        .decode_utf8()
        .map_err(|err| DucklakeError::Parsing(err.to_string()))?;
    let parsed = match dtype {
        DataType::Varchar => return Ok(Some(Value::Varchar(value.into_owned()))),
        DataType::Json => return Ok(Some(Value::Json(value.into_owned()))),
        _ if value.is_empty() => return Ok(None),
        DataType::Boolean => parse_boolean(&value).map(Value::Boolean),
        DataType::Int8 => parse_integer(&value).map(Value::Int8),
        DataType::Int16 => parse_integer(&value).map(Value::Int16),
        DataType::Int32 => parse_integer(&value).map(Value::Int32),
        DataType::Int64 => parse_integer(&value).map(Value::Int64),
        DataType::Int128 => parse_integer(&value).map(Value::Int128),
        DataType::UInt8 => parse_integer(&value).map(Value::UInt8),
        DataType::UInt16 => parse_integer(&value).map(Value::UInt16),
        DataType::UInt32 => parse_integer(&value).map(Value::UInt32),
        DataType::UInt64 => parse_integer(&value).map(Value::UInt64),
        DataType::UInt128 => parse_integer(&value).map(Value::UInt128),
        DataType::Blob => parse_blob(&value).map(Value::Blob),
        dtype if dtype.is_nested() => None,
        // The remaining types share their textual representation with the catalog.
        dtype => Value::parse(dtype, value.trim()).ok().flatten(),
    };
    parsed.map(Some).ok_or_else(|| {
        DucklakeError::Parsing(format!(
            "cannot cast Hive partition value '{value}' to {dtype}"
        ))
    })
}

fn parse_boolean(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "t" | "yes" | "y" | "1" => Some(true),
        "false" | "f" | "no" | "n" | "0" => Some(false),
        _ => None,
    }
}

fn parse_integer<T: FromStr + TryFrom<i128>>(value: &str) -> Option<T> {
    let value = value.trim();
    value.parse().ok().or_else(|| {
        // Fractional values are rounded half away from zero.
        Decimal::from_str(value)
            .or_else(|_| Decimal::from_scientific(value))
            .ok()?
            .round_dp_with_strategy(0, RoundingStrategy::MidpointAwayFromZero)
            .to_i128()?
            .try_into()
            .ok()
    })
}

/// Parse a blob from ASCII characters and `\xAA` escapes of all other bytes.
fn parse_blob(value: &str) -> Option<Vec<u8>> {
    let mut bytes = value.bytes();
    let mut result = Vec::with_capacity(value.len());
    while let Some(byte) = bytes.next() {
        match byte {
            b'\\' => {
                let (b'x', high, low) = (bytes.next()?, bytes.next()?, bytes.next()?) else {
                    return None;
                };
                result.push(hex::decode([high, low]).ok()?[0]);
            }
            byte if byte.is_ascii() => result.push(byte),
            _ => return None,
        }
    }
    Some(result)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("/data/a=1/b=x%20y/file.parquet", &[("a", "1"), ("b", "x%20y")])]
    #[case("/data/a=1/a=2/file.parquet", &[("a", "1")])]
    #[case("/data/a=1=2/=3/c?=4/file.parquet", &[])]
    #[case("C:\\data\\a=1\\file.parquet", &[("a", "1")])]
    #[case("/data/a=1", &[])]
    fn test_partitions(#[case] location: &str, #[case] expected: &[(&str, &str)]) {
        // Act
        let result = partitions(location);

        // Assert
        assert_eq!(result, expected.iter().copied().collect());
    }

    #[rstest]
    #[case("abfss://container@account.dfs.core.windows.net/t/region=a/x.parquet")]
    #[case("s3://bucket/t//region=a/x.parquet")]
    #[case("data/region=a/x.parquet")]
    fn test_partition_values_of_any_path(#[case] path: &str) {
        // Arrange
        let path = path.parse::<DucklakePath>().unwrap();
        let mapping = [NameMapping {
            source_name: "region".into(),
            target_field_id: 1,
            is_hive_partition: true,
            children: Vec::new(),
        }];
        let dtypes = HashMap::from([(1, DataType::Varchar)]);

        // Act
        let result = partition_values(&path, &mapping, &dtypes).unwrap();

        // Assert
        let expected = HashMap::from([(1, Some(Value::Varchar("a".into())))]);
        assert_eq!(result, expected);
    }

    #[rstest]
    #[case("__HIVE_DEFAULT_PARTITION__", DataType::Varchar, None)]
    #[case("NULL", DataType::Int64, None)]
    #[case("", DataType::Int64, None)]
    #[case("", DataType::Varchar, Some(Value::Varchar(String::new())))]
    #[case("a%20b", DataType::Varchar, Some(Value::Varchar("a b".into())))]
    #[case("%4EULL", DataType::Varchar, Some(Value::Varchar("NULL".into())))]
    #[case("true", DataType::Boolean, Some(Value::Boolean(true)))]
    #[case("F", DataType::Boolean, Some(Value::Boolean(false)))]
    #[case("42", DataType::Int64, Some(Value::Int64(42)))]
    #[case("1.0", DataType::Int64, Some(Value::Int64(1)))]
    #[case("-2.5", DataType::Int8, Some(Value::Int8(-3)))]
    #[case("1e3", DataType::UInt16, Some(Value::UInt16(1000)))]
    #[case("1.5", DataType::Float64, Some(Value::Float64(1.5)))]
    #[case("ab", DataType::Blob, Some(Value::Blob(b"ab".to_vec())))]
    #[case("a%5Cxffb", DataType::Blob, Some(Value::Blob(vec![b'a', 0xff, b'b'])))]
    #[case(
        "00000000-0000-0000-0000-000000000001",
        DataType::Uuid,
        Some(Value::Uuid(uuid::Uuid::from_u128(1)))
    )]
    fn test_parse_value(
        #[case] value: &str,
        #[case] dtype: DataType,
        #[case] expected: Option<Value>,
    ) {
        // Act
        let result = parse_value(value, &dtype).unwrap();

        // Assert
        assert_eq!(result, expected);
    }

    #[rstest]
    #[case("maybe", DataType::Boolean)]
    #[case("300", DataType::UInt8)]
    #[case("abc", DataType::Int64)]
    #[case("%5Cxzz", DataType::Blob)]
    #[case("1", DataType::list(DataType::Int64))]
    fn test_parse_value_invalid(#[case] value: &str, #[case] dtype: DataType) {
        // Act
        let result = parse_value(value, &dtype);

        // Assert
        assert!(result.is_err());
    }
}
