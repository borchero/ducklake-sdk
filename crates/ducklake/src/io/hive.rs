//! Hive partitions, i.e. `key=value` directories in the paths of data files.

use std::collections::HashMap;

use percent_encoding::percent_decode_str;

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
    let location = path.to_string();
    mapped_partitions(&location, mapping)
        .map_err(DucklakeError::Parsing)?
        .into_iter()
        .filter_map(|(entry, value)| {
            let dtype = dtypes.get(&entry.target_field_id)?;
            Some(parse_value(value, dtype).map(|value| (entry.target_field_id, value)))
        })
        .collect()
}

/// The name of the Hive partition that holds rows whose partition value is null.
pub(crate) const HIVE_DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// Parse the value of a Hive partition. Nulls and escapes are treated like DuckDB treats them, but
/// the value itself must follow the catalog's encoding of values. This is stricter than DuckDB's
/// casts, which e.g. also read `t` as a boolean or `1.0` as an integer.
pub(crate) fn parse_value(value: &str, dtype: &DataType) -> DucklakeResult<Option<Value>> {
    // NOTE: Like DuckDB (>= 2.0), only the default partition denotes null, i.e. `NULL` is a string.
    if value == HIVE_DEFAULT_PARTITION {
        return Ok(None);
    }
    let value = percent_decode_str(value)
        .decode_utf8()
        .map_err(|err| DucklakeError::Parsing(err.to_string()))?;
    let parsed = match dtype {
        DataType::Varchar => Value::Varchar(value.into_owned()),
        DataType::Json => Value::Json(value.into_owned()),
        _ if value.is_empty() => return Ok(None),
        // NOTE: DuckDB reads blobs from a different encoding than the catalog's.
        dtype if dtype.is_nested() || *dtype == DataType::Blob => {
            return Err(DucklakeError::Parsing(format!(
                "Hive partitions of type {dtype} are not supported"
            )));
        }
        dtype => Value::parse(dtype, value.trim())
            .ok()
            .flatten()
            .ok_or_else(|| {
                DucklakeError::Parsing(format!(
                    "cannot cast Hive partition value '{value}' to {dtype}"
                ))
            })?,
    };
    Ok(Some(parsed))
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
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
    #[case(DataType::Int64, None)]
    #[case(DataType::Varchar, Some(Value::Varchar(String::new())))]
    fn test_parse_empty_value(#[case] dtype: DataType, #[case] expected: Option<Value>) {
        // Act
        let result = parse_value("", &dtype).unwrap();

        // Assert
        assert_eq!(result, expected);
    }

    #[rstest]
    #[case("__HIVE_DEFAULT_PARTITION__", DataType::Int64, None)]
    #[case("__HIVE_DEFAULT_PARTITION__", DataType::Varchar, None)]
    #[case("NULL", DataType::Varchar, Some(Value::Varchar("NULL".to_string())))]
    #[case("%4EULL", DataType::Varchar, Some(Value::Varchar("NULL".to_string())))]
    fn test_parse_null_value(
        #[case] value: &str,
        #[case] dtype: DataType,
        #[case] expected: Option<Value>,
    ) {
        // Act
        let result = parse_value(value, &dtype).unwrap();

        // Assert
        assert_eq!(result, expected);
    }

    #[test]
    fn test_parse_null_string_rejects_non_string_types() {
        // Act
        let result = parse_value("NULL", &DataType::Int64);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_value_rejects_nested_types() {
        // Act
        let result = parse_value("1", &DataType::list(DataType::Int64));

        // Assert
        assert!(result.is_err());
    }
}
