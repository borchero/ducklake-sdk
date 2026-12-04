//! Hive partitions, i.e. `key=value` directories in the paths of data files.

use std::collections::HashMap;

use percent_encoding::percent_decode_str;

use super::DucklakePath;
use crate::spec::literals;
use crate::{DataType, DucklakeError, DucklakeResult, NameMapping, Value};

/// The native location of a path, as Hive partition keys and values appear in it.
pub(crate) fn location(path: &DucklakePath) -> DucklakeResult<String> {
    let path = path.resolve()?;
    Ok(path.display_location(&path.path()))
}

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
    let location = location(path)?;
    mapped_partitions(&location, mapping)
        .map_err(DucklakeError::Parsing)?
        .into_iter()
        .filter_map(|(entry, value)| {
            let dtype = dtypes.get(&entry.target_field_id)?;
            Some(parse_value(value, dtype).map(|value| (entry.target_field_id, value)))
        })
        .collect()
}

fn parse_value(value: &str, dtype: &DataType) -> DucklakeResult<Option<Value>> {
    if value == "__HIVE_DEFAULT_PARTITION__"
        || value.eq_ignore_ascii_case(literals::NULL_STRING)
        || (value.is_empty() && !matches!(dtype, DataType::Varchar | DataType::Json))
    {
        return Ok(None);
    }
    let value = percent_decode_str(value)
        .decode_utf8()
        .map_err(|err| DucklakeError::Parsing(err.to_string()))?;
    Value::parse(dtype, &value)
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
    #[case("__HIVE_DEFAULT_PARTITION__", DataType::Varchar, None)]
    #[case("NULL", DataType::Int64, None)]
    #[case("", DataType::Int64, None)]
    #[case("", DataType::Varchar, Some(Value::Varchar(String::new())))]
    #[case("a%20b", DataType::Varchar, Some(Value::Varchar("a b".into())))]
    #[case("true", DataType::Boolean, Some(Value::Boolean(true)))]
    #[case("42", DataType::Int64, Some(Value::Int64(42)))]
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
}
