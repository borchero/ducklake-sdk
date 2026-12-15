use chrono::{DateTime, Utc};
use indexmap::IndexMap;

use super::Value;
use crate::spec::literals::{self, BlobText, Element, Literal};
use crate::{DucklakeError, DucklakeResult};

impl Value {
    /// Parse a value from its literal representation, `NULL` denoting a null value.
    pub(crate) fn parse(dtype: &crate::DataType, value: &str) -> DucklakeResult<Option<Self>> {
        if value == literals::NULL_STRING {
            return Ok(None);
        }
        Self::parse_non_null(dtype, value).map(Some)
    }

    /// Parse an element of a nested literal. Nested blobs are encoded in DuckDB's blob text
    /// format rather than in hex.
    fn parse_element(dtype: &crate::DataType, element: Element) -> DucklakeResult<Option<Self>> {
        element
            .as_deref()
            .map(|value| match dtype {
                crate::DataType::Blob => Ok(Value::Blob(BlobText::parse(value)?.into())),
                _ => Self::parse_non_null(dtype, value),
            })
            .transpose()
    }

    /// Parse a non-null value from its literal representation.
    fn parse_non_null(dtype: &crate::DataType, value: &str) -> DucklakeResult<Self> {
        use crate::DataType::*;
        let result = match dtype {
            Null => {
                return Err(DucklakeError::Parsing(format!(
                    "values of the null type must be NULL, got '{value}'"
                )));
            }
            Boolean => Value::Boolean(Literal::parse(value)?),
            Int8 => Value::Int8(Literal::parse(value)?),
            Int16 => Value::Int16(Literal::parse(value)?),
            Int32 => Value::Int32(Literal::parse(value)?),
            Int64 => Value::Int64(Literal::parse(value)?),
            Int128 => Value::Int128(Literal::parse(value)?),
            UInt8 => Value::UInt8(Literal::parse(value)?),
            UInt16 => Value::UInt16(Literal::parse(value)?),
            UInt32 => Value::UInt32(Literal::parse(value)?),
            UInt64 => Value::UInt64(Literal::parse(value)?),
            UInt128 => Value::UInt128(Literal::parse(value)?),
            Float32 => Value::Float32(Literal::parse(value)?),
            Float64 => Value::Float64(Literal::parse(value)?),
            Decimal { .. } => Value::Decimal(Literal::parse(value)?),
            Time | TimeNs => Value::Time(Literal::parse(value)?),
            TimeTz => Value::TimeTz(Literal::parse(value)?),
            Date => Value::Date(Literal::parse(value)?),
            Timestamp { .. } => Value::Timestamp(DateTime::<Utc>::parse(value)?.naive_utc()),
            TimestampTz | TimestampTzNs => Value::TimestampTz(Literal::parse(value)?),
            Interval => Value::Interval(Literal::parse(value)?),
            Varchar => Value::Varchar(Literal::parse(value)?),
            Blob => Value::Blob(Literal::parse(value)?),
            Json => Value::Json(Literal::parse(value)?),
            Variant | Geometry => {
                return Err(DucklakeError::Parsing(format!(
                    "parsing non-null {dtype} values is not supported"
                )));
            }
            Uuid => Value::Uuid(Literal::parse(value)?),
            List(inner) => Value::List(
                Vec::<Element>::parse(value)?
                    .into_iter()
                    .map(|elem| Value::parse_element(&inner.dtype, elem))
                    .collect::<DucklakeResult<_>>()?,
            ),
            Struct(fields) => Value::Struct(
                IndexMap::<String, Element>::parse(value)?
                    .into_iter()
                    .map(|(key, element)| {
                        let field = fields.iter().find(|f| f.name == key).ok_or_else(|| {
                            DucklakeError::Parsing(format!("unknown struct field: {key}"))
                        })?;
                        let value = Value::parse_element(&field.dtype, element)?;
                        Ok((key, value))
                    })
                    .collect::<DucklakeResult<_>>()?,
            ),
            Map(key, val) => Value::Map(
                Vec::<(Element, Element)>::parse(value)?
                    .into_iter()
                    .map(|(k, v)| {
                        let key = Value::parse_element(&key.dtype, k)?.ok_or(
                            DucklakeError::Parsing("encountered NULL map key".to_string()),
                        )?;
                        let value = Value::parse_element(&val.dtype, v)?;
                        Ok((key, value))
                    })
                    .collect::<DucklakeResult<_>>()?,
            ),
        };
        Ok(result)
    }
}
