use std::sync::LazyLock;

use indexmap::IndexMap;

use super::Literal;
use crate::{DucklakeError, DucklakeResult};

/* -------------------------------------------- LIST ------------------------------------------- */

/// Element of a nested literal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Element {
    /// A non-quoted `NULL`.
    Null,
    /// The text of a scalar value, quoted when formatted if necessary.
    Scalar(String),
    /// A nested literal, formatted verbatim.
    Nested(String),
}

impl Element {
    /// The (unescaped) text of the element or `None` if it is `NULL`.
    pub(crate) fn as_deref(&self) -> Option<&str> {
        match self {
            Element::Null => None,
            Element::Scalar(s) | Element::Nested(s) => Some(s),
        }
    }
}

#[cfg(test)]
impl From<String> for Element {
    fn from(value: String) -> Self {
        Element::Scalar(value)
    }
}

impl From<Option<String>> for Element {
    fn from(value: Option<String>) -> Self {
        value.map_or(Element::Null, Element::Scalar)
    }
}

impl Literal for Vec<Element> {
    fn parse(s: &str) -> DucklakeResult<Self> {
        let inner = s
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .ok_or_else(|| {
                DucklakeError::Parsing(format!("list literal is not enclosed in brackets: {s}"))
            })?;
        let result = parse_comma_separated(inner)
            .iter()
            .map(|item| unescape_element(item))
            .collect();
        Ok(result)
    }

    fn format(&self) -> String {
        let elements = self
            .iter()
            .map(escape_element)
            .collect::<Vec<_>>()
            .join(", ");
        format!("[{}]", elements)
    }
}

/* ------------------------------------------- STRUCT ------------------------------------------ */

impl Literal for IndexMap<String, Element> {
    fn parse(s: &str) -> DucklakeResult<Self> {
        // Split a struct literal of the form `{'key': value, 'key2': value2, ...}`
        // into pairs of `(unescaped key, unescaped value)` strings.
        let inner = s
            .strip_prefix('{')
            .and_then(|s| s.strip_suffix('}'))
            .ok_or_else(|| {
                DucklakeError::Parsing(format!("struct literal is not enclosed in braces: {s}"))
            })?;
        Ok(parse_struct_entries(inner))
    }

    fn format(&self) -> String {
        let elements = self
            .iter()
            // NOTE: Like DuckDB, struct keys are always quoted.
            .map(|(k, v)| format!("{}: {}", quote_str(k), escape_element(v)))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{{{}}}", elements)
    }
}

/// Parse struct entries in the format `'key': value, 'key2': value2, ...`.
/// Returns pairs of (unescaped key, unescaped value) strings.
fn parse_struct_entries(s: &str) -> IndexMap<String, Element> {
    if s.is_empty() {
        return IndexMap::new();
    }
    let elements = parse_comma_separated(s);
    elements
        .into_iter()
        .filter_map(|entry| {
            split_top_level(&entry, ':')
                .map(|(k, v)| (unescape_str(k.trim()), unescape_element(v.trim())))
        })
        .collect()
}

/* -------------------------------------------- MAP -------------------------------------------- */

impl Literal for Vec<(Element, Element)> {
    fn parse(s: &str) -> DucklakeResult<Self> {
        // Split a map literal of the form `{key1=value1, key2=value2, ...}` into
        // pairs of unescaped `(key, value)` strings.
        let inner = s
            .strip_prefix('{')
            .and_then(|s| s.strip_suffix('}'))
            .ok_or_else(|| {
                DucklakeError::Parsing(format!("map literal is not enclosed in braces: {s}"))
            })?;
        Ok(parse_map_entries(inner))
    }

    fn format(&self) -> String {
        let elements = self
            .iter()
            .map(|(k, v)| format!("{}={}", escape_element(k), escape_element(v)))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{{{}}}", elements)
    }
}

/// Parse map entries in the format `key=value, key=value, ...`.
/// Returns pairs of unescaped key-value strings.
fn parse_map_entries(s: &str) -> Vec<(Element, Element)> {
    if s.is_empty() {
        return Vec::new();
    }
    let elements = parse_comma_separated(s);
    elements
        .into_iter()
        .filter_map(|entry| {
            split_top_level(&entry, '=')
                .map(|(k, v)| (unescape_element(k.trim()), unescape_element(v.trim())))
        })
        .collect()
}

/* --------------------------------------------------------------------------------------------- */
/*                                             UTILS                                             */
/* --------------------------------------------------------------------------------------------- */

/* ------------------------------------------ PARSING ------------------------------------------ */

/// Unescape a string that may have been escaped by the corresponding
/// formatter. If wrapped in single quotes, removes quotes and unescapes
/// `\'` and `\\`.
fn unescape_str(s: &str) -> String {
    static RE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"\\([\\'])").unwrap());

    if let Some(inner) = s.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
        RE.replace_all(inner, "$1").into_owned()
    } else {
        s.to_string()
    }
}

/// Unescape an element of a nested literal. As scalars starting with a bracket or brace are
/// always quoted, a non-quoted element of this form is a nested literal.
fn unescape_element(s: &str) -> Element {
    if s.eq_ignore_ascii_case(super::NULL_STRING) {
        Element::Null
    } else if s.starts_with(['[', '{']) {
        Element::Nested(s.to_string())
    } else {
        Element::Scalar(unescape_str(s))
    }
}

/// Parse comma-separated values, respecting quotes and nested brackets.
/// Returns the raw elements without unescaping.
fn parse_comma_separated(s: &str) -> Vec<String> {
    if s.is_empty() {
        return Vec::new();
    }
    let mut elements = Vec::new();
    let mut start = 0;
    for idx in top_level_indices(s, ',') {
        elements.push(s[start..idx].trim().to_string());
        start = idx + 1;
    }
    elements.push(s[start..].trim().to_string());
    elements
}

/// Split a string on the first occurrence of `sep` outside quotes and nested brackets.
fn split_top_level(s: &str, sep: char) -> Option<(&str, &str)> {
    let idx = top_level_indices(s, sep).next()?;
    Some((&s[..idx], &s[idx + sep.len_utf8()..]))
}

/// Byte indices of all occurrences of `sep` outside quotes and nested brackets.
fn top_level_indices(s: &str, sep: char) -> impl Iterator<Item = usize> {
    let mut in_quotes = false;
    let mut escaped = false;
    let mut depth = 0i32;
    s.char_indices().filter_map(move |(idx, c)| {
        if in_quotes {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '\'' => in_quotes = false,
                _ => {}
            }
            return None;
        }
        match c {
            '\'' => in_quotes = true,
            '[' | '{' => depth += 1,
            ']' | '}' => depth -= 1,
            _ if c == sep && depth == 0 => return Some(idx),
            _ => {}
        }
        None
    })
}

/* ----------------------------------------- FORMATTING ---------------------------------------- */

/// Always quote a string with single quotes and escape internal quotes/backslashes.
fn quote_str(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Escape an element of a nested literal: `NULL` and nested literals are written verbatim.
fn escape_element(element: &Element) -> String {
    match element {
        Element::Null => super::NULL_STRING.to_string(),
        Element::Scalar(s) => escape_str(s),
        Element::Nested(s) => s.clone(),
    }
}

/// Escape a string only if it would otherwise not be parsed back verbatim, i.e. if it contains
/// special characters, is empty, has leading or trailing whitespace, or reads as `NULL`.
fn escape_str(s: &str) -> String {
    let needs_quotes = s.is_empty()
        || s.trim() != s
        || s.eq_ignore_ascii_case(super::NULL_STRING)
        || s.contains(['\\', '\'', ',', '=', ':', '[', ']', '{', '}']);
    if needs_quotes {
        quote_str(s)
    } else {
        s.to_string()
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use rstest::rstest;

    use super::*;

    fn elements(values: Vec<Option<&str>>) -> Vec<Element> {
        values
            .into_iter()
            .map(|v| v.map(String::from).into())
            .collect()
    }

    fn entries<K: From<String>>(values: Vec<(&str, Option<&str>)>) -> Vec<(K, Element)> {
        values
            .into_iter()
            .map(|(k, v)| (K::from(k.to_string()), v.map(String::from).into()))
            .collect()
    }

    /* -------------------------------------------- LIST ------------------------------------------ */

    #[rstest]
    #[case("[]", vec![])]
    #[case("[a]", vec![Some("a")])]
    #[case("[a, b, c]", vec![Some("a"), Some("b"), Some("c")])]
    #[case("['hello, world']", vec![Some("hello, world")])]
    #[case("['it\\'s', 'fine']", vec![Some("it's"), Some("fine")])]
    #[case("['a\\\\b']", vec![Some("a\\b")])]
    #[case("[NULL, 'NULL', null]", vec![None, Some("NULL"), None])]
    #[case("['', ' a', '[b']", vec![Some(""), Some(" a"), Some("[b")])]
    fn test_list_parse(#[case] input: &str, #[case] expected: Vec<Option<&str>>) {
        // Act
        let parsed = <Vec<Element> as Literal>::parse(input).unwrap();

        // Assert
        assert_eq!(parsed, elements(expected));
    }

    #[rstest]
    #[case(vec![], "[]")]
    #[case(vec![Some("a")], "[a]")]
    #[case(vec![Some("a"), Some("b"), Some("c")], "[a, b, c]")]
    #[case(vec![Some("hello, world")], "['hello, world']")]
    #[case(vec![Some("it's")], "['it\\'s']")]
    #[case(vec![Some("a\\b")], "['a\\\\b']")]
    #[case(vec![None, Some("NULL"), Some("null")], "[NULL, 'NULL', 'null']")]
    #[case(vec![Some(""), Some(" a"), Some("[b"), Some("{c}")], "['', ' a', '[b', '{c}']")]
    fn test_list_format(#[case] input: Vec<Option<&str>>, #[case] expected: &str) {
        // Act
        let formatted = elements(input).format();

        // Assert
        assert_eq!(formatted, expected);
    }

    #[rstest]
    #[case("[]")]
    #[case("[a]")]
    #[case("[a, b, c]")]
    #[case("['hello, world']")]
    #[case("['it\\'s', fine]")]
    #[case("[NULL, 'NULL', '', ' a ', '[b]']")]
    #[case("[[a, 'b, c'], NULL, []]")]
    #[case("[{'a': 3, 'b': [4]}]")]
    fn test_list_roundtrip(#[case] input: &str) {
        // Act
        let parsed = <Vec<Element> as Literal>::parse(input).unwrap();

        // Assert
        assert_eq!(parsed.format(), input);
    }

    #[test]
    fn test_list_parse_missing_brackets() {
        // Act
        let result = <Vec<Element> as Literal>::parse("a, b");

        // Assert
        assert!(result.is_err());
    }

    /* ------------------------------------------- STRUCT ----------------------------------------- */

    #[rstest]
    #[case("{}", vec![])]
    #[case("{a: 1}", vec![("a", Some("1"))])]
    #[case("{a: 1, b: NULL}", vec![("a", Some("1")), ("b", None)])]
    #[case("{'key with: colon': value}", vec![("key with: colon", Some("value"))])]
    #[case("{key: 'value, with comma'}", vec![("key", Some("value, with comma"))])]
    fn test_struct_parse(#[case] input: &str, #[case] expected: Vec<(&str, Option<&str>)>) {
        // Act
        let parsed = <IndexMap<String, Element> as Literal>::parse(input).unwrap();

        // Assert
        let expected: IndexMap<String, Element> = entries(expected).into_iter().collect();
        assert_eq!(parsed, expected);
    }

    #[rstest]
    #[case(vec![], "{}")]
    #[case(vec![("a", Some("1"))], "{'a': 1}")]
    #[case(vec![("a", Some("1")), ("b", None)], "{'a': 1, 'b': NULL}")]
    #[case(vec![("key with: colon", Some("value"))], "{'key with: colon': value}")]
    #[case(vec![("key", Some("value, with comma"))], "{'key': 'value, with comma'}")]
    fn test_struct_format(#[case] input: Vec<(&str, Option<&str>)>, #[case] expected: &str) {
        // Arrange
        let value: IndexMap<String, Element> = entries(input).into_iter().collect();

        // Act
        let formatted = value.format();

        // Assert
        assert_eq!(formatted, expected);
    }

    #[rstest]
    #[case("{}")]
    #[case("{'a': 1}")]
    #[case("{'a': 1, 'b': 2}")]
    #[case("{'key with: colon': value}")]
    #[case("{'key': 'value, with comma'}")]
    #[case("{'a': NULL, 'b': 'NULL'}")]
    #[case("{'a': {'b': 'c, d'}, 'e': [1, 2]}")]
    fn test_struct_roundtrip(#[case] input: &str) {
        // Act
        let parsed = <IndexMap<String, Element> as Literal>::parse(input).unwrap();

        // Assert
        assert_eq!(parsed.format(), input);
    }

    #[test]
    fn test_struct_parse_missing_braces() {
        // Act
        let result = <IndexMap<String, Element> as Literal>::parse("a: 1");

        // Assert
        assert!(result.is_err());
    }

    /* -------------------------------------------- MAP ------------------------------------------- */

    #[rstest]
    #[case("{}", vec![])]
    #[case("{a=1}", vec![("a", Some("1"))])]
    #[case("{a=1, b=NULL}", vec![("a", Some("1")), ("b", None)])]
    #[case("{'key=with=equals'=value}", vec![("key=with=equals", Some("value"))])]
    #[case("{key='value, with comma'}", vec![("key", Some("value, with comma"))])]
    fn test_map_parse(#[case] input: &str, #[case] expected: Vec<(&str, Option<&str>)>) {
        // Act
        let parsed = <Vec<(Element, Element)> as Literal>::parse(input).unwrap();

        // Assert
        assert_eq!(parsed, entries(expected));
    }

    #[rstest]
    #[case(vec![], "{}")]
    #[case(vec![("a", Some("1"))], "{a=1}")]
    #[case(vec![("a", Some("1")), ("b", None)], "{a=1, b=NULL}")]
    #[case(vec![("key=with=equals", Some("value"))], "{'key=with=equals'=value}")]
    #[case(vec![("key", Some("value, with comma"))], "{key='value, with comma'}")]
    fn test_map_format(#[case] input: Vec<(&str, Option<&str>)>, #[case] expected: &str) {
        // Arrange
        let value: Vec<(Element, Element)> = entries(input);

        // Act
        let formatted = value.format();

        // Assert
        assert_eq!(formatted, expected);
    }

    #[rstest]
    #[case("{}")]
    #[case("{a=1}")]
    #[case("{a=1, b=2}")]
    #[case("{'key=with=equals'=value}")]
    #[case("{key='value, with comma'}")]
    #[case("{'NULL'=NULL}")]
    #[case("{[1, 2]={'a': 3}}")]
    fn test_map_roundtrip(#[case] input: &str) {
        // Act
        let parsed = <Vec<(Element, Element)> as Literal>::parse(input).unwrap();

        // Assert
        assert_eq!(parsed.format(), input);
    }

    #[test]
    fn test_map_parse_missing_braces() {
        // Act
        let result = <Vec<(Element, Element)> as Literal>::parse("a=1");

        // Assert
        assert!(result.is_err());
    }
}
