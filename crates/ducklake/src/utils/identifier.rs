use std::sync::LazyLock;

use regex::Regex;

static UNQUOTED_IDENTIFIER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"([a-zA-Z_][a-zA-Z0-9_]*)"#).unwrap());
static QUOTED_IDENTIFIER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#""((?:[^"]|"")+)""#).unwrap());

static IDENTIFIER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r#"(?:{}|{})"#,
        UNQUOTED_IDENTIFIER.as_str(),
        QUOTED_IDENTIFIER.as_str()
    ))
    .unwrap()
});

static DOT_SEPARATED_IDENTIFIERS: LazyLock<Regex> = LazyLock::new(|| {
    let identifier = IDENTIFIER.as_str();
    Regex::new(&format!(r#"^{identifier}(\.{identifier})*$"#)).unwrap()
});
static COMMA_SEPARATED_IDENTIFIERS: LazyLock<Regex> = LazyLock::new(|| {
    let identifier = IDENTIFIER.as_str();
    Regex::new(&format!(r#"^{identifier}(,{identifier})*$"#)).unwrap()
});

/// Parse an identifier into its dot-separated components, each of which may be quoted.
pub(crate) fn parse_identifier(s: &str) -> Option<Vec<String>> {
    if !DOT_SEPARATED_IDENTIFIERS.is_match(s) {
        return None;
    }
    let components = IDENTIFIER
        .find_iter(s)
        .map(|component| {
            let component = component.as_str();
            match component
                .strip_prefix('"')
                .and_then(|c| c.strip_suffix('"'))
            {
                Some(quoted) => unquote(quoted),
                None => component.to_string(),
            }
        })
        .collect();
    Some(components)
}

/// Format an identifier from its components, quoting each component as necessary.
pub(crate) fn format_identifier<S: AsRef<str>>(components: &[S]) -> String {
    components
        .iter()
        .map(|s| format!("\"{}\"", quote(s.as_ref())))
        .collect::<Vec<_>>()
        .join(".")
}

/// Parse a dot-separated path whose components are either quoted identifiers or raw strings
/// which neither contain dots nor start with a quote, e.g. `a.b`, `"a.b".c` or `my-schema`.
pub(crate) fn parse_path(s: &str) -> Option<Vec<String>> {
    let mut components = Vec::new();
    let mut rest = s;
    loop {
        let (component, remainder) = match rest.strip_prefix('"') {
            Some(quoted) => {
                let mut component = String::new();
                let mut chars = quoted.char_indices().peekable();
                let end = loop {
                    match chars.next()? {
                        (_, '"') if chars.next_if(|(_, c)| *c == '"').is_some() => {
                            component.push('"')
                        }
                        (i, '"') => break i + 1,
                        (_, c) => component.push(c),
                    }
                };
                (component, &quoted[end..])
            }
            None => {
                let end = rest.find('.').unwrap_or(rest.len());
                (rest[..end].to_string(), &rest[end..])
            }
        };
        if component.is_empty() {
            return None;
        }
        components.push(component);
        match remainder.strip_prefix('.') {
            Some(next) => rest = next,
            None if remainder.is_empty() => return Some(components),
            None => return None,
        }
    }
}

/// Format a path such that it can be parsed by [`parse_path`], quoting only those components
/// which require quoting.
pub(crate) fn format_path<S: AsRef<str>>(components: &[S]) -> String {
    components
        .iter()
        .map(|s| match s.as_ref() {
            s if s.contains('.') || s.starts_with('"') => format!("\"{}\"", quote(s)),
            s => s.to_string(),
        })
        .collect::<Vec<_>>()
        .join(".")
}

/// Parse a comma-separated list of identifiers.
pub(crate) fn parse_identifier_list(s: &str) -> Option<Vec<String>> {
    if s.is_empty() {
        return Some(Vec::new());
    }
    if !COMMA_SEPARATED_IDENTIFIERS.is_match(s) {
        return None;
    }
    IDENTIFIER
        .find_iter(s)
        .map(|identifier| {
            parse_identifier(identifier.as_str())
                .and_then(|components| components.into_iter().next())
        })
        .collect()
}

/// Format a comma-separated list of identifiers, quoting each identifier as necessary.
pub(crate) fn format_identifier_list<S: AsRef<str>>(identifiers: &[S]) -> String {
    identifiers
        .iter()
        .map(|identifier| format_identifier(std::slice::from_ref(identifier)))
        .collect::<Vec<_>>()
        .join(",")
}

/* ------------------------------------------- UTILS ------------------------------------------- */

fn quote(s: &str) -> String {
    s.replace("\"", "\"\"")
}

fn unquote(s: &str) -> String {
    s.replace("\"\"", "\"")
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("a", vec!["a"])]
    #[case("abc", vec!["abc"])]
    #[case("_a", vec!["_a"])]
    #[case("a1", vec!["a1"])]
    #[case("a.b", vec!["a", "b"])]
    #[case("a.b.c", vec!["a", "b", "c"])]
    #[case("\"a\"", vec!["a"])]
    #[case("\"hello world\"", vec!["hello world"])]
    #[case("\"a\".\"b\"", vec!["a", "b"])]
    #[case("\"a\"\"b\"", vec!["a\"b"])]
    #[case("\"a\"\"b\".\"c\"\"d\"", vec!["a\"b", "c\"d"])]
    #[case("a.\"b\"", vec!["a", "b"])]
    #[case("\"a.b\".c", vec!["a.b", "c"])]
    fn test_parse_identifier_valid(#[case] input: &str, #[case] expected: Vec<&str>) {
        let parsed = parse_identifier(input).unwrap();
        let expected: Vec<String> = expected.into_iter().map(String::from).collect();
        assert_eq!(parsed, expected);
    }

    #[rstest]
    #[case("")]
    #[case("1abc")]
    #[case("a.")]
    #[case(".a")]
    #[case("a..b")]
    #[case("\"unterminated")]
    #[case("a\"b\"")]
    fn test_parse_identifier_invalid(#[case] input: &str) {
        assert!(parse_identifier(input).is_none());
    }

    #[rstest]
    #[case(vec!["a"], "\"a\"")]
    #[case(vec!["a", "b"], "\"a\".\"b\"")]
    #[case(vec!["hello world"], "\"hello world\"")]
    #[case(vec!["a\"b"], "\"a\"\"b\"")]
    #[case(vec!["a\"b", "c\"d"], "\"a\"\"b\".\"c\"\"d\"")]
    fn test_format_identifier(#[case] components: Vec<&str>, #[case] expected: &str) {
        assert_eq!(format_identifier(&components), expected);
    }

    #[rstest]
    #[case(vec!["a"])]
    #[case(vec!["a", "b"])]
    #[case(vec!["hello world"])]
    #[case(vec!["a\"b"])]
    #[case(vec!["a\"b", "c\"d"])]
    fn test_format_parse_roundtrip(#[case] components: Vec<&str>) {
        let formatted = format_identifier(&components);
        let parsed = parse_identifier(&formatted).unwrap();
        let expected: Vec<String> = components.into_iter().map(String::from).collect();
        assert_eq!(parsed, expected);
    }

    #[rstest]
    #[case(vec![], "")]
    #[case(vec!["a", "b"], r#""a","b""#)]
    #[case(vec!["last, first"], r#""last, first""#)]
    #[case(vec!["a b", "c\"d"], r#""a b","c""d""#)]
    fn test_format_parse_identifier_list_roundtrip(
        #[case] identifiers: Vec<&str>,
        #[case] expected: &str,
    ) {
        // Arrange
        let expected_identifiers = identifiers
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();

        // Act
        let formatted = format_identifier_list(&identifiers);
        let parsed = parse_identifier_list(&formatted).unwrap();

        // Assert
        assert_eq!(formatted, expected);
        assert_eq!(parsed, expected_identifiers);
    }

    #[rstest]
    #[case("a,b", vec!["a", "b"])]
    #[case(r#""a",b"#, vec!["a", "b"])]
    fn test_parse_identifier_list_valid(#[case] input: &str, #[case] expected: Vec<&str>) {
        // Arrange
        let expected = expected.into_iter().map(String::from).collect::<Vec<_>>();

        // Act
        let parsed = parse_identifier_list(input).unwrap();

        // Assert
        assert_eq!(parsed, expected);
    }

    #[rstest]
    #[case(r#""unterminated"#)]
    #[case("a,")]
    #[case("a.b")]
    fn test_parse_identifier_list_invalid(#[case] input: &str) {
        // Act
        let parsed = parse_identifier_list(input);

        // Assert
        assert!(parsed.is_none());
    }
}
