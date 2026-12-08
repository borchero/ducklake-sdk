use sea_query::{ExprTrait, Query, SelectStatement};

use super::{ducklake_metadata, metadata};
use crate::{DucklakeError, DucklakeResult};

/// A version of the DuckLake specification.
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    PartialOrd,
    strum::EnumIter,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
)]
#[strum(parse_err_ty = DucklakeError, parse_err_fn = unsupported_version)]
pub(crate) enum SpecVersion {
    #[strum(serialize = "0.1")]
    V0_1,
    #[strum(serialize = "0.2")]
    V0_2,
    #[strum(serialize = "0.3")]
    V0_3,
    #[strum(serialize = "0.4")]
    V0_4,
    #[strum(serialize = "1.0")]
    V1_0,
    #[strum(serialize = "1.1")]
    V1_1,
}

impl SpecVersion {
    /// The most recent version of the specification. New catalogs are created with this version.
    pub(crate) const LATEST: Self = Self::V1_1;

    /// The oldest version of the specification that can be used without upgrading the catalog.
    pub(crate) const MIN_CURRENT: Self = Self::V1_0;

    /// The string representation of the version as stored in the catalog.
    pub(crate) fn as_str(self) -> &'static str {
        self.into()
    }

    /// Whether catalogs of this version can be used without upgrading them.
    pub(crate) fn is_current(self) -> bool {
        self >= Self::MIN_CURRENT
    }
}

/// Query the specification version stored in the catalog as a single (nullable) value.
pub(crate) fn catalog_version_query() -> SelectStatement {
    Query::select()
        .expr(ducklake_metadata::Column::Value.col().max())
        .from(ducklake_metadata::Table)
        .and_where(ducklake_metadata::Column::Key.col().eq(metadata::VERSION))
        .to_owned()
}

/// Ensure that the catalog was not upgraded by another connection, given the version of the
/// catalog read via [`catalog_version_query`] and the version that changes are persisted in.
pub(crate) fn ensure_catalog_version(
    catalog_version: Option<String>,
    expected: SpecVersion,
) -> DucklakeResult<()> {
    match catalog_version {
        Some(version) if version != expected.as_str() => {
            Err(DucklakeError::CatalogVersionChanged {
                current: expected.to_string(),
                new: version,
            })
        }
        _ => Ok(()),
    }
}

fn unsupported_version(version: &str) -> DucklakeError {
    DucklakeError::UnsupportedVersion(version.to_string())
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use strum::IntoEnumIterator;

    use super::*;

    #[test]
    fn test_round_trip() {
        for version in SpecVersion::iter() {
            // Act
            let parsed = version.as_str().parse::<SpecVersion>().unwrap();

            // Assert
            assert_eq!(parsed, version);
        }
    }

    #[rstest]
    #[case("0.5")]
    #[case("1.0-dev1")]
    #[case("1")]
    #[case("")]
    fn test_parse_unsupported(#[case] input: &str) {
        // Act
        let error = input.parse::<SpecVersion>().unwrap_err();

        // Assert
        assert!(matches!(error, DucklakeError::UnsupportedVersion(v) if v == input));
    }

    #[test]
    fn test_order_is_chronological() {
        // Act
        let versions = SpecVersion::iter().collect::<Vec<_>>();

        // Assert
        assert!(versions.is_sorted());
        assert_eq!(versions.last(), Some(&SpecVersion::LATEST));
    }

    #[rstest]
    #[case(SpecVersion::V0_4, false)]
    #[case(SpecVersion::V1_0, true)]
    #[case(SpecVersion::V1_1, true)]
    fn test_is_current(#[case] version: SpecVersion, #[case] expected: bool) {
        // Act
        let is_current = version.is_current();

        // Assert
        assert_eq!(is_current, expected);
    }
}
