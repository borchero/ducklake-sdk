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

    /// Check that the provided catalog version matches this version or raise a mismatch error.
    pub(crate) fn check_matches_catalog(self, catalog_version: &str) -> DucklakeResult<()> {
        if catalog_version != self.as_str() {
            Err(DucklakeError::CatalogVersionChanged {
                current: self.to_string(),
                new: catalog_version.to_string(),
            })
        } else {
            Ok(())
        }
    }

    /// Ensure that catalogs of this version support the provided feature.
    pub(crate) fn ensure_supports(self, feature: &impl VersionedFeature) -> DucklakeResult<()> {
        let since = feature.since();
        if self < since {
            return Err(DucklakeError::UnsupportedByVersion {
                feature: feature.describe(),
                version: self.to_string(),
                required: since.to_string(),
            });
        }
        Ok(())
    }
}

/// A feature that is only available in catalogs of a certain version of the specification.
pub(crate) trait VersionedFeature {
    /// The version of the specification which introduced the feature.
    fn since(&self) -> SpecVersion;

    /// A human-readable description of the feature for error messages.
    fn describe(&self) -> String;
}

/// Query the specification version stored in the catalog as a single (nullable) value.
pub(crate) fn catalog_version_query() -> SelectStatement {
    Query::select()
        .expr(ducklake_metadata::Column::Value.col().max())
        .from(ducklake_metadata::Table)
        .and_where(ducklake_metadata::Column::Key.col().eq(metadata::VERSION))
        .to_owned()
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

    struct Feature(SpecVersion);

    impl VersionedFeature for Feature {
        fn since(&self) -> SpecVersion {
            self.0
        }

        fn describe(&self) -> String {
            "the feature".to_string()
        }
    }

    #[rstest]
    #[case(SpecVersion::V1_1, SpecVersion::V1_0, None)]
    #[case(SpecVersion::V1_1, SpecVersion::V1_1, None)]
    #[case(
        SpecVersion::V1_0,
        SpecVersion::V1_1,
        Some(
            "the feature requires DuckLake v1.1 but the catalog implements v1.0, upgrade the catalog to use it"
        )
    )]
    fn test_ensure_supports(
        #[case] version: SpecVersion,
        #[case] since: SpecVersion,
        #[case] expected_error: Option<&str>,
    ) {
        // Act
        let result = version.ensure_supports(&Feature(since));

        // Assert
        assert_eq!(
            result.err().map(|e| e.to_string()).as_deref(),
            expected_error
        );
    }
}
