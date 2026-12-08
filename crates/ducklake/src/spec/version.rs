use std::fmt;
use std::str::FromStr;

use crate::DucklakeError;

/// A version of the DuckLake specification.
///
/// Versions are ordered chronologically such that newer versions compare greater than older ones.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, strum::EnumIter)]
pub(crate) enum SpecVersion {
    V0_1,
    V0_2,
    V0_3,
    V0_4,
    V1_0,
}

impl SpecVersion {
    /// The most recent version of the specification. New catalogs are created with this version.
    pub(crate) const LATEST: Self = Self::V1_0;

    /// The oldest version of the specification that can be used without upgrading the catalog.
    pub(crate) const MIN_CURRENT: Self = Self::V1_0;

    /// The string representation of the version as stored in the catalog.
    pub(crate) fn as_str(self) -> &'static str {
        use SpecVersion::*;
        match self {
            V0_1 => "0.1",
            V0_2 => "0.2",
            V0_3 => "0.3",
            V0_4 => "0.4",
            V1_0 => "1.0",
        }
    }

    /// Whether catalogs of this version can be used without upgrading them.
    pub(crate) fn is_current(self) -> bool {
        self >= Self::MIN_CURRENT
    }
}

impl fmt::Display for SpecVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SpecVersion {
    type Err = DucklakeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        use strum::IntoEnumIterator;
        Self::iter()
            .find(|version| version.as_str() == s)
            .ok_or_else(|| DucklakeError::UnsupportedVersion(s.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use strum::IntoEnumIterator;

    use super::*;

    #[test]
    fn test_round_trip() {
        for version in SpecVersion::iter() {
            assert_eq!(version.as_str().parse::<SpecVersion>().unwrap(), version);
        }
    }

    #[rstest]
    #[case("0.5")]
    #[case("1.0-dev1")]
    #[case("1")]
    #[case("")]
    fn test_parse_unsupported(#[case] input: &str) {
        let error = input.parse::<SpecVersion>().unwrap_err();
        assert!(matches!(error, DucklakeError::UnsupportedVersion(v) if v == input));
    }

    #[test]
    fn test_order_is_chronological() {
        let versions = SpecVersion::iter().collect::<Vec<_>>();
        assert!(versions.is_sorted());
        assert_eq!(versions.last(), Some(&SpecVersion::LATEST));
    }

    #[rstest]
    #[case(SpecVersion::V0_4, false)]
    #[case(SpecVersion::V1_0, true)]
    fn test_is_current(#[case] version: SpecVersion, #[case] expected: bool) {
        assert_eq!(version.is_current(), expected);
    }
}
