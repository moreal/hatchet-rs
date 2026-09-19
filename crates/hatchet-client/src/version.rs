//! Engine version check.

use crate::{Error, Result};

/// The oldest Hatchet engine this SDK works with.
pub const MIN_ENGINE_VERSION: &str = "v0.80.0";

/// Fails unless `reported` (as returned by `Dispatcher/GetVersion`, e.g.
/// `"v0.107.0"`) is at least [`MIN_ENGINE_VERSION`].
pub(crate) fn ensure_supported(reported: &str) -> Result<()> {
    let found = parse(reported)?;
    let minimum = parse(MIN_ENGINE_VERSION).expect("MIN_ENGINE_VERSION is valid");
    if found < minimum {
        return Err(Error::UnsupportedEngine {
            found: reported.to_string(),
            minimum: MIN_ENGINE_VERSION.to_string(),
        });
    }
    Ok(())
}

/// `"v0.80.0-alpha.1"` → `(0, 80, 0)`. Pre-release tags are ignored.
fn parse(version: &str) -> Result<(u64, u64, u64)> {
    let invalid = || Error::InvalidEngineVersion(version.to_string());
    let core = version.strip_prefix('v').unwrap_or(version);
    let core = core.split_once('-').map_or(core, |(core, _)| core);
    let mut parts = core.split('.').map(|part| part.parse::<u64>().ok());
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(Some(major)), Some(Some(minor)), Some(Some(patch)), None) => {
            Ok((major, minor, patch))
        }
        _ => Err(invalid()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_at_or_above_the_minimum_are_accepted() {
        for version in [
            "v0.80.0",
            "v0.80.1",
            "v0.107.0",
            "v1.0.0",
            "0.80.0",
            "v0.80.0-alpha.1",
        ] {
            ensure_supported(version).unwrap_or_else(|e| panic!("{version}: {e}"));
        }
    }

    #[test]
    fn versions_below_the_minimum_are_rejected_with_both_versions_named() {
        for version in ["v0.79.9", "v0.78.23", "v0.9.200"] {
            let err = ensure_supported(version).unwrap_err();
            assert!(
                matches!(err, Error::UnsupportedEngine { .. }),
                "{version}: {err:?}"
            );
            assert!(err.to_string().contains(version), "{err}");
            assert!(err.to_string().contains("v0.80.0"), "{err}");
        }
    }

    #[test]
    fn unparseable_versions_are_errors() {
        for version in ["", "latest", "v0.80", "v0.x.1", "v1.2.3.4", "v-1.0.0"] {
            let err = ensure_supported(version).unwrap_err();
            assert!(
                matches!(err, Error::InvalidEngineVersion(_)),
                "{version:?}: {err:?}"
            );
        }
    }
}
