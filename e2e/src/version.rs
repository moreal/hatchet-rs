//! Engine version comparison.
//!
//! `hatchet-client` compares versions internally but does not export how, so
//! the check has its own, deliberately small: `v<major>.<minor>.<patch>`,
//! with the `v` optional and a `-pre`/`+build` tail ignored.

/// Whether `found` (as the engine reports it, e.g. `"v0.107.0"`) is at least
/// `minimum`. `None` when either is not a version.
pub fn at_least(found: &str, minimum: &str) -> Option<bool> {
    Some(parse(found)? >= parse(minimum)?)
}

/// Whether `a` and `b` name the same version. `None` when either is not a
/// version.
pub fn same(a: &str, b: &str) -> Option<bool> {
    Some(parse(a)? == parse(b)?)
}

fn parse(version: &str) -> Option<(u64, u64, u64)> {
    let version = version.trim();
    let version = version.strip_prefix('v').unwrap_or(version);
    let core = version.split(['-', '+']).next()?;
    let numbers: Vec<u64> = core
        .split('.')
        .map(|part| part.parse().ok())
        .collect::<Option<_>>()?;
    match numbers.as_slice() {
        [major, minor, patch] => Some((*major, *minor, *patch)),
        _ => None,
    }
}
#[cfg(test)]
mod tests {
    use super::{at_least, same};

    #[test]
    fn compares_numerically_not_as_text() {
        assert_eq!(at_least("v0.107.0", "v0.98.0"), Some(true));
    }

    #[test]
    fn an_older_engine_is_below() {
        assert_eq!(at_least("v0.80.0", "v0.98.0"), Some(false));
    }

    #[test]
    fn the_same_version_is_at_least_itself() {
        assert_eq!(at_least("v0.98.0", "v0.98.0"), Some(true));
    }

    #[test]
    fn a_missing_v_and_a_prerelease_or_build_tail_are_ignored() {
        assert_eq!(at_least("0.107.0-rc.1", "v0.107.0"), Some(true));
        assert_eq!(same("v0.80.0+abc", "0.80.0"), Some(true));
    }

    #[test]
    fn different_versions_are_not_the_same() {
        assert_eq!(same("v0.80.0", "v0.107.0"), Some(false));
    }

    #[test]
    fn what_is_not_a_version_compares_as_nothing() {
        assert_eq!(at_least("latest", "v0.98.0"), None);
        assert_eq!(at_least("v1.2", "v0.98.0"), None);
        assert_eq!(same("v0.80.0", "v0.80.0.1"), None);
    }
}
