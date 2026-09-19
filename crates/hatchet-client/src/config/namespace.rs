//! Namespace normalisation: a lowercase prefix ending in `_`, applied to
//! workflow names, event keys, and triggered run names — never to cron
//! expressions.

/// `"Dev"` → `"dev_"`; an empty namespace stays empty.
pub(crate) fn normalize(namespace: &str) -> String {
    if namespace.is_empty() {
        return String::new();
    }
    let lower = namespace.to_lowercase();
    if lower.ends_with('_') {
        lower
    } else {
        format!("{lower}_")
    }
}

/// Prefixes `name` with the already-normalised `namespace` unless it is
/// already there.
pub(crate) fn apply(namespace: &str, name: &str) -> String {
    if namespace.is_empty() || name.starts_with(namespace) {
        name.to_string()
    } else {
        format!("{namespace}{name}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizing_lowercases_and_appends_an_underscore() {
        assert_eq!(normalize("Dev"), "dev_");
    }

    #[test]
    fn normalizing_does_not_double_the_underscore() {
        assert_eq!(normalize("dev_"), "dev_");
        assert_eq!(normalize("DEV_"), "dev_");
    }

    #[test]
    fn empty_namespace_stays_empty() {
        assert_eq!(normalize(""), "");
        assert_eq!(apply("", "agent-run"), "agent-run");
    }

    #[test]
    fn applying_prefixes_the_name() {
        assert_eq!(apply("dev_", "agent-run"), "dev_agent-run");
    }

    #[test]
    fn applying_does_not_prefix_twice() {
        assert_eq!(apply("dev_", "dev_agent-run"), "dev_agent-run");
    }
}
