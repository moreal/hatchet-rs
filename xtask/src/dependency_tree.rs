//! Acceptance criterion 4 of P9: `hatchet-client` links no HTTP client
//! unless its `rest` feature asks for one; criterion 1 of P10: no
//! OpenTelemetry unless its `otel` feature asks, and never the OpenTelemetry
//! SDK. Checked on the resolved dependency graph (`cargo tree`), not on the
//! manifest, so a transitive path would be caught too.

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::process::Command;

    /// Package names in `hatchet-client`'s normal (non-dev, non-build)
    /// dependency graph for the host, built with `flags`. `None` when
    /// `cargo tree` cannot be run here at all.
    fn normal_dependencies(flags: &[&str]) -> Option<Vec<String>> {
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("xtask lives in the workspace root");
        let output = match Command::new(cargo)
            .current_dir(root)
            .args(["tree", "-p", "hatchet-client", "-e", "normal"])
            .args(["--prefix", "none", "--format", "{p}", "--locked"])
            .args(flags)
            .output()
        {
            Ok(output) => output,
            Err(error) => {
                eprintln!("skipped: cargo could not be run: {error}");
                return None;
            }
        };
        let stderr = String::from_utf8_lossy(&output.stderr);
        if !output.status.success() && stderr.contains("no such command") {
            eprintln!("skipped: this cargo has no `tree`: {stderr}");
            return None;
        }
        assert!(
            output.status.success(),
            "cargo tree {flags:?} failed: {stderr}"
        );
        Some(
            String::from_utf8_lossy(&output.stdout)
                .lines()
                .filter_map(|line| line.split_whitespace().next())
                .map(str::to_string)
                .collect(),
        )
    }

    fn has(names: &[String], name: &str) -> bool {
        names.iter().any(|n| n == name)
    }

    #[test]
    fn hatchet_client_links_no_http_client_without_the_rest_feature() {
        let Some(default) = normal_dependencies(&[]) else {
            return;
        };
        assert!(
            has(&default, "tonic"),
            "control: the listing is real: {default:?}"
        );
        for absent in ["reqwest", "hatchet-rest", "url"] {
            assert!(
                !has(&default, absent),
                "{absent} is in hatchet-client's default dependency graph: {default:?}"
            );
        }

        // The control: the feature does bring it.
        let with_rest = normal_dependencies(&["--features", "rest"]).expect("cargo tree ran once");
        assert!(has(&with_rest, "reqwest"), "{with_rest:?}");
        assert!(has(&with_rest, "hatchet-rest"), "{with_rest:?}");
    }

    #[test]
    fn the_rest_feature_follows_the_tls_choice_rather_than_its_own_defaults() {
        let Some(aws_lc) = normal_dependencies(&[
            "--no-default-features",
            "--features",
            "rest,tls-aws-lc,tls-webpki-roots",
        ]) else {
            return;
        };
        assert!(has(&aws_lc, "reqwest"), "control: {aws_lc:?}");
        assert!(has(&aws_lc, "aws-lc-rs"), "control: {aws_lc:?}");
        assert!(
            !has(&aws_lc, "ring"),
            "a tls-aws-lc build with `rest` links ring as well: {aws_lc:?}"
        );
    }

    /// P10 criterion 1: OpenTelemetry is linked only with the `otel` feature,
    /// and even then only its API — the SDK and every exporter stay the
    /// user's choice.
    #[test]
    fn opentelemetry_is_linked_only_with_the_otel_feature_and_its_sdk_never() {
        let Some(default) = normal_dependencies(&[]) else {
            return;
        };
        let bare = normal_dependencies(&["--no-default-features"]).expect("cargo tree ran once");
        let rest = normal_dependencies(&["--features", "rest"]).expect("cargo tree ran once");
        for names in [&default, &bare, &rest] {
            assert!(
                has(names, "tonic"),
                "control: the listing is real: {names:?}"
            );
            for absent in [
                "opentelemetry",
                "tracing-opentelemetry",
                "opentelemetry_sdk",
            ] {
                assert!(
                    !has(names, absent),
                    "{absent} is in hatchet-client's graph without `otel`: {names:?}"
                );
            }
        }

        // The control: the feature does bring the API.
        let with_otel = normal_dependencies(&["--features", "otel"]).expect("cargo tree ran once");
        assert!(has(&with_otel, "opentelemetry"), "{with_otel:?}");
        assert!(has(&with_otel, "tracing-opentelemetry"), "{with_otel:?}");
        assert!(
            !has(&with_otel, "opentelemetry_sdk"),
            "the OpenTelemetry SDK is the user's choice, never this crate's: {with_otel:?}"
        );
    }
}
