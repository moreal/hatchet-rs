//! `cargo xtask vendor-protos <tag>`: copy the Hatchet protos, unmodified,
//! from the official repository at `<tag>` into `api-contracts/`.

use std::fs;
use std::path::Path;
use std::process::Command;

pub const UPSTREAM: &str = "https://github.com/hatchet-dev/hatchet.git";

/// Every proto the SDK compiles, relative to `api-contracts/`.
pub const PROTO_FILES: [&str; 7] = [
    "dispatcher/dispatcher.proto",
    "events/events.proto",
    "workflows/workflows.proto",
    "v1/workflows.proto",
    "v1/dispatcher.proto",
    "v1/shared/condition.proto",
    "v1/shared/trigger.proto",
];

/// The `tag:` line of `api-contracts/VERSION`, which [`install`] wrote.
#[cfg(test)]
fn vendored_tag(version_file: &str) -> Option<&str> {
    version_file
        .lines()
        .find_map(|line| line.strip_prefix("tag: "))
        .map(str::trim)
}

pub fn run(args: &[String], workspace_root: &Path) -> Result<(), String> {
    let [tag] = args else {
        return Err("usage: cargo xtask vendor-protos <tag>".to_string());
    };

    let checkout = std::env::temp_dir().join(format!("hatchet-vendor-{}", std::process::id()));
    if checkout.exists() {
        fs::remove_dir_all(&checkout)
            .map_err(|e| format!("clearing {}: {e}", checkout.display()))?;
    }

    let result = clone_at(tag, &checkout).and_then(|commit| {
        install(
            &checkout,
            &workspace_root.join("api-contracts"),
            tag,
            &commit,
        )?;
        println!("vendored {tag} ({commit}) into api-contracts/");
        Ok(())
    });
    let _ = fs::remove_dir_all(&checkout);
    result
}

/// Sparse, shallow clone of `tag`; returns the commit it points at.
fn clone_at(tag: &str, checkout: &Path) -> Result<String, String> {
    git(&[
        "clone",
        "--quiet",
        "--depth",
        "1",
        "--branch",
        tag,
        "--filter=blob:none",
        "--sparse",
        UPSTREAM,
        &checkout.to_string_lossy(),
    ])?;
    let dir = checkout.to_string_lossy();
    git(&["-C", &dir, "sparse-checkout", "set", "api-contracts"])?;
    Ok(git(&["-C", &dir, "rev-parse", "HEAD"])?.trim().to_string())
}

fn git(args: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .args(args)
        .output()
        .map_err(|e| format!("running git: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Replaces `dest` with the protos and LICENSE from `checkout`, plus a
/// `VERSION` file recording where they came from.
fn install(checkout: &Path, dest: &Path, tag: &str, commit: &str) -> Result<(), String> {
    if dest.exists() {
        fs::remove_dir_all(dest).map_err(|e| format!("clearing {}: {e}", dest.display()))?;
    }
    for file in PROTO_FILES {
        copy(&checkout.join("api-contracts").join(file), &dest.join(file))?;
    }
    copy(&checkout.join("LICENSE"), &dest.join("LICENSE"))?;
    let version = format!("tag: {tag}\ncommit: {commit}\nsource: {UPSTREAM}\n");
    fs::write(dest.join("VERSION"), version).map_err(|e| format!("writing VERSION: {e}"))
}

fn copy(from: &Path, to: &Path) -> Result<(), String> {
    let parent = to.parent().expect("destination has a parent");
    fs::create_dir_all(parent).map_err(|e| format!("creating {}: {e}", parent.display()))?;
    fs::copy(from, to)
        .map(drop)
        .map_err(|e| format!("copying {}: {e}", from.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// Builds a fake upstream checkout containing every expected proto, the
    /// upstream LICENSE, and one file that must not be copied.
    fn fake_checkout() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for file in PROTO_FILES {
            let path = dir.path().join("api-contracts").join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, format!("// {file}\n")).unwrap();
        }
        let openapi = dir.path().join("api-contracts/openapi/openapi.yaml");
        fs::create_dir_all(openapi.parent().unwrap()).unwrap();
        fs::write(openapi, "openapi: 3.1.0\n").unwrap();
        fs::write(dir.path().join("LICENSE"), "MIT upstream\n").unwrap();
        dir
    }

    #[test]
    fn install_copies_exactly_the_protos_license_and_version() {
        let checkout = fake_checkout();
        let dest_parent = tempfile::tempdir().unwrap();
        let dest = dest_parent.path().join("api-contracts");

        install(checkout.path(), &dest, "v0.107.0", "22e6fc9").unwrap();

        for file in PROTO_FILES {
            assert_eq!(
                fs::read_to_string(dest.join(file)).unwrap(),
                format!("// {file}\n")
            );
        }
        assert_eq!(
            fs::read_to_string(dest.join("LICENSE")).unwrap(),
            "MIT upstream\n"
        );
        assert_eq!(
            fs::read_to_string(dest.join("VERSION")).unwrap(),
            "tag: v0.107.0\ncommit: 22e6fc9\nsource: https://github.com/hatchet-dev/hatchet.git\n"
        );
        assert!(!dest.join("openapi").exists());
    }

    #[test]
    fn install_removes_files_left_over_from_a_previous_version() {
        let checkout = fake_checkout();
        let dest_parent = tempfile::tempdir().unwrap();
        let dest = dest_parent.path().join("api-contracts");
        fs::create_dir_all(dest.join("old")).unwrap();
        fs::write(dest.join("old/removed.proto"), "stale").unwrap();

        install(checkout.path(), &dest, "v0.107.0", "22e6fc9").unwrap();

        assert!(!dest.join("old").exists());
    }

    #[test]
    fn install_names_the_missing_proto() {
        let checkout = fake_checkout();
        fs::remove_file(checkout.path().join("api-contracts/v1/dispatcher.proto")).unwrap();
        let dest_parent = tempfile::tempdir().unwrap();

        let err = install(
            checkout.path(),
            &dest_parent.path().join("api-contracts"),
            "v0.107.0",
            "22e6fc9",
        )
        .unwrap_err();

        assert!(err.contains("v1/dispatcher.proto"), "{err}");
    }

    #[test]
    fn run_requires_a_tag() {
        let root = tempfile::tempdir().unwrap();
        let err = run(&[], root.path()).unwrap_err();
        assert!(err.contains("usage"), "{err}");
    }

    #[test]
    fn vendored_tag_reads_the_tag_line() {
        let version = "tag: v0.107.0\ncommit: 22e6fc9\nsource: x\n";
        assert_eq!(vendored_tag(version), Some("v0.107.0"));
        assert_eq!(vendored_tag("commit: 22e6fc9\n"), None);
    }

    /// `hatchet_proto::HATCHET_VERSION` states which upstream release the
    /// committed protos came from, so it must agree with `VERSION`.
    ///
    /// The constant is read out of the source text rather than by depending on
    /// `hatchet-proto`: a dev-dependency would make `cargo test -p xtask`
    /// compile the whole generated prost/tonic crate to read one string.
    #[test]
    fn hatchet_version_constant_matches_the_vendored_tag() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let version = fs::read_to_string(root.join("api-contracts/VERSION")).unwrap();
        let tag = vendored_tag(&version).expect("api-contracts/VERSION has a tag line");

        let source = fs::read_to_string(root.join("crates/hatchet-proto/src/lib.rs")).unwrap();
        let declared = source
            .lines()
            .find_map(|line| {
                line.trim()
                    .strip_prefix("pub const HATCHET_VERSION: &str = ")
            })
            .and_then(|rest| rest.trim_end_matches(';').trim().strip_prefix('"'))
            .and_then(|rest| rest.strip_suffix('"'))
            .expect("hatchet-proto declares HATCHET_VERSION as a string literal");

        assert_eq!(
            declared, tag,
            "hatchet_proto::HATCHET_VERSION is stale; api-contracts/VERSION says {tag}"
        );
    }
}
