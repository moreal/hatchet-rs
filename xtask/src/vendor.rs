//! `cargo xtask vendor-protos <tag> [--from <checkout>]`: copy the Hatchet
//! protos and OpenAPI spec, unmodified, from the official repository at
//! `<tag>` into `api-contracts/`.
//!
//! Without `--from` it makes a shallow clone of the tag from GitHub. With
//! `--from`, it copies from an existing local clone of the official
//! repository instead, which must have `<tag>` checked out.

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

/// The REST API's OpenAPI spec, relative to `api-contracts/`: a directory of
/// YAML files that refer to each other, copied whole.
pub const OPENAPI_DIR: &str = "openapi";

/// The `tag:` line of `api-contracts/VERSION`, which [`install`] wrote.
#[cfg(test)]
fn vendored_tag(version_file: &str) -> Option<&str> {
    version_file
        .lines()
        .find_map(|line| line.strip_prefix("tag: "))
        .map(str::trim)
}

const RUN_USAGE: &str = "usage: cargo xtask vendor-protos <tag> [--from <checkout>]";

pub fn run(args: &[String], workspace_root: &Path) -> Result<(), String> {
    match args {
        [tag] => run_cloned(tag, workspace_root),
        [tag, flag, checkout] if flag == "--from" => {
            let checkout = Path::new(checkout);
            let commit = local_commit(checkout, tag)?;
            install(
                checkout,
                &workspace_root.join("api-contracts"),
                tag,
                &commit,
            )?;
            println!(
                "vendored {tag} ({commit}) from {} into api-contracts/",
                checkout.display()
            );
            Ok(())
        }
        _ => Err(RUN_USAGE.to_string()),
    }
}

/// The commit `tag` names in the local clone `checkout`, which must be the
/// commit checked out there — otherwise the files on disk are not the tag's.
fn local_commit(checkout: &Path, tag: &str) -> Result<String, String> {
    let dir = checkout.to_string_lossy();
    let tagged = git(&[
        "-C",
        &dir,
        "rev-parse",
        "--verify",
        &format!("{tag}^{{commit}}"),
    ])?
    .trim()
    .to_string();
    let head = git(&["-C", &dir, "rev-parse", "HEAD"])?.trim().to_string();
    if head != tagged {
        return Err(format!(
            "{} has {head} checked out, not {tag} ({tagged})",
            checkout.display()
        ));
    }
    Ok(tagged)
}

fn run_cloned(tag: &str, workspace_root: &Path) -> Result<(), String> {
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

/// Replaces `dest` with the protos, the OpenAPI tree and LICENSE from
/// `checkout`, plus a
/// `VERSION` file recording where they came from.
fn install(checkout: &Path, dest: &Path, tag: &str, commit: &str) -> Result<(), String> {
    if dest.exists() {
        fs::remove_dir_all(dest).map_err(|e| format!("clearing {}: {e}", dest.display()))?;
    }
    for file in PROTO_FILES {
        copy(&checkout.join("api-contracts").join(file), &dest.join(file))?;
    }
    copy_dir(
        &checkout.join("api-contracts").join(OPENAPI_DIR),
        &dest.join(OPENAPI_DIR),
    )?;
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

/// Copies the directory tree `from` to `to`, files only, keeping the layout.
fn copy_dir(from: &Path, to: &Path) -> Result<(), String> {
    let entries = fs::read_dir(from).map_err(|e| format!("reading {}: {e}", from.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("reading {}: {e}", from.display()))?;
        let path = entry.path();
        let target = to.join(entry.file_name());
        let kind = entry
            .file_type()
            .map_err(|e| format!("reading {}: {e}", path.display()))?;
        if kind.is_dir() {
            copy_dir(&path, &target)?;
        } else {
            copy(&path, &target)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// Builds a fake upstream checkout containing every expected proto, a
    /// two-level OpenAPI tree, and the upstream LICENSE.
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
        let nested = dir
            .path()
            .join("api-contracts/openapi/components/schemas/_index.yaml");
        fs::create_dir_all(nested.parent().unwrap()).unwrap();
        fs::write(nested, "Tenant:\n  $ref: ./tenant.yaml#/Tenant\n").unwrap();
        fs::write(dir.path().join("LICENSE"), "MIT upstream\n").unwrap();
        dir
    }

    #[test]
    fn install_copies_the_protos_the_openapi_tree_the_license_and_version() {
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
        // The REST client's spec travels with the protos, byte for byte and
        // with its directory layout, so `cargo xtask check-rest` can resolve
        // `$ref`s between its files.
        assert_eq!(
            fs::read_to_string(dest.join("openapi/openapi.yaml")).unwrap(),
            "openapi: 3.1.0\n"
        );
        assert_eq!(
            fs::read_to_string(dest.join("openapi/components/schemas/_index.yaml")).unwrap(),
            "Tenant:\n  $ref: ./tenant.yaml#/Tenant\n"
        );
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
    fn install_names_a_missing_openapi_tree() {
        let checkout = fake_checkout();
        fs::remove_dir_all(checkout.path().join("api-contracts/openapi")).unwrap();
        let dest_parent = tempfile::tempdir().unwrap();

        let err = install(
            checkout.path(),
            &dest_parent.path().join("api-contracts"),
            "v0.107.0",
            "22e6fc9",
        )
        .unwrap_err();

        assert!(err.contains("openapi"), "{err}");
    }

    /// Makes `dir` a git repository with everything in it committed and
    /// tagged `tag`, without depending on the user's git identity or signing
    /// configuration.
    fn commit_and_tag(dir: &Path, tag: &str) {
        let dir = dir.to_string_lossy();
        let quiet = [
            "-c",
            "user.name=xtask",
            "-c",
            "user.email=xtask@example.invalid",
        ];
        let unsigned = ["-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false"];
        git(&["-C", &dir, "init", "--quiet"]).unwrap();
        git(&["-C", &dir, "add", "-A"]).unwrap();
        let mut commit = vec!["-C", &*dir];
        commit.extend(quiet);
        commit.extend(unsigned);
        commit.extend(["commit", "--quiet", "--no-verify", "-m", "fixture"]);
        git(&commit).unwrap();
        // Annotated, like upstream's release tags, and because a user's
        // configuration may refuse lightweight ones.
        let mut tag_it = vec!["-C", &*dir];
        tag_it.extend(quiet);
        tag_it.extend(unsigned);
        tag_it.extend(["tag", "--annotate", "-m", "fixture", tag]);
        git(&tag_it).unwrap();
    }

    #[test]
    fn run_from_a_local_checkout_installs_its_tag() {
        let checkout = fake_checkout();
        commit_and_tag(checkout.path(), "v0.107.0");
        let head = git(&[
            "-C",
            &checkout.path().to_string_lossy(),
            "rev-parse",
            "HEAD",
        ])
        .unwrap()
        .trim()
        .to_string();
        let root = tempfile::tempdir().unwrap();

        let from = checkout.path().to_string_lossy().into_owned();
        run(
            &["v0.107.0".to_string(), "--from".to_string(), from],
            root.path(),
        )
        .unwrap();

        let version = fs::read_to_string(root.path().join("api-contracts/VERSION")).unwrap();
        assert!(version.contains(&format!("commit: {head}\n")), "{version}");
        assert!(
            root.path()
                .join("api-contracts/openapi/openapi.yaml")
                .exists()
        );
    }

    #[test]
    fn run_from_refuses_a_checkout_that_is_not_at_the_tag() {
        let checkout = fake_checkout();
        commit_and_tag(checkout.path(), "v0.106.0");
        let root = tempfile::tempdir().unwrap();

        let from = checkout.path().to_string_lossy().into_owned();
        let err = run(
            &["v0.107.0".to_string(), "--from".to_string(), from],
            root.path(),
        )
        .unwrap_err();

        assert!(err.contains("v0.107.0"), "{err}");
        assert!(!root.path().join("api-contracts").exists());
    }

    #[test]
    fn run_rejects_a_from_without_a_checkout() {
        let root = tempfile::tempdir().unwrap();
        let err = run(&["v0.107.0".to_string(), "--from".to_string()], root.path()).unwrap_err();
        assert!(err.contains("usage"), "{err}");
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
