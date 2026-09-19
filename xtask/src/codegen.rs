//! `cargo xtask codegen`: generate the committed prost/tonic code in
//! `crates/hatchet-proto/src/gen/` from `api-contracts/`.

use std::fs;
use std::path::Path;

use crate::vendor::PROTO_FILES;

const GEN_DIR: &str = "crates/hatchet-proto/src/gen";

pub fn run(args: &[String], workspace_root: &Path) -> Result<(), String> {
    if !args.is_empty() {
        return Err("usage: cargo xtask codegen".to_string());
    }
    let out_dir = workspace_root.join(GEN_DIR);
    if out_dir.exists() {
        fs::remove_dir_all(&out_dir).map_err(|e| format!("clearing {}: {e}", out_dir.display()))?;
    }
    fs::create_dir_all(&out_dir).map_err(|e| format!("creating {}: {e}", out_dir.display()))?;
    generate(&workspace_root.join("api-contracts"), &out_dir)?;
    println!("generated {GEN_DIR}/");
    Ok(())
}

/// Compiles every proto in one pass with `api_contracts` as the include root.
/// Server code is generated too, behind the `server` feature (mock servers).
fn generate(api_contracts: &Path, out_dir: &Path) -> Result<(), String> {
    let protoc =
        protoc_bin_vendored::protoc_bin_path().map_err(|e| format!("locating protoc: {e}"))?;
    // SAFETY: the only environment access in this binary; always the same value.
    unsafe { std::env::set_var("PROTOC", protoc) };

    let protos = PROTO_FILES.map(|file| api_contracts.join(file));
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .server_mod_attribute(".", "#[cfg(feature = \"server\")]")
        .out_dir(out_dir)
        .compile_protos(&protos, &[api_contracts.to_path_buf()])
        .map_err(|e| format!("compiling protos: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn workspace_root() -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .to_path_buf()
    }

    /// Determinism and freshness in one: regenerating from the vendored
    /// protos must reproduce the committed files byte for byte.
    #[test]
    fn committed_code_matches_a_fresh_generation() {
        let root = workspace_root();
        let fresh = tempfile::tempdir().unwrap();

        generate(&root.join("api-contracts"), fresh.path()).unwrap();

        let committed = root.join(GEN_DIR);
        let mut names: Vec<_> = fs::read_dir(fresh.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(names, ["_.rs", "v1.rs"]);
        for name in names {
            assert!(
                fs::read(fresh.path().join(&name)).unwrap()
                    == fs::read(committed.join(&name)).unwrap(),
                "{} is stale; run `cargo xtask codegen`",
                name.to_string_lossy()
            );
        }
    }

    #[test]
    fn run_rejects_arguments() {
        let err = run(&["extra".to_string()], &workspace_root()).unwrap_err();
        assert!(err.contains("usage"), "{err}");
    }
}
