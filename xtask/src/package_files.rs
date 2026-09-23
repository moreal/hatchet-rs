//! `cargo xtask sync-package-files`: refresh the copies that cargo needs
//! inside each publishable crate.
//!
//! `cargo package` only picks up files under the crate root, so the licences
//! (and the upstream Hatchet notice) have to exist twice. The single source of
//! truth stays at the workspace root; this subcommand copies it, and the test
//! below fails when a copy drifts.

use std::fs;
use std::path::Path;

/// `(source, copy)`, both relative to the workspace root.
pub const COPIES: [(&str, &str); 7] = [
    ("LICENSE-MIT", "crates/hatchet-client/LICENSE-MIT"),
    ("LICENSE-APACHE", "crates/hatchet-client/LICENSE-APACHE"),
    ("LICENSE-MIT", "crates/hatchet-proto/LICENSE-MIT"),
    ("LICENSE-APACHE", "crates/hatchet-proto/LICENSE-APACHE"),
    (
        "api-contracts/LICENSE",
        "crates/hatchet-proto/LICENSE-HATCHET",
    ),
    // No LICENSE-HATCHET here: the vendored OpenAPI spec is read by the
    // xtask only and is not packaged with hatchet-rest.
    ("LICENSE-MIT", "crates/hatchet-rest/LICENSE-MIT"),
    ("LICENSE-APACHE", "crates/hatchet-rest/LICENSE-APACHE"),
];

pub fn run(args: &[String], workspace_root: &Path) -> Result<(), String> {
    if !args.is_empty() {
        return Err("usage: cargo xtask sync-package-files".to_string());
    }
    for (source, copy) in COPIES {
        let from = workspace_root.join(source);
        let to = workspace_root.join(copy);
        fs::copy(&from, &to).map_err(|e| format!("copying {source} to {copy}: {e}"))?;
        println!("{copy} <- {source}");
    }
    Ok(())
}

/// The body of the first ```` ```rust ```` block in `markdown`.
#[cfg(test)]
fn first_rust_block(markdown: &str) -> Option<String> {
    let mut lines = markdown.lines().skip_while(|line| line.trim() != "```rust");
    lines.next()?;
    let block: Vec<&str> = lines.take_while(|line| line.trim() != "```").collect();
    Some(block.join("\n"))
}

/// An example's code, without its leading `//!` header.
#[cfg(test)]
fn example_body(source: &str) -> String {
    source
        .lines()
        .skip_while(|line| line.starts_with("//!"))
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workspace_root() -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .to_path_buf()
    }

    /// Every packaged copy must be byte-identical to the file it came from.
    #[test]
    fn packaged_copies_match_their_sources() {
        let root = workspace_root();
        for (source, copy) in COPIES {
            let from =
                fs::read(root.join(source)).unwrap_or_else(|e| panic!("reading {source}: {e}"));
            let to = fs::read(root.join(copy)).unwrap_or_else(|e| {
                panic!("reading {copy}: {e}; run `cargo xtask sync-package-files`")
            });
            assert!(
                from == to,
                "{copy} differs from {source}; run `cargo xtask sync-package-files`"
            );
        }
    }

    #[test]
    fn run_rejects_arguments() {
        let err = run(&["extra".to_string()], &workspace_root()).unwrap_err();
        assert!(err.contains("usage"), "{err}");
    }

    /// The packaged README's quick start is `examples/standalone_task.rs`, so
    /// that CI (`cargo build --examples`) compiles the code users copy.
    #[test]
    fn the_client_readme_quick_start_is_the_standalone_task_example() {
        let root = workspace_root();
        let readme = fs::read_to_string(root.join("crates/hatchet-client/README.md")).unwrap();
        let example =
            fs::read_to_string(root.join("crates/hatchet-client/examples/standalone_task.rs"))
                .unwrap();

        let quick_start = first_rust_block(&readme).expect("the README has a ```rust block");
        assert_eq!(
            quick_start.trim(),
            example_body(&example),
            "the README's quick start no longer matches examples/standalone_task.rs"
        );
    }

    /// The root README shows the same quick start, so the two cannot drift
    /// apart and only one of them be the code CI compiles.
    #[test]
    fn the_root_readme_quick_start_is_the_standalone_task_example() {
        let root = workspace_root();
        let readme = fs::read_to_string(root.join("README.md")).unwrap();
        let example =
            fs::read_to_string(root.join("crates/hatchet-client/examples/standalone_task.rs"))
                .unwrap();

        let quick_start = first_rust_block(&readme).expect("the README has a ```rust block");
        assert_eq!(
            quick_start.trim(),
            example_body(&example),
            "the root README's quick start no longer matches examples/standalone_task.rs"
        );
    }

    #[test]
    fn first_rust_block_takes_only_the_first_block() {
        let markdown = "intro\n\n```rust\nlet a = 1;\n```\n\ntext\n\n```rust\nlet b = 2;\n```\n";
        assert_eq!(first_rust_block(markdown).unwrap(), "let a = 1;");
        assert_eq!(first_rust_block("no code here\n"), None);
    }

    #[test]
    fn example_body_drops_the_doc_header() {
        assert_eq!(
            example_body("//! why\n//!\n\nfn main() {}\n"),
            "fn main() {}"
        );
    }
}
