mod check_rest;
mod codegen;
#[cfg(test)]
mod dependency_tree;
mod package_files;
mod vendor;

use std::path::PathBuf;
use std::process::ExitCode;

const USAGE: &str = "usage: cargo xtask <subcommand>

subcommands:
  vendor-protos <tag> [--from <checkout>]
                        copy api-contracts/ protos and the OpenAPI spec from the
                        official Hatchet repository (or a local clone of it)
  codegen               regenerate crates/hatchet-proto/src/gen/ from api-contracts/
  sync-package-files    copy the licences each publishable crate must package
  check-rest            check hatchet-rest's operations against api-contracts/openapi/";

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask lives one level below the workspace root")
        .to_path_buf()
}

fn run(args: &[String]) -> Result<(), String> {
    match args.split_first() {
        None => Err(USAGE.to_string()),
        Some((subcommand, rest)) => match subcommand.as_str() {
            "vendor-protos" => vendor::run(rest, &workspace_root()),
            "codegen" => codegen::run(rest, &workspace_root()),
            "sync-package-files" => package_files::run(rest, &workspace_root()),
            "check-rest" => check_rest::run(rest, &workspace_root()),
            other => Err(format!("unknown subcommand `{other}`\n\n{USAGE}")),
        },
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::run;

    #[test]
    fn no_subcommand_is_an_error_listing_usage() {
        let err = run(&[]).unwrap_err();
        assert!(err.contains("usage"), "{err}");
    }

    #[test]
    fn unknown_subcommand_is_an_error_naming_it() {
        let err = run(&["bogus".to_string()]).unwrap_err();
        assert!(err.contains("bogus"), "{err}");
    }
}
