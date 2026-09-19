use std::process::ExitCode;

const USAGE: &str = "usage: cargo xtask <subcommand>\n\nNo subcommands are available yet.";

fn run(args: &[String]) -> Result<(), String> {
    match args.first().map(String::as_str) {
        None => Err(USAGE.to_string()),
        Some(other) => Err(format!("unknown subcommand `{other}`\n\n{USAGE}")),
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
