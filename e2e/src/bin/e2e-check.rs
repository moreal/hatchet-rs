//! The e2e check: waits for the engine and the worker, runs every scenario
//! in `hatchet_e2e::checks` against them, prints a PASS/FAIL/SKIP table,
//! and exits 0 only if nothing failed.
//!
//! Reads the same `HATCHET_CLIENT_*` variables as the worker, plus
//! `E2E_EXPECT_ENGINE_VERSION` (fail unless the engine reports this
//! version) and `E2E_FORCE_FAIL` (turn this scenario's result into a
//! failure, to see the failure path end to end).

use std::process::ExitCode;
use std::time::Instant;

use hatchet_e2e::checks::{self, Env};
use hatchet_e2e::report::{Report, Row, Status};

#[tokio::main]
async fn main() -> ExitCode {
    // The SDK's own warnings only; the check prints its progress itself.
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_target(false)
        .with_max_level(tracing::Level::WARN)
        .init();
    let expected = non_empty_var("E2E_EXPECT_ENGINE_VERSION");
    let forced = non_empty_var("E2E_FORCE_FAIL");

    let mut report = Report::default();
    let started = Instant::now();
    match Env::connect(expected.as_deref()).await {
        Ok(env) => {
            let detail = format!("hatchet-lite {}; batching: {}", env.version, env.batching);
            report.push(
                Row::new("engine-ready", Status::Pass, detail, started.elapsed())
                    .forced(forced.as_deref()),
            );
            checks::run_all(&env, &mut report, forced.as_deref()).await;
        }
        Err(reason) => {
            report.push(Row::new(
                "engine-ready",
                Status::Fail,
                reason,
                started.elapsed(),
            ));
        }
    }

    print!("{}", report.render());
    let failed = report.count(Status::Fail);
    if failed == 0 {
        println!("e2e-check: PASS");
        ExitCode::SUCCESS
    } else {
        println!("e2e-check: FAIL ({failed} failed)");
        ExitCode::FAILURE
    }
}

fn non_empty_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}
