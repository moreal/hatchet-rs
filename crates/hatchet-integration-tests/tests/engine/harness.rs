//! One real engine per test binary.
//!
//! # Who owns what
//!
//! `#[tokio::test]` builds a fresh current-thread runtime for every test and
//! drops it when the test returns. Anything long-lived built on such a runtime
//! — a Docker connection, a container handle — stops working the moment the
//! test that happened to create it finishes. So the harness owns a dedicated
//! multi-thread runtime in a `static` and performs *every* Docker operation on
//! it. What the tests get back is plain data: the mapped gRPC port, a tenant
//! token, and the engine's version string. Each test builds its own
//! [`hatchet_client::Client`] on its own runtime from that data.
//!
//! Tests share the engine, so each one takes its own lowercase namespace
//! (see [`namespace`]) and its own worker name.

// The later H8 tasks use more of this than the first one does.
#![allow(dead_code)]

use std::{
    error::Error,
    fmt::Write as _,
    future::Future,
    process::Command,
    sync::{Mutex, OnceLock},
    time::Duration,
};

use hatchet_client::{Client, TlsStrategy};
use rand::Rng;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{CmdWaitFor, ExecCommand, Healthcheck, WaitFor},
    runners::AsyncRunner,
};

/// Boxed error: the harness reports failures by panicking with a description,
/// so nothing downstream matches on the error type.
type BoxError = Box<dyn Error + Send + Sync>;

/// The label every container the harness starts carries, so a crashed run's
/// leftovers can be found and removed by the next one.
const LABEL_KEY: &str = "hatchet-rs-it";
const LABEL_VALUE: &str = "1";

/// Prefix for the per-session network and the container names. Also what the
/// leftover sweep looks for when removing networks, which testcontainers
/// creates without labels.
const NAME_PREFIX: &str = "hatchet-rs-it";

/// The tenant `hatchet-lite` seeds on first boot.
const TENANT_ID: &str = "707d0855-80ab-4e1f-a156-f1c4546cbf52";

const HATCHET_IMAGE: &str = "ghcr.io/hatchet-dev/hatchet/hatchet-lite";
const DEFAULT_ENGINE_VERSION: &str = "v0.107.0";
const POSTGRES_IMAGE: &str = "postgres";
const POSTGRES_TAG: &str = "15";
const GRPC_PORT: u16 = 7077;

/// How long the engine gets to become usable, image pull excluded.
const START_LIMIT: Duration = Duration::from_secs(120);
/// How long a single run may take before a test gives up on it.
pub const RUN_LIMIT: Duration = Duration::from_secs(60);
/// The gap between readiness attempts.
const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// The runtime that owns every Docker connection and container handle.
fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("hatchet-it-docker")
            .enable_all()
            .build()
            .expect("the harness runtime can be built")
    })
}

/// The outcome of the one and only start attempt. A failure is remembered so
/// that the tests after the first do not each spend the start budget again on
/// a Docker that is not going to work.
static ENGINE: OnceLock<Result<Engine, String>> = OnceLock::new();

/// The engine every test in this binary shares. Starts it on the first call
/// and blocks every other caller until it is up.
///
/// # Panics
///
/// Panics with the reason if the engine cannot be started.
pub async fn engine() -> &'static Engine {
    let started = match ENGINE.get() {
        Some(started) => started,
        // `OnceLock::get_or_init` is what makes this exactly-once even when a
        // dozen tests reach it at the same moment. `spawn_blocking` keeps the
        // waiting off the test's own reactor, and the start itself runs on a
        // thread of its own so that `Runtime::block_on` is never called from
        // within another runtime's context.
        None => tokio::task::spawn_blocking(|| {
            ENGINE.get_or_init(|| {
                std::thread::spawn(|| {
                    sweep_leftovers();
                    register_cleanup();
                    runtime().block_on(start(&requested_version()))
                })
                .join()
                .map_err(|_| "the harness thread panicked while starting it".to_string())
                .and_then(|result| result.map_err(|error| error.to_string()))
            })
        })
        .await
        .expect("the harness start task is never cancelled"),
    };
    match started {
        Ok(engine) => engine,
        Err(error) => panic!("could not start hatchet-lite: {error}"),
    }
}

/// The engine image tag under test: `HATCHET_LITE_VERSION`, or `v0.107.0`.
pub fn requested_version() -> String {
    std::env::var("HATCHET_LITE_VERSION")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| DEFAULT_ENGINE_VERSION.to_string())
}

/// A lowercase namespace no other test uses, e.g. `it-a-standalone-task-k3f9qz`.
///
/// Lowercase matters: `wire_name` lowercases only the declaration's name while
/// the action id is lowercased whole, so an uppercase namespace would make a
/// worker miss its own runs.
pub fn namespace(test: &str) -> String {
    let test: String = test
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    format!("it-{}-{}", test.to_ascii_lowercase(), random_suffix())
}

/// Awaits `future` for at most [`RUN_LIMIT`].
///
/// # Panics
///
/// Panics naming `what` if the time runs out, because a test that hangs on a
/// real engine tells you nothing about which wait it was stuck on.
pub async fn within<T>(what: &str, future: impl Future<Output = T>) -> T {
    within_for(what, RUN_LIMIT, future).await
}

/// [`within`] with a limit of its own, for the few waits the engine's own
/// scheduling stretches past [`RUN_LIMIT`] — retry backoff, most of all.
///
/// # Panics
///
/// Panics naming `what` if the time runs out.
pub async fn within_for<T>(what: &str, limit: Duration, future: impl Future<Output = T>) -> T {
    match tokio::time::timeout(limit, future).await {
        Ok(value) => value,
        Err(_) => panic!("{what} did not finish within {}s", limit.as_secs()),
    }
}

/// A worker running in the background, with the handle needed to stop it.
///
/// `Worker::run` consumes the worker, so the shutdown handle has to be taken
/// before it starts.
pub struct Running {
    shutdown: hatchet_client::ShutdownHandle,
    task: tokio::task::JoinHandle<hatchet_client::Result<()>>,
}

/// Starts `worker` on the caller's runtime.
pub fn spawn(worker: hatchet_client::Worker) -> Running {
    let shutdown = worker.shutdown_handle();
    Running {
        shutdown,
        task: tokio::spawn(worker.run()),
    }
}

impl Running {
    /// Asks the worker to stop and waits for it to finish the runs in flight.
    ///
    /// # Panics
    ///
    /// Panics if the worker panicked, did not shut down cleanly, or took
    /// longer than [`RUN_LIMIT`] to stop.
    pub async fn stop(self) {
        self.shutdown.shutdown();
        within("the worker's shutdown", self.task)
            .await
            .expect("the worker task does not panic")
            .expect("the worker shuts down cleanly");
    }
}

/// A running `hatchet-lite` and the Postgres behind it.
pub struct Engine {
    reported_version: String,
    grpc_host_port: String,
    token: String,
    containers: Mutex<Option<Containers>>,
}

struct Containers {
    engine: ContainerAsync<GenericImage>,
    postgres: ContainerAsync<GenericImage>,
}

impl Engine {
    /// The version the engine reports over `Dispatcher/GetVersion`.
    pub fn version(&self) -> &str {
        &self.reported_version
    }

    /// `127.0.0.1:<the host port 7077 is mapped to>`.
    ///
    /// The token's own `grpc_broadcast_address` is `localhost:7077`, which is
    /// the address *inside* the container, so every client has to override it.
    /// `127.0.0.1` rather than `localhost`: the latter can resolve to IPv6,
    /// where Docker has not published the port.
    pub fn grpc_host_port(&self) -> &str {
        &self.grpc_host_port
    }

    /// A tenant token for the engine's seeded tenant.
    pub fn token(&self) -> &str {
        &self.token
    }

    /// The tenant every token here belongs to.
    pub fn tenant_id(&self) -> &str {
        TENANT_ID
    }

    /// A client for `namespace`, built on the caller's runtime.
    ///
    /// # Panics
    ///
    /// Panics if the token or address do not make a valid configuration,
    /// which would be a harness bug, or if called outside a tokio runtime.
    pub fn client(&self, namespace: &str) -> Client {
        Client::builder()
            .token(self.token.as_str())
            .host_port(self.grpc_host_port.as_str())
            .namespace(namespace)
            .tls(TlsStrategy::None)
            .build()
            .expect("the harness token and address make a valid client")
    }

    /// Removes both containers (and, with them, the network). Idempotent.
    fn stop(&self) {
        let taken = self
            .containers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(containers) = taken {
            remove(containers);
        }
    }
}

async fn start(version: &str) -> Result<Engine, BoxError> {
    let suffix = random_suffix();
    let network = format!("{NAME_PREFIX}-net-{suffix}");
    // On a user-defined network Docker resolves container names, so this is
    // the host the engine reaches Postgres at. The default bridge has no DNS
    // at all, which is why the network is not optional.
    let postgres_host = format!("{NAME_PREFIX}-pg-{suffix}");

    let postgres = GenericImage::new(POSTGRES_IMAGE, POSTGRES_TAG)
        .with_wait_for(WaitFor::healthcheck())
        .with_health_check(
            Healthcheck::cmd_shell("pg_isready -U hatchet -d hatchet")
                .with_interval(Duration::from_secs(1))
                .with_timeout(Duration::from_secs(5))
                .with_start_period(Duration::from_secs(1))
                .with_retries(60),
        )
        .with_network(network.clone())
        .with_container_name(postgres_host.clone())
        .with_label(LABEL_KEY, LABEL_VALUE)
        .with_env_var("POSTGRES_USER", "hatchet")
        .with_env_var("POSTGRES_PASSWORD", "hatchet")
        .with_env_var("POSTGRES_DB", "hatchet")
        .with_startup_timeout(START_LIMIT)
        .start()
        .await?;

    let engine = GenericImage::new(HATCHET_IMAGE, version)
        .with_exposed_port(GRPC_PORT.into())
        .with_network(network)
        .with_container_name(format!("{NAME_PREFIX}-engine-{suffix}"))
        .with_label(LABEL_KEY, LABEL_VALUE)
        .with_env_var(
            "DATABASE_URL",
            format!("postgresql://hatchet:hatchet@{postgres_host}:5432/hatchet?sslmode=disable"),
        )
        .with_env_var("SERVER_AUTH_COOKIE_DOMAIN", "localhost")
        .with_env_var("SERVER_AUTH_COOKIE_INSECURE", "t")
        .with_env_var("SERVER_AUTH_SET_EMAIL_VERIFIED", "t")
        .with_env_var("SERVER_GRPC_BIND_ADDRESS", "0.0.0.0")
        .with_env_var("SERVER_GRPC_BROADCAST_ADDRESS", "localhost:7077")
        .with_env_var("SERVER_GRPC_INSECURE", "t")
        .with_env_var("SERVER_GRPC_PORT", "7077")
        .with_env_var(
            "SERVER_INTERNAL_CLIENT_INTERNAL_GRPC_BROADCAST_ADDRESS",
            "localhost:7077",
        )
        .with_env_var("SERVER_SECURITY_CHECK_ENABLED", "false")
        .with_env_var("SERVER_URL", "http://localhost:8888")
        .with_startup_timeout(START_LIMIT)
        .start()
        .await?;

    // Everything from here on can fail, and both containers are already
    // running, so every exit removes them.
    let ready = match engine.get_host_port_ipv4(GRPC_PORT).await {
        Ok(port) => {
            let host_port = format!("127.0.0.1:{port}");
            become_ready(&engine, &host_port)
                .await
                .map(|(token, reported_version)| Engine {
                    reported_version,
                    grpc_host_port: host_port,
                    token,
                    containers: Mutex::new(None),
                })
        }
        Err(error) => Err(error.into()),
    };
    match ready {
        Ok(started) => {
            *started
                .containers
                .lock()
                .expect("a fresh mutex is never poisoned") = Some(Containers { engine, postgres });
            Ok(started)
        }
        Err(error) => {
            remove(Containers { engine, postgres });
            Err(error)
        }
    }
}

/// Waits until the engine issues tokens and answers `GetVersion`, then returns
/// the token and the version it reported.
///
/// The authority here is the version call, not the `created tenant` log line:
/// that line goes to stderr wrapped in ANSI colour codes and its wording is
/// not a contract. The token command is the first signal — it only succeeds
/// once the tenant row exists — and gRPC starts accepting a moment later.
async fn become_ready(
    engine: &ContainerAsync<GenericImage>,
    host_port: &str,
) -> Result<(String, String), BoxError> {
    let deadline = tokio::time::Instant::now() + START_LIMIT;
    let mut last = "the engine was never asked".to_string();
    while tokio::time::Instant::now() < deadline {
        match issue_token(engine).await {
            Ok(token) => {
                let client = Client::builder()
                    .token(token.as_str())
                    .host_port(host_port)
                    .tls(TlsStrategy::None)
                    .build()?;
                match client.engine_version().await {
                    Ok(version) if !version.is_empty() => return Ok((token, version)),
                    Ok(_) => last = "the engine reported an empty version".to_string(),
                    Err(error) => last = format!("GetVersion: {error}"),
                }
            }
            Err(error) => last = format!("token create: {error}"),
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    Err(format!(
        "the engine was not ready within {}s; the last attempt said: {last}",
        START_LIMIT.as_secs()
    )
    .into())
}

async fn issue_token(engine: &ContainerAsync<GenericImage>) -> Result<String, BoxError> {
    let mut exec = engine
        .exec(
            ExecCommand::new([
                "/hatchet-admin",
                "token",
                "create",
                "--config",
                "/config",
                "--tenant-id",
                TENANT_ID,
            ])
            .with_cmd_ready_condition(CmdWaitFor::exit()),
        )
        .await?;
    let mut output = String::from_utf8_lossy(&exec.stdout_to_vec().await?).into_owned();
    output.push('\n');
    output.push_str(&String::from_utf8_lossy(&exec.stderr_to_vec().await?));
    jwt_in(&output).ok_or_else(|| {
        format!("no JWT in the output of `hatchet-admin token create`: {output:?}").into()
    })
}

/// Removes both containers on the harness runtime.
///
/// On a worker thread, never on the caller's: removing a container drops the
/// network handle the two share, and testcontainers tears that down by
/// blocking on a runtime that must still be driving tasks.
fn remove(containers: Containers) {
    let (done, wait) = std::sync::mpsc::channel();
    runtime().spawn(async move {
        let Containers { engine, postgres } = containers;
        if let Err(error) = engine.rm().await {
            eprintln!("harness: could not remove the hatchet-lite container: {error}");
        }
        if let Err(error) = postgres.rm().await {
            eprintln!("harness: could not remove the postgres container: {error}");
        }
        let _ = done.send(());
    });
    let _ = wait.recv_timeout(Duration::from_secs(60));
}

/// Stops the containers when the test process exits normally.
///
/// `static`s are never dropped, so testcontainers' own `Drop` never runs for
/// anything the harness holds. testcontainers' `watchdog` feature covers
/// SIGINT/SIGTERM/SIGQUIT; this covers the ordinary path, where the test
/// harness returns from `main` and calls `exit`.
fn register_cleanup() {
    static REGISTERED: OnceLock<()> = OnceLock::new();
    REGISTERED.get_or_init(|| {
        extern "C" fn at_exit() {
            if let Some(Ok(engine)) = ENGINE.get() {
                engine.stop();
            }
        }
        // SAFETY: `at_exit` is an `extern "C" fn()` taking no arguments, which
        // is what `atexit` expects, and it only touches `'static` state.
        let code = unsafe { libc::atexit(at_exit) };
        if code != 0 {
            eprintln!("harness: could not register the exit hook (atexit returned {code})");
        }
    });
}

/// Removes whatever a previous run left behind: containers carrying our label,
/// then the networks named after us that nothing is attached to any more.
///
/// Best effort — it shells out to `docker`, ignores every failure, and a
/// network another run is still using simply refuses to be removed.
fn sweep_leftovers() {
    let containers = docker(&[
        "ps",
        "-aq",
        "--filter",
        &format!("label={LABEL_KEY}={LABEL_VALUE}"),
    ]);
    for id in containers.split_whitespace() {
        let _ = docker(&["rm", "-f", id]);
    }
    let networks = docker(&[
        "network",
        "ls",
        "-q",
        "--filter",
        &format!("name={NAME_PREFIX}-net-"),
    ]);
    for id in networks.split_whitespace() {
        let _ = docker(&["network", "rm", id]);
    }
}

fn docker(args: &[&str]) -> String {
    Command::new("docker")
        .args(args)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).into_owned())
        .unwrap_or_default()
}

/// The last JWT-looking word in `output`, ANSI escapes removed.
fn jwt_in(output: &str) -> Option<String> {
    strip_ansi(output)
        .split_whitespace()
        .rfind(|word| word.starts_with("ey") && word.matches('.').count() == 2 && word.len() > 64)
        .map(str::to_string)
}

/// Drops CSI escape sequences (`ESC [ … final-byte`), which is all the
/// colouring `hatchet-lite`'s logger emits.
fn strip_ansi(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c != '\u{1b}' {
            out.push(c);
            continue;
        }
        if chars.next() != Some('[') {
            continue;
        }
        for c in chars.by_ref() {
            if c.is_ascii_alphabetic() {
                break;
            }
        }
    }
    out
}

/// Six lowercase base-36 characters.
fn random_suffix() -> String {
    const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut rng = rand::rng();
    let mut suffix = String::new();
    for _ in 0..6 {
        let index = rng.random_range(0..ALPHABET.len());
        let _ = write!(suffix, "{}", ALPHABET[index] as char);
    }
    suffix
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_namespace_is_lowercase_and_unique() {
        let one = namespace("A_Standalone_Task");
        let two = namespace("A_Standalone_Task");
        assert_eq!(one.to_ascii_lowercase(), one, "{one}");
        assert!(one.starts_with("it-a-standalone-task-"), "{one}");
        assert_ne!(one, two);
    }

    #[test]
    fn the_token_is_the_last_jwt_in_the_output_whatever_colours_surround_it() {
        let jwt = format!("ey{}.{}.{}", "A".repeat(30), "B".repeat(30), "C".repeat(30));
        let output = format!("\u{1b}[32mINFO\u{1b}[0m creating token\nnoise\n{jwt}\n");
        assert_eq!(jwt_in(&output).as_deref(), Some(jwt.as_str()));
    }

    #[test]
    fn output_without_a_jwt_yields_nothing() {
        assert_eq!(jwt_in("tenant not found\n"), None);
        assert_eq!(jwt_in("eyJhbGciOi.short.sig"), None);
    }
}
