//! One real engine per test binary.
//!
//! # Who owns what
//!
//! `#[tokio::test]` builds a fresh current-thread runtime for every test and
//! drops it when the test returns. Anything long-lived built on such a runtime
//! — a Docker connection, a container handle — stops working the moment the
//! test that happened to create it finishes. So the harness owns a dedicated
//! multi-thread runtime in a `static` and performs *every* Docker operation on
//! it. What the tests get back is plain data: the mapped gRPC and REST
//! ports, a tenant token, and the engine's version string. Each test builds its own
//! [`hatchet_client::Client`] on its own runtime from that data.
//!
//! Tests share the engine, so each one takes its own lowercase namespace
//! (see [`namespace`]) and its own worker name.

use std::{
    error::Error,
    fmt::Write as _,
    future::Future,
    process::Command,
    sync::{Mutex, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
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
///
/// The *value* names the run that owns the container — see [`owner_id`] — so
/// that the sweep can tell a dead run's leftovers from the live containers of
/// another test process on the same Docker host.
const LABEL_KEY: &str = "hatchet-rs-it";

/// Prefix for the per-session network and the container names. Also what the
/// leftover sweep looks for when removing networks, which testcontainers
/// creates without labels.
const NAME_PREFIX: &str = "hatchet-rs-it";

/// How long an owner's entries are left alone while its pid is still alive.
///
/// Liveness alone is not enough: pids are recycled, so an abandoned run's pid
/// can come back as an unrelated live process and its leftovers would then
/// never be swept. Past this age we assume that is what happened — no run of
/// this suite comes anywhere near half an hour, while every budget in it is
/// counted in seconds.
const OWNER_MAX_AGE: Duration = Duration::from_secs(30 * 60);

/// The tenant `hatchet-lite` seeds on first boot.
pub const TENANT_ID: &str = "707d0855-80ab-4e1f-a156-f1c4546cbf52";

const HATCHET_IMAGE: &str = "ghcr.io/hatchet-dev/hatchet/hatchet-lite";
const DEFAULT_ENGINE_VERSION: &str = "v0.107.0";
const POSTGRES_IMAGE: &str = "postgres";
const POSTGRES_TAG: &str = "15";
const GRPC_PORT: u16 = 7077;
/// The REST API (and the dashboard) inside the container.
const REST_PORT: u16 = 8888;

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
        self.ask_to_stop();
        self.wait().await;
    }

    /// Asks the worker to stop and returns at once, leaving the waiting to
    /// [`wait`](Self::wait). What criterion 9 needs: between the two it can
    /// check that the worker has *not* finished while a run is still going.
    pub fn ask_to_stop(&self) {
        self.shutdown.shutdown();
    }

    /// Whether `Worker::run` has already returned.
    pub fn has_stopped(&self) -> bool {
        self.task.is_finished()
    }

    /// Waits for `Worker::run` to return.
    ///
    /// # Panics
    ///
    /// Panics if the worker panicked, did not shut down cleanly, or took
    /// longer than [`RUN_LIMIT`] to stop.
    pub async fn wait(self) {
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
    rest_base_url: String,
    token: String,
    containers: Mutex<Option<Containers>>,
}

struct Containers {
    engine: ContainerAsync<GenericImage>,
    postgres: ContainerAsync<GenericImage>,
}

impl Engine {
    /// The version the engine reports over `Dispatcher/GetVersion`.
    ///
    /// Used by tests that branch on the engine version (v0.80.0 vs. v0.107.0
    /// behave differently in a few places already documented on the client).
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

    /// `http://127.0.0.1:<the host port 8888 is mapped to>`: the REST API.
    ///
    /// The token's own `server_url` claim is `http://localhost:8888`, the
    /// address *inside* the container, so every REST client has to override
    /// it — the same reason [`grpc_host_port`](Engine::grpc_host_port)
    /// exists for gRPC.
    pub fn rest_base_url(&self) -> &str {
        &self.rest_base_url
    }

    /// A REST client for `namespace`, on the harness's token and address.
    ///
    /// # Panics
    ///
    /// If the token and address do not make a client (a harness bug).
    pub fn rest(&self, namespace: &str) -> hatchet_rest::RestClient {
        self.rest_builder()
            .namespace(namespace)
            .build()
            .expect("the harness token and address make a REST client")
    }

    /// A [`hatchet_rest::RestClientBuilder`] pre-filled with the harness's
    /// token and REST address, for a test that needs to change something
    /// (a wrong token, most of all).
    pub fn rest_builder(&self) -> hatchet_rest::RestClientBuilder {
        hatchet_rest::RestClient::builder()
            .token(self.token.as_str())
            .server_url(self.rest_base_url.as_str())
    }

    /// The tenant token the harness issued.
    pub fn token(&self) -> &str {
        &self.token
    }

    /// A client for `namespace`, built on the caller's runtime.
    ///
    /// # Panics
    ///
    /// Panics if the token or address do not make a valid configuration,
    /// which would be a harness bug, or if called outside a tokio runtime.
    pub fn client(&self, namespace: &str) -> Client {
        self.client_builder(namespace)
            .build()
            .expect("the harness token and address make a valid client")
    }

    /// A [`ClientBuilder`] for `namespace`, pre-filled with the harness's
    /// token and address, for a test that needs to change something [`client`](Engine::client)
    /// does not expose (e.g. `gzip(false)`).
    pub fn client_builder(&self, namespace: &str) -> hatchet_client::ClientBuilder {
        Client::builder()
            .token(self.token.as_str())
            .host_port(self.grpc_host_port.as_str())
            // So that `Client::rest()` reaches the mapped port too.
            .server_url(self.rest_base_url.as_str())
            .namespace(namespace)
            .tls(TlsStrategy::None)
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
    // The owner goes in the name because testcontainers creates networks
    // without labels, so the name is the only place the sweep can read it.
    let network = format!("{NAME_PREFIX}-net-{}-{suffix}", owner_id());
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
        .with_label(LABEL_KEY, owner_id())
        .with_env_var("POSTGRES_USER", "hatchet")
        .with_env_var("POSTGRES_PASSWORD", "hatchet")
        .with_env_var("POSTGRES_DB", "hatchet")
        .with_startup_timeout(START_LIMIT)
        .start()
        .await?;

    let engine = GenericImage::new(HATCHET_IMAGE, version)
        .with_exposed_port(GRPC_PORT.into())
        .with_exposed_port(REST_PORT.into())
        .with_network(network)
        .with_container_name(format!("{NAME_PREFIX}-engine-{suffix}"))
        .with_label(LABEL_KEY, owner_id())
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
    let ports: Result<(u16, u16), BoxError> = async {
        Ok((
            engine.get_host_port_ipv4(GRPC_PORT).await?,
            engine.get_host_port_ipv4(REST_PORT).await?,
        ))
    }
    .await;
    let ready = match ports {
        Ok((grpc_port, rest_port)) => {
            let host_port = format!("127.0.0.1:{grpc_port}");
            let rest_base_url = format!("http://127.0.0.1:{rest_port}");
            match become_ready(&engine, &host_port).await {
                Ok((token, reported_version)) => {
                    rest_ready(&token, &rest_base_url).await.map(|()| Engine {
                        reported_version,
                        grpc_host_port: host_port,
                        rest_base_url,
                        token,
                        containers: Mutex::new(None),
                    })
                }
                Err(error) => Err(error),
            }
        }
        Err(error) => Err(error),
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

    // A token first: the command only succeeds once the tenant row exists.
    let mut issued = None;
    while tokio::time::Instant::now() < deadline {
        match issue_token(engine).await {
            Ok(token) => {
                issued = Some(token);
                break;
            }
            Err(error) => last = format!("token create: {error}"),
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }

    // Then gRPC, which starts accepting a moment after that. One client for
    // every attempt: the token does not change, and a fresh client per
    // 250 ms would open a fresh connection each time for nothing.
    if let Some(token) = issued {
        let client = Client::builder()
            .token(token.as_str())
            .host_port(host_port)
            .tls(TlsStrategy::None)
            .build()?;
        while tokio::time::Instant::now() < deadline {
            match client.engine_version().await {
                Ok(version) if !version.is_empty() => return Ok((token, version)),
                Ok(_) => last = "the engine reported an empty version".to_string(),
                Err(error) => last = format!("GetVersion: {error}"),
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    Err(format!(
        "the engine was not ready within {}s; the last attempt said: {last}",
        START_LIMIT.as_secs()
    )
    .into())
}

/// Waits until the REST API answers `tenant:get` with `token`.
///
/// gRPC answering says nothing about the REST listener, which the engine
/// opens on its own schedule.
async fn rest_ready(token: &str, base_url: &str) -> Result<(), BoxError> {
    let rest = hatchet_rest::RestClient::builder()
        .token(token)
        .server_url(base_url)
        .build()?;
    let deadline = tokio::time::Instant::now() + START_LIMIT;
    let mut last = "the REST API was never asked".to_string();
    while tokio::time::Instant::now() < deadline {
        match rest.tenant().get().await {
            Ok(_) => return Ok(()),
            Err(error) => last = error.to_string(),
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    Err(format!(
        "the REST API was not ready within {}s; the last attempt said: {last}",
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
    // Bounded, because this runs from an `atexit` hook where a hang would
    // stop the process from exiting at all. Saying so matters: what is left
    // behind is a pair of containers, and the next run only sweeps them once
    // this pid is gone.
    if wait.recv_timeout(Duration::from_secs(60)).is_err() {
        eprintln!(
            "harness: the containers were still being removed after 60s; \
             check `docker ps -a --filter label={LABEL_KEY}={}` and remove them by hand",
            owner_id()
        );
    }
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

/// Who owns a container or a network: the test process that created it, and
/// when that process claimed ownership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Owner {
    pid: i32,
    since_unix: u64,
}

/// This process's owner id, `<pid>-<unix seconds>`, fixed for the run.
///
/// It goes into the label *value* on every container and into the per-session
/// network's name, which is what keeps [`sweep_leftovers`] from touching a
/// concurrently running test process — two engine versions being tried side
/// by side, most of all.
fn owner_id() -> &'static str {
    static OWNER: OnceLock<String> = OnceLock::new();
    OWNER.get_or_init(|| format!("{}-{}", std::process::id(), now_unix()))
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_secs())
        .unwrap_or_default()
}

/// The owner encoded at the start of `text`, which is either a whole label
/// value (`"4242-1758412800"`) or the tail of a network name
/// (`"4242-1758412800-k3f9qz"`).
fn owner_in(text: &str) -> Option<Owner> {
    let mut parts = text.split('-');
    let pid = parts.next()?.parse().ok()?;
    let since_unix = parts.next()?.parse().ok()?;
    Some(Owner { pid, since_unix })
}

/// Whether the sweep may remove an entry labelled or named `text`.
///
/// Pure, so the decision is testable without Docker: `alive` answers whether a
/// pid is a live process on this host, and `now_unix` is the current time.
///
/// - An entry whose owner cannot be read at all is swept. Only this harness
///   writes these labels and names, so an unreadable one comes from a version
///   of it that is no longer running.
/// - Our own entries are never swept, however old they look.
/// - Everything else goes when its owner is gone, or when it is older than
///   [`OWNER_MAX_AGE`] (see there for why age matters at all).
fn should_sweep(text: &str, now_unix: u64, alive: impl Fn(i32) -> bool) -> bool {
    match owner_in(text) {
        None => true,
        Some(owner) if owner.pid == std::process::id() as i32 => false,
        Some(owner) if !alive(owner.pid) => true,
        Some(owner) => now_unix.saturating_sub(owner.since_unix) > OWNER_MAX_AGE.as_secs(),
    }
}

/// Whether `pid` is a live process on this host.
///
/// `kill(pid, 0)` performs the permission checks and the lookup without
/// sending anything: success means the process exists, `EPERM` means it
/// exists but belongs to someone else, and only `ESRCH` means it is gone.
fn pid_is_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    // SAFETY: `kill` with signal 0 sends nothing; it only reports whether the
    // process exists. No memory is involved.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// Removes whatever a *previous* run left behind: containers labelled by an
/// owner that is no longer around, then the networks named after such an owner.
///
/// Scoped by owner on purpose. A sweep of every entry carrying our label would
/// delete the live containers of any other test process on the same Docker
/// host — running the suite against both engine versions at once is exactly
/// that, and so is a CI runner shared by two matrix jobs.
///
/// Best effort — it shells out to `docker`, ignores every failure, and a
/// network another run is still using simply refuses to be removed.
fn sweep_leftovers() {
    let now = now_unix();
    let containers = docker(&[
        "ps",
        "-a",
        "--filter",
        &format!("label={LABEL_KEY}"),
        "--format",
        &format!("{{{{.ID}}}} {{{{.Label \"{LABEL_KEY}\"}}}}"),
    ]);
    for (id, owner) in containers.lines().filter_map(split_once_space) {
        if should_sweep(owner, now, pid_is_alive) {
            let _ = docker(&["rm", "-f", id]);
        }
    }

    let networks = docker(&[
        "network",
        "ls",
        "--filter",
        &format!("name={NAME_PREFIX}-net-"),
        "--format",
        "{{.ID}} {{.Name}}",
    ]);
    for (id, name) in networks.lines().filter_map(split_once_space) {
        let owner = name
            .strip_prefix(&format!("{NAME_PREFIX}-net-"))
            .unwrap_or(name);
        if should_sweep(owner, now, pid_is_alive) {
            let _ = docker(&["network", "rm", id]);
        }
    }
}

/// `"abc123 hatchet-rs-it-net-42-1-k3f9"` as `("abc123", "hatchet-rs-it-net-42-1-k3f9")`.
fn split_once_space(line: &str) -> Option<(&str, &str)> {
    let (first, rest) = line.trim().split_once(' ')?;
    Some((first.trim(), rest.trim()))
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

    /// Every pid is alive. The harshest world for the sweep: nothing may go
    /// except what age condemns.
    fn all_alive(_pid: i32) -> bool {
        true
    }

    /// No pid is alive.
    fn none_alive(_pid: i32) -> bool {
        false
    }

    const NOW: u64 = 1_758_412_800;

    #[test]
    fn an_owner_id_carries_this_pid_and_a_timestamp() {
        let owner = owner_in(owner_id()).expect("our own owner id parses");
        assert_eq!(owner.pid, std::process::id() as i32);
        assert!(
            owner.since_unix.abs_diff(now_unix()) < 60,
            "the timestamp is when this process claimed ownership: {owner:?}"
        );
        assert_eq!(owner_id(), owner_id(), "and it is fixed for the run");
    }

    #[test]
    fn a_network_names_tail_parses_the_same_way_as_a_label_value() {
        assert_eq!(
            owner_in("4242-1758412800-k3f9qz"),
            Some(Owner {
                pid: 4242,
                since_unix: 1_758_412_800
            })
        );
        assert_eq!(
            owner_in("4242-1758412800"),
            owner_in("4242-1758412800-k3f9qz")
        );
    }

    #[test]
    fn a_live_owners_entries_are_left_alone() {
        assert!(
            !should_sweep("4242-1758412800", NOW, all_alive),
            "a second test process on this host must keep its containers"
        );
    }

    #[test]
    fn a_dead_owners_entries_are_swept() {
        assert!(should_sweep("4242-1758412800", NOW, none_alive));
    }

    #[test]
    fn our_own_entries_are_never_swept() {
        let ours = owner_id();
        assert!(!should_sweep(ours, NOW, none_alive), "{ours}");
        assert!(!should_sweep(ours, u64::MAX, none_alive), "{ours}");
    }

    #[test]
    fn a_live_owner_older_than_the_age_limit_is_taken_for_a_recycled_pid() {
        let stale = NOW - OWNER_MAX_AGE.as_secs() - 1;
        assert!(should_sweep(&format!("4242-{stale}"), NOW, all_alive));
        let recent = NOW - OWNER_MAX_AGE.as_secs();
        assert!(!should_sweep(&format!("4242-{recent}"), NOW, all_alive));
    }

    #[test]
    fn a_clock_that_went_backwards_sweeps_nothing() {
        assert!(!should_sweep("4242-1758412800", NOW - 10_000, all_alive));
    }

    #[test]
    fn an_unreadable_owner_is_swept() {
        for text in ["1", "", "old", "-1-2", "abc-1758412800", "4242-later"] {
            assert!(should_sweep(text, NOW, all_alive), "{text:?}");
        }
    }

    #[test]
    fn a_line_from_dockers_format_splits_into_id_and_owner() {
        assert_eq!(
            split_once_space("abc123 4242-1758412800"),
            Some(("abc123", "4242-1758412800"))
        );
        assert_eq!(
            split_once_space("  net99 hatchet-rs-it-net-4242-1758412800-k3f9qz  "),
            Some(("net99", "hatchet-rs-it-net-4242-1758412800-k3f9qz"))
        );
        assert_eq!(split_once_space("noowner"), None);
        assert_eq!(split_once_space(""), None);
    }
}
