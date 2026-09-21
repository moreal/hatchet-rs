//! The entry point: one shared connection, handed to every generated client.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;

use hatchet_proto::root::dispatcher_client::DispatcherClient;
use hatchet_proto::root::events_service_client::EventsServiceClient;
use hatchet_proto::root::workflow_service_client::WorkflowServiceClient;
use hatchet_proto::root::{GetVersionRequest, WorkflowRunEvent};
use hatchet_proto::v1::admin_service_client::AdminServiceClient;
use tokio_stream::Stream;
use tokio_util::sync::{CancellationToken, DropGuard};
use tonic::Status;
use tonic::codec::CompressionEncoding;

use crate::events::EventsClient;
use crate::runs::listener::{RequestStream, RunListener};
use crate::transport::{self, GrpcService};
use crate::worker::WorkerBuilder;
use crate::{ClientBuilder, ClientConfig, Result, retry, version};

/// A connection to a Hatchet engine. Cheap to clone; clones share the
/// underlying gRPC channel.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    config: ClientConfig,
    service: GrpcService,
    /// Waits for run results on one shared subscription. It holds only a
    /// clone of the gRPC service, never a `Client`: a listener that kept its
    /// client alive would be a cycle no drop could break.
    runs: RunListener,
    /// Cancelled when the last clone of this client is dropped, which is what
    /// ends the listener's task. A clone of the service handle cannot tell
    /// the listener that: the channel it wraps stays perfectly usable.
    _stop: DropGuard,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Starts configuring a client. Equivalent to [`ClientConfig::builder`].
    pub fn builder() -> ClientBuilder {
        ClientConfig::builder()
    }

    /// Configures a client from `HATCHET_CLIENT_*` environment variables.
    ///
    /// # Panics
    ///
    /// Panics if called outside a tokio runtime.
    pub fn from_env() -> Result<Self> {
        Self::new(ClientConfig::from_env()?)
    }

    /// Creates a client. The connection is established lazily, on the first
    /// call, so this succeeds even while the engine is unreachable. TLS
    /// material (system roots, certificate files) is loaded eagerly here, so
    /// TLS misconfiguration fails at construction rather than on the first
    /// call.
    ///
    /// The shared listener that waits for run results is built here but not
    /// started: a client that never waits for a run spawns no task and opens
    /// no stream.
    ///
    /// Nothing here checks the engine's version — a client that only triggers
    /// runs makes no call of its own. Call
    /// [`check_engine_version`](Client::check_engine_version) if you want that
    /// checked.
    ///
    /// # Panics
    ///
    /// Panics if called outside a tokio runtime.
    pub fn new(config: ClientConfig) -> Result<Self> {
        let service = transport::connect(&config)?;
        let stop = CancellationToken::new();
        let runs = RunListener::new(subscribing(service.clone()), stop.clone());
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                service,
                runs,
                _stop: stop.drop_guard(),
            }),
        })
    }

    /// The resolved configuration.
    pub fn config(&self) -> &ClientConfig {
        &self.inner.config
    }

    /// The engine's version string, e.g. `"v0.107.0"`.
    pub async fn engine_version(&self) -> Result<String> {
        let response = retry::unary(|| {
            let mut dispatcher = self.dispatcher_grpc();
            async move {
                dispatcher
                    .get_version(retry::timed(GetVersionRequest {}))
                    .await
            }
        })
        .await?;
        Ok(response.into_inner().version)
    }

    /// Fails with [`Error::UnsupportedEngine`](crate::Error::UnsupportedEngine)
    /// when the engine is older than [`MIN_ENGINE_VERSION`](crate::MIN_ENGINE_VERSION).
    pub async fn check_engine_version(&self) -> Result<()> {
        version::ensure_supported(&self.engine_version().await?)
    }

    pub(crate) fn dispatcher_grpc(&self) -> DispatcherClient<GrpcService> {
        dispatcher_grpc(self.inner.service.clone())
    }

    /// The listener every wait for a run result goes through. One per client,
    /// however many runs are waited for.
    pub(crate) fn runs(&self) -> &RunListener {
        &self.inner.runs
    }

    pub(crate) fn admin_grpc(&self) -> AdminServiceClient<GrpcService> {
        AdminServiceClient::new(self.inner.service.clone())
            .send_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Gzip)
    }

    /// The v0 `EventsService`: where a running task's logs and stream events
    /// go.
    pub(crate) fn events_grpc(&self) -> EventsServiceClient<GrpcService> {
        EventsServiceClient::new(self.inner.service.clone())
            .send_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Gzip)
    }

    /// The v0 `WorkflowService`: where runs are triggered. Its
    /// `TriggerWorkflow` takes the *v1* request message.
    pub(crate) fn workflows_grpc(&self) -> WorkflowServiceClient<GrpcService> {
        WorkflowServiceClient::new(self.inner.service.clone())
            .send_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Gzip)
    }

    /// Pushes events to the engine, one at a time or in bulk.
    pub fn events(&self) -> EventsClient {
        EventsClient::new(self.clone())
    }

    /// Starts configuring a worker named `name`. The name is how the engine's
    /// dashboard identifies it; it does not have to be unique.
    pub fn worker(&self, name: impl Into<String>) -> WorkerBuilder {
        WorkerBuilder::new(self.clone(), name)
    }

    /// Starts declaring a task with input `I` and output `O`. Shorthand for
    /// [`TaskBuilder::new`](crate::TaskBuilder::new); the declaration is not
    /// tied to this client.
    pub fn task<I, O>(&self, name: impl Into<String>) -> crate::TaskBuilder<I, O> {
        crate::TaskBuilder::new(name)
    }

    /// Starts declaring a workflow. Shorthand for
    /// [`Workflow::new`](crate::Workflow::new).
    pub fn workflow(&self, name: impl Into<String>) -> crate::Workflow {
        crate::Workflow::new(name)
    }
}

fn dispatcher_grpc(service: GrpcService) -> DispatcherClient<GrpcService> {
    DispatcherClient::new(service)
        .send_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Gzip)
}

/// The run events one subscription is answered with.
type RunEventStream =
    Pin<Box<dyn Stream<Item = std::result::Result<WorkflowRunEvent, Status>> + Send>>;

/// The listener's connect function: opens one `SubscribeToWorkflowRuns`
/// stream, with `requests` as the ids it is asked about.
///
/// No `set_timeout` and no [`retry::unary`], for the same reasons as the
/// worker's action stream: a deadline would cut off a run that is simply
/// taking its time, and reconnecting is the listener's own job.
fn subscribing(
    service: GrpcService,
) -> impl FnMut(
    RequestStream,
) -> Pin<Box<dyn Future<Output = std::result::Result<RunEventStream, Status>> + Send>> {
    move |requests| {
        let mut dispatcher = dispatcher_grpc(service.clone());
        Box::pin(async move {
            let events = dispatcher
                .subscribe_to_workflow_runs(requests)
                .await?
                .into_inner();
            Ok(Box::pin(events) as RunEventStream)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Error, TlsStrategy};

    const TOKEN: &str = "e30.eyJzdWIiOiJ0Iiwic2VydmVyX3VybCI6Imh0dHA6Ly9sb2NhbGhvc3Q6ODg4OCIsImdycGNfYnJvYWRjYXN0X2FkZHJlc3MiOiJsb2NhbGhvc3Q6NzA3NyJ9.sig";

    #[tokio::test]
    async fn builder_builds_a_client_exposing_its_config() {
        let client = Client::builder()
            .token(TOKEN)
            .namespace("dev")
            .tls(TlsStrategy::None)
            .build()
            .unwrap();
        assert_eq!(client.config().host_port(), "localhost:7077");
        assert_eq!(client.config().namespace(), "dev_");
        let _cheap_clone = client.clone();
    }

    #[tokio::test]
    async fn debug_output_does_not_contain_the_token() {
        let client = Client::builder()
            .token(TOKEN)
            .tls(TlsStrategy::None)
            .build()
            .unwrap();
        assert!(!format!("{client:?}").contains(TOKEN));
    }

    #[tokio::test]
    async fn client_offers_the_declaration_entry_points() {
        let client = Client::builder()
            .token(TOKEN)
            .tls(TlsStrategy::None)
            .build()
            .unwrap();
        let task = client
            .task::<serde_json::Value, serde_json::Value>("agent-run")
            .handler(|_ctx, input| async move { Ok(input) });
        let workflow = client.workflow("pipeline").task(task.clone());
        assert_eq!(task.name(), "agent-run");
        assert_eq!(workflow.name(), "pipeline");
    }

    #[tokio::test(start_paused = true)]
    async fn engine_version_surfaces_a_grpc_error_when_nothing_listens() {
        let client = Client::builder()
            .token(TOKEN)
            .host_port("127.0.0.1:1")
            .tls(TlsStrategy::None)
            .build()
            .unwrap();
        let err = client.check_engine_version().await.unwrap_err();
        let Error::Grpc(status) = err else {
            panic!("{err:?}")
        };
        assert!(
            matches!(
                status.code(),
                tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
            ),
            "{status:?}"
        );
    }
}
