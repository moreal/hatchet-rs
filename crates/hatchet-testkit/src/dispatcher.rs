//! The mock engine's `Dispatcher`: the service workers talk to.

use std::pin::Pin;
use std::sync::Arc;

use hatchet_proto::root::dispatcher_server::Dispatcher;
use hatchet_proto::root::{
    ActionEventResponse, AssignedAction, BatchActionEvent, GetVersionRequest, GetVersionResponse,
    GroupKeyActionEvent, HeartbeatRequest, HeartbeatResponse, OverridesData, OverridesDataResponse,
    RefreshTimeoutRequest, RefreshTimeoutResponse, ReleaseSlotRequest, ReleaseSlotResponse,
    RestoreEvictedTaskRequest, RestoreEvictedTaskResponse, StepActionEvent,
    SubscribeToWorkflowEventsRequest, SubscribeToWorkflowRunsRequest, UpsertWorkerLabelsRequest,
    UpsertWorkerLabelsResponse, WorkerListenRequest, WorkerRegisterRequest, WorkerRegisterResponse,
    WorkerUnsubscribeRequest, WorkerUnsubscribeResponse, WorkflowEvent, WorkflowRunEvent,
};
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::state::State;
use crate::{MockEngine, unsupported};

/// Every streaming response the mock sends is boxed, so all of the trait's
/// stream types are one type.
pub(crate) type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// The `Dispatcher` half of the mock engine.
pub(crate) struct MockDispatcher {
    state: Arc<State>,
}

impl MockDispatcher {
    pub(crate) fn new(state: Arc<State>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl Dispatcher for MockDispatcher {
    type ListenStream = BoxStream<AssignedAction>;
    type ListenV2Stream = BoxStream<AssignedAction>;
    type SubscribeToWorkflowEventsStream = BoxStream<WorkflowEvent>;
    type SubscribeToWorkflowRunsStream = BoxStream<WorkflowRunEvent>;

    async fn register(
        &self,
        request: Request<WorkerRegisterRequest>,
    ) -> Result<Response<WorkerRegisterResponse>, Status> {
        self.state.enter("Register", &request)?;
        Ok(Response::new(WorkerRegisterResponse {
            tenant_id: MockEngine::TENANT_ID.to_string(),
            worker_id: self.state.next_id("worker"),
            worker_name: request.into_inner().worker_name,
        }))
    }

    async fn listen(
        &self,
        request: Request<WorkerListenRequest>,
    ) -> Result<Response<Self::ListenStream>, Status> {
        self.state.enter("Listen", &request)?;
        unsupported("Listen")
    }

    async fn listen_v2(
        &self,
        request: Request<WorkerListenRequest>,
    ) -> Result<Response<Self::ListenV2Stream>, Status> {
        self.state.enter("ListenV2", &request)?;
        let actions = self.state.open_listener();
        Ok(Response::new(Box::pin(ReceiverStream::new(actions))))
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        self.state.enter("Heartbeat", &request)?;
        Ok(Response::new(HeartbeatResponse::default()))
    }

    async fn subscribe_to_workflow_events(
        &self,
        request: Request<SubscribeToWorkflowEventsRequest>,
    ) -> Result<Response<Self::SubscribeToWorkflowEventsStream>, Status> {
        // `enter` records the request body, so a test can assert on what the
        // SDK subscribed to — a run id or a metadata pair — with
        // `requests_to::<SubscribeToWorkflowEventsRequest>(..)`.
        self.state.enter("SubscribeToWorkflowEvents", &request)?;
        // Registered before the answer goes out, so a delayed one still
        // receives what is pushed while the client waits — which is how a real
        // engine behaves: it holds back the response headers until it has an
        // event, with the subscription already in place.
        let events = self.state.open_event_subscriber();
        let delay = self.state.event_subscription_delay();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        Ok(Response::new(Box::pin(events)))
    }

    async fn subscribe_to_workflow_runs(
        &self,
        request: Request<Streaming<SubscribeToWorkflowRunsRequest>>,
    ) -> Result<Response<Self::SubscribeToWorkflowRunsStream>, Status> {
        self.state
            .enter_stream("SubscribeToWorkflowRuns", request.metadata())?;
        let events = self.state.open_run_subscription(request.into_inner());
        Ok(Response::new(Box::pin(events)))
    }

    async fn send_step_action_event(
        &self,
        request: Request<StepActionEvent>,
    ) -> Result<Response<ActionEventResponse>, Status> {
        self.state.enter("SendStepActionEvent", &request)?;
        Ok(Response::new(ActionEventResponse {
            tenant_id: MockEngine::TENANT_ID.to_string(),
            worker_id: request.into_inner().worker_id,
        }))
    }

    async fn send_batch_action_event(
        &self,
        request: Request<BatchActionEvent>,
    ) -> Result<Response<ActionEventResponse>, Status> {
        // Recorded by `enter`, so a test reads the events back with
        // [`MockEngine::batch_events`].
        self.state.enter("SendBatchActionEvent", &request)?;
        Ok(Response::new(ActionEventResponse {
            tenant_id: MockEngine::TENANT_ID.to_string(),
            worker_id: request.into_inner().worker_id,
        }))
    }

    async fn send_group_key_action_event(
        &self,
        request: Request<GroupKeyActionEvent>,
    ) -> Result<Response<ActionEventResponse>, Status> {
        self.state.enter("SendGroupKeyActionEvent", &request)?;
        unsupported("SendGroupKeyActionEvent")
    }

    async fn put_overrides_data(
        &self,
        request: Request<OverridesData>,
    ) -> Result<Response<OverridesDataResponse>, Status> {
        self.state.enter("PutOverridesData", &request)?;
        unsupported("PutOverridesData")
    }

    async fn unsubscribe(
        &self,
        request: Request<WorkerUnsubscribeRequest>,
    ) -> Result<Response<WorkerUnsubscribeResponse>, Status> {
        self.state.enter("Unsubscribe", &request)?;
        Ok(Response::new(WorkerUnsubscribeResponse {
            tenant_id: MockEngine::TENANT_ID.to_string(),
            worker_id: request.into_inner().worker_id,
        }))
    }

    async fn refresh_timeout(
        &self,
        request: Request<RefreshTimeoutRequest>,
    ) -> Result<Response<RefreshTimeoutResponse>, Status> {
        self.state.enter("RefreshTimeout", &request)?;
        Ok(Response::new(RefreshTimeoutResponse::default()))
    }

    async fn release_slot(
        &self,
        request: Request<ReleaseSlotRequest>,
    ) -> Result<Response<ReleaseSlotResponse>, Status> {
        self.state.enter("ReleaseSlot", &request)?;
        Ok(Response::new(ReleaseSlotResponse::default()))
    }

    async fn restore_evicted_task(
        &self,
        request: Request<RestoreEvictedTaskRequest>,
    ) -> Result<Response<RestoreEvictedTaskResponse>, Status> {
        // Recorded by `enter`, so a test reads it back with
        // `requests_to::<RestoreEvictedTaskRequest>("RestoreEvictedTask")`.
        self.state.enter("RestoreEvictedTask", &request)?;
        Ok(Response::new(RestoreEvictedTaskResponse {
            requeued: self.state.restore_evicted(),
        }))
    }

    async fn upsert_worker_labels(
        &self,
        request: Request<UpsertWorkerLabelsRequest>,
    ) -> Result<Response<UpsertWorkerLabelsResponse>, Status> {
        self.state.enter("UpsertWorkerLabels", &request)?;
        Ok(Response::new(UpsertWorkerLabelsResponse::default()))
    }

    async fn get_version(
        &self,
        request: Request<GetVersionRequest>,
    ) -> Result<Response<GetVersionResponse>, Status> {
        self.state.enter("GetVersion", &request)?;
        Ok(Response::new(GetVersionResponse {
            version: self.state.version(),
        }))
    }
}
