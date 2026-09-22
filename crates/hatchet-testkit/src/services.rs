//! The mock engine's `v1.AdminService`, `WorkflowService` and `EventsService`:
//! the services a client talks to, as opposed to the `Dispatcher` a worker
//! talks to.

use std::sync::Arc;

use hatchet_proto::root::events_service_server::EventsService;
use hatchet_proto::root::workflow_service_server::WorkflowService;
use hatchet_proto::root::{
    BulkPushEventRequest, BulkTriggerWorkflowRequest, BulkTriggerWorkflowResponse, Event, Events,
    PushEventRequest, PutLogRequest, PutLogResponse, PutRateLimitRequest, PutRateLimitResponse,
    PutStreamEventRequest, PutStreamEventResponse, PutWorkflowRequest, ReplayEventRequest,
    ScheduleWorkflowRequest, TriggerWorkflowResponse, WorkflowVersion,
};
use hatchet_proto::v1;
use hatchet_proto::v1::admin_service_server::AdminService;
use tonic::{Request, Response, Status};

use crate::state::State;
use crate::{MockEngine, unsupported};

/// The `v1.AdminService` half of the mock engine: where workflows are
/// declared.
pub(crate) struct MockAdmin {
    state: Arc<State>,
}

impl MockAdmin {
    pub(crate) fn new(state: Arc<State>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl AdminService for MockAdmin {
    async fn put_workflow(
        &self,
        request: Request<v1::CreateWorkflowVersionRequest>,
    ) -> Result<Response<v1::CreateWorkflowVersionResponse>, Status> {
        self.state.enter("PutWorkflow", &request)?;
        Ok(Response::new(v1::CreateWorkflowVersionResponse {
            id: self.state.next_id("version"),
            workflow_id: self.state.next_id("workflow"),
        }))
    }

    async fn cancel_tasks(
        &self,
        request: Request<v1::CancelTasksRequest>,
    ) -> Result<Response<v1::CancelTasksResponse>, Status> {
        self.state.enter("CancelTasks", &request)?;
        let cancelled_tasks = self.state.answer_for(request.into_inner().external_ids);
        Ok(Response::new(v1::CancelTasksResponse { cancelled_tasks }))
    }

    async fn replay_tasks(
        &self,
        request: Request<v1::ReplayTasksRequest>,
    ) -> Result<Response<v1::ReplayTasksResponse>, Status> {
        self.state.enter("ReplayTasks", &request)?;
        let replayed_tasks = self.state.answer_for(request.into_inner().external_ids);
        Ok(Response::new(v1::ReplayTasksResponse { replayed_tasks }))
    }

    async fn trigger_workflow_run(
        &self,
        request: Request<v1::TriggerWorkflowRunRequest>,
    ) -> Result<Response<v1::TriggerWorkflowRunResponse>, Status> {
        self.state.enter("TriggerWorkflowRun", &request)?;
        unsupported("TriggerWorkflowRun")
    }

    async fn get_run_details(
        &self,
        request: Request<v1::GetRunDetailsRequest>,
    ) -> Result<Response<v1::GetRunDetailsResponse>, Status> {
        self.state.enter("GetRunDetails", &request)?;
        let external_id = request.into_inner().external_id;
        // Not found rather than an empty answer: a test that forgot to set
        // the details must fail, not pass on a run with no tasks.
        self.state
            .run_details(&external_id)
            .map(Response::new)
            .ok_or_else(|| Status::not_found(format!("no run {external_id}")))
    }

    async fn branch_durable_task(
        &self,
        request: Request<v1::BranchDurableTaskRequest>,
    ) -> Result<Response<v1::BranchDurableTaskResponse>, Status> {
        self.state.enter("BranchDurableTask", &request)?;
        unsupported("BranchDurableTask")
    }
}

/// The v0 `WorkflowService` half of the mock engine: where runs are triggered.
pub(crate) struct MockWorkflows {
    state: Arc<State>,
}

impl MockWorkflows {
    pub(crate) fn new(state: Arc<State>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl WorkflowService for MockWorkflows {
    /// The v0 way of declaring a workflow, which the SDK does not use.
    ///
    /// It is recorded as `"WorkflowService.PutWorkflow"`, so it is told apart
    /// from `v1.AdminService/PutWorkflow`.
    async fn put_workflow(
        &self,
        request: Request<PutWorkflowRequest>,
    ) -> Result<Response<WorkflowVersion>, Status> {
        self.state.enter("WorkflowService.PutWorkflow", &request)?;
        unsupported("WorkflowService.PutWorkflow")
    }

    async fn schedule_workflow(
        &self,
        request: Request<ScheduleWorkflowRequest>,
    ) -> Result<Response<WorkflowVersion>, Status> {
        self.state.enter("ScheduleWorkflow", &request)?;
        unsupported("ScheduleWorkflow")
    }

    async fn trigger_workflow(
        &self,
        request: Request<v1::TriggerWorkflowRequest>,
    ) -> Result<Response<TriggerWorkflowResponse>, Status> {
        self.state.enter("TriggerWorkflow", &request)?;
        Ok(Response::new(TriggerWorkflowResponse {
            workflow_run_id: self.state.next_id("run"),
        }))
    }

    async fn bulk_trigger_workflow(
        &self,
        request: Request<BulkTriggerWorkflowRequest>,
    ) -> Result<Response<BulkTriggerWorkflowResponse>, Status> {
        self.state.enter("BulkTriggerWorkflow", &request)?;
        let requested = request.into_inner().workflows.len();
        // Zero unless a test scripted a short answer with
        // `MockEngine::short_change_next_bulk_trigger`.
        let answered = requested.saturating_sub(self.state.take_short_bulk_trigger());
        let workflow_run_ids = (0..answered).map(|_| self.state.next_id("run")).collect();
        Ok(Response::new(BulkTriggerWorkflowResponse {
            workflow_run_ids,
        }))
    }

    async fn put_rate_limit(
        &self,
        request: Request<PutRateLimitRequest>,
    ) -> Result<Response<PutRateLimitResponse>, Status> {
        self.state.enter("PutRateLimit", &request)?;
        Ok(Response::new(PutRateLimitResponse {}))
    }
}

/// The `EventsService` half of the mock engine: where events, logs and stream
/// events arrive.
pub(crate) struct MockEvents {
    state: Arc<State>,
}

impl MockEvents {
    pub(crate) fn new(state: Arc<State>) -> Self {
        Self { state }
    }

    /// The event the engine says it stored for `request`.
    fn stored(&self, request: PushEventRequest) -> Event {
        Event {
            tenant_id: MockEngine::TENANT_ID.to_string(),
            event_id: self.state.next_id("event"),
            key: request.key,
            payload: request.payload,
            event_timestamp: request.event_timestamp,
            additional_metadata: request.additional_metadata,
            scope: request.scope,
        }
    }
}

#[tonic::async_trait]
impl EventsService for MockEvents {
    async fn push(&self, request: Request<PushEventRequest>) -> Result<Response<Event>, Status> {
        self.state.enter("Push", &request)?;
        Ok(Response::new(self.stored(request.into_inner())))
    }

    async fn bulk_push(
        &self,
        request: Request<BulkPushEventRequest>,
    ) -> Result<Response<Events>, Status> {
        self.state.enter("BulkPush", &request)?;
        let events = request
            .into_inner()
            .events
            .into_iter()
            .map(|event| self.stored(event))
            .collect();
        Ok(Response::new(Events { events }))
    }

    async fn replay_single_event(
        &self,
        request: Request<ReplayEventRequest>,
    ) -> Result<Response<Event>, Status> {
        self.state.enter("ReplaySingleEvent", &request)?;
        unsupported("ReplaySingleEvent")
    }

    async fn put_log(
        &self,
        request: Request<PutLogRequest>,
    ) -> Result<Response<PutLogResponse>, Status> {
        self.state.enter("PutLog", &request)?;
        Ok(Response::new(PutLogResponse {}))
    }

    async fn put_stream_event(
        &self,
        request: Request<PutStreamEventRequest>,
    ) -> Result<Response<PutStreamEventResponse>, Status> {
        self.state.enter("PutStreamEvent", &request)?;
        Ok(Response::new(PutStreamEventResponse {}))
    }
}
