//! The mock engine's `v1.V1Dispatcher`: the durable-task stream a worker holds
//! open, and the two legacy RPCs this SDK deliberately does not use.

use std::sync::Arc;

use hatchet_proto::v1::v1_dispatcher_server::V1Dispatcher;
use hatchet_proto::v1::{
    DurableEvent, DurableTaskRequest, DurableTaskResponse, ListenForDurableEventRequest,
    RegisterDurableEventRequest, RegisterDurableEventResponse,
};
use tonic::{Request, Response, Status, Streaming};

use crate::dispatcher::BoxStream;
use crate::state::State;
use crate::unsupported;

/// The `v1.V1Dispatcher` half of the mock engine.
pub(crate) struct MockV1Dispatcher {
    state: Arc<State>,
}

impl MockV1Dispatcher {
    pub(crate) fn new(state: Arc<State>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl V1Dispatcher for MockV1Dispatcher {
    type DurableTaskStream = BoxStream<DurableTaskResponse>;
    type ListenForDurableEventStream = BoxStream<DurableEvent>;

    async fn durable_task(
        &self,
        request: Request<Streaming<DurableTaskRequest>>,
    ) -> Result<Response<Self::DurableTaskStream>, Status> {
        // `enter_stream` records the opening call, so a test counts reconnects
        // with `wait_for_calls("DurableTask", n)`; every message that follows is
        // recorded by the state's reading half and read back with
        // `requests_to::<DurableTaskRequest>("DurableTask")`.
        self.state.enter_stream("DurableTask", request.metadata())?;
        let responses = self.state.open_durable_stream(request.into_inner());
        Ok(Response::new(Box::pin(responses)))
    }

    async fn register_durable_event(
        &self,
        request: Request<RegisterDurableEventRequest>,
    ) -> Result<Response<RegisterDurableEventResponse>, Status> {
        // The pre-event-log path, which this SDK never takes: answering it
        // would let a regression go unnoticed.
        self.state.enter("RegisterDurableEvent", &request)?;
        unsupported("RegisterDurableEvent")
    }

    async fn listen_for_durable_event(
        &self,
        request: Request<Streaming<ListenForDurableEventRequest>>,
    ) -> Result<Response<Self::ListenForDurableEventStream>, Status> {
        self.state
            .enter_stream("ListenForDurableEvent", request.metadata())?;
        unsupported("ListenForDurableEvent")
    }
}
