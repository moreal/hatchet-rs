//! The generated clients must call the exact gRPC paths the engine serves.

use std::convert::Infallible;
use std::future::{Ready, ready};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use hatchet_proto::root::dispatcher_client::DispatcherClient;
use hatchet_proto::root::events_service_client::EventsServiceClient;
use hatchet_proto::root::workflow_service_client::WorkflowServiceClient;
use hatchet_proto::tonic::body::Body;
use hatchet_proto::v1::admin_service_client::AdminServiceClient;
use hatchet_proto::v1::v1_dispatcher_client::V1DispatcherClient;
use hatchet_proto::{root, v1};

/// The worker's half of a client-streaming call, with nothing on it.
///
/// A `Stream` written out by hand rather than `tokio_stream::iter`, so these
/// tests need no dependency the crate does not already have.
struct NoRequests<T>(std::marker::PhantomData<T>);

fn no_requests<T>() -> NoRequests<T> {
    NoRequests(std::marker::PhantomData)
}

impl<T> tonic::codegen::tokio_stream::Stream for NoRequests<T> {
    type Item = T;

    fn poll_next(self: std::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<T>> {
        Poll::Ready(None)
    }
}

/// A transport that records the requested path and answers UNIMPLEMENTED.
#[derive(Clone, Default)]
struct PathRecorder {
    seen: Arc<Mutex<Option<String>>>,
}

impl PathRecorder {
    fn path(&self) -> String {
        self.seen
            .lock()
            .unwrap()
            .clone()
            .expect("no request was sent")
    }
}

impl tower::Service<http::Request<Body>> for PathRecorder {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        *self.seen.lock().unwrap() = Some(request.uri().path().to_string());
        let response = http::Response::builder()
            .header("content-type", "application/grpc")
            .header("grpc-status", "12")
            .body(Body::empty())
            .unwrap();
        ready(Ok(response))
    }
}

#[tokio::test]
async fn dispatcher_register() {
    let recorder = PathRecorder::default();
    let mut client = DispatcherClient::new(recorder.clone());
    let _ = client
        .register(root::WorkerRegisterRequest::default())
        .await;
    assert_eq!(recorder.path(), "/Dispatcher/Register");
}

#[tokio::test]
async fn dispatcher_listen_v2() {
    let recorder = PathRecorder::default();
    let mut client = DispatcherClient::new(recorder.clone());
    let _ = client.listen_v2(root::WorkerListenRequest::default()).await;
    assert_eq!(recorder.path(), "/Dispatcher/ListenV2");
}

#[tokio::test]
async fn dispatcher_send_batch_action_event() {
    let recorder = PathRecorder::default();
    let mut client = DispatcherClient::new(recorder.clone());
    let _ = client
        .send_batch_action_event(root::BatchActionEvent::default())
        .await;
    assert_eq!(recorder.path(), "/Dispatcher/SendBatchActionEvent");
}

#[tokio::test]
async fn dispatcher_subscribe_to_workflow_events() {
    let recorder = PathRecorder::default();
    let mut client = DispatcherClient::new(recorder.clone());
    let _ = client
        .subscribe_to_workflow_events(root::SubscribeToWorkflowEventsRequest::default())
        .await;
    assert_eq!(recorder.path(), "/Dispatcher/SubscribeToWorkflowEvents");
}

#[tokio::test]
async fn events_push() {
    let recorder = PathRecorder::default();
    let mut client = EventsServiceClient::new(recorder.clone());
    let _ = client.push(root::PushEventRequest::default()).await;
    assert_eq!(recorder.path(), "/EventsService/Push");
}

#[tokio::test]
async fn workflow_service_trigger_workflow() {
    let recorder = PathRecorder::default();
    let mut client = WorkflowServiceClient::new(recorder.clone());
    let _ = client
        .trigger_workflow(v1::TriggerWorkflowRequest::default())
        .await;
    assert_eq!(recorder.path(), "/WorkflowService/TriggerWorkflow");
}

#[tokio::test]
async fn v1_admin_put_workflow() {
    let recorder = PathRecorder::default();
    let mut client = AdminServiceClient::new(recorder.clone());
    let _ = client
        .put_workflow(v1::CreateWorkflowVersionRequest::default())
        .await;
    assert_eq!(recorder.path(), "/v1.AdminService/PutWorkflow");
}

#[tokio::test]
async fn v1_admin_cancel_tasks() {
    let recorder = PathRecorder::default();
    let mut client = AdminServiceClient::new(recorder.clone());
    let _ = client.cancel_tasks(v1::CancelTasksRequest::default()).await;
    assert_eq!(recorder.path(), "/v1.AdminService/CancelTasks");
}

#[tokio::test]
async fn v1_admin_replay_tasks() {
    let recorder = PathRecorder::default();
    let mut client = AdminServiceClient::new(recorder.clone());
    let _ = client.replay_tasks(v1::ReplayTasksRequest::default()).await;
    assert_eq!(recorder.path(), "/v1.AdminService/ReplayTasks");
}

#[tokio::test]
async fn v1_admin_get_run_details() {
    let recorder = PathRecorder::default();
    let mut client = AdminServiceClient::new(recorder.clone());
    let _ = client
        .get_run_details(v1::GetRunDetailsRequest::default())
        .await;
    assert_eq!(recorder.path(), "/v1.AdminService/GetRunDetails");
}

#[tokio::test]
async fn v1_dispatcher_durable_task() {
    let recorder = PathRecorder::default();
    let mut client = V1DispatcherClient::new(recorder.clone());
    let _ = client
        .durable_task(no_requests::<v1::DurableTaskRequest>())
        .await;
    assert_eq!(recorder.path(), "/v1.V1Dispatcher/DurableTask");
}

#[tokio::test]
async fn v1_dispatcher_register_durable_event() {
    let recorder = PathRecorder::default();
    let mut client = V1DispatcherClient::new(recorder.clone());
    let _ = client
        .register_durable_event(v1::RegisterDurableEventRequest::default())
        .await;
    assert_eq!(recorder.path(), "/v1.V1Dispatcher/RegisterDurableEvent");
}

#[tokio::test]
async fn v1_dispatcher_listen_for_durable_event() {
    let recorder = PathRecorder::default();
    let mut client = V1DispatcherClient::new(recorder.clone());
    let _ = client
        .listen_for_durable_event(no_requests::<v1::ListenForDurableEventRequest>())
        .await;
    assert_eq!(recorder.path(), "/v1.V1Dispatcher/ListenForDurableEvent");
}
