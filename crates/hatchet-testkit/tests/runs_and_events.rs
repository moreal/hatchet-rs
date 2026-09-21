//! The mock engine's admin, workflow and events services, and the run-event
//! subscription, driven through the raw generated clients.

use hatchet_proto::root::dispatcher_client::DispatcherClient;
use hatchet_proto::root::events_service_client::EventsServiceClient;
use hatchet_proto::root::workflow_service_client::WorkflowServiceClient;
use hatchet_proto::root::{
    BulkPushEventRequest, BulkTriggerWorkflowRequest, PushEventRequest, PutLogRequest,
    PutStreamEventRequest, StepRunResult, SubscribeToWorkflowRunsRequest, WorkflowRunEvent,
    WorkflowRunEventType,
};
use hatchet_proto::tonic::Code;
use hatchet_proto::v1;
use hatchet_proto::v1::admin_service_client::AdminServiceClient;
use hatchet_testkit::MockEngine;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

fn uri(engine: &MockEngine) -> String {
    format!("http://{}", engine.host_port())
}

#[tokio::test]
async fn put_workflow_is_recorded_and_answers_with_ids() {
    let engine = MockEngine::start().await;
    let mut admin = AdminServiceClient::connect(uri(&engine)).await.unwrap();

    let response = admin
        .put_workflow(v1::CreateWorkflowVersionRequest {
            name: "dev_agent-run".to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();

    assert!(!response.id.is_empty());
    assert!(!response.workflow_id.is_empty());
    assert_eq!(
        engine.requests::<v1::CreateWorkflowVersionRequest>()[0].name,
        "dev_agent-run"
    );
    assert_eq!(engine.calls_to("PutWorkflow").len(), 1);
}

#[tokio::test]
async fn triggers_answer_with_distinct_run_ids() {
    let engine = MockEngine::start().await;
    let mut workflows = WorkflowServiceClient::connect(uri(&engine)).await.unwrap();
    let request = |name: &str| v1::TriggerWorkflowRequest {
        name: name.to_string(),
        ..Default::default()
    };

    let single = workflows
        .trigger_workflow(request("a"))
        .await
        .unwrap()
        .into_inner();
    let bulk = workflows
        .bulk_trigger_workflow(BulkTriggerWorkflowRequest {
            workflows: vec![request("b"), request("c")],
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(bulk.workflow_run_ids.len(), 2);
    let mut ids = vec![single.workflow_run_id];
    ids.extend(bulk.workflow_run_ids);
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 3, "run ids must be distinct");
    assert_eq!(engine.requests::<v1::TriggerWorkflowRequest>()[0].name, "a");
    assert_eq!(
        engine.requests::<BulkTriggerWorkflowRequest>()[0]
            .workflows
            .len(),
        2
    );
}

/// A short answer is one call only, and the ids it does return are real ones.
#[tokio::test]
async fn a_short_changed_bulk_trigger_answers_once_with_fewer_ids() {
    let engine = MockEngine::start().await;
    let mut workflows = WorkflowServiceClient::connect(uri(&engine)).await.unwrap();
    let three = || BulkTriggerWorkflowRequest {
        workflows: vec![
            v1::TriggerWorkflowRequest::default(),
            v1::TriggerWorkflowRequest::default(),
            v1::TriggerWorkflowRequest::default(),
        ],
    };

    engine.short_change_next_bulk_trigger(1);
    let short = workflows
        .bulk_trigger_workflow(three())
        .await
        .unwrap()
        .into_inner();
    let full = workflows
        .bulk_trigger_workflow(three())
        .await
        .unwrap()
        .into_inner();

    assert_eq!(short.workflow_run_ids.len(), 2, "one id short");
    assert_eq!(full.workflow_run_ids.len(), 3, "and only that one call");
    let mut ids = short.workflow_run_ids;
    ids.extend(full.workflow_run_ids);
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 5, "every id handed out is a distinct, real one");
}

#[tokio::test]
async fn events_logs_and_stream_events_are_recorded() {
    let engine = MockEngine::start().await;
    let mut events = EventsServiceClient::connect(uri(&engine)).await.unwrap();

    let pushed = events
        .push(PushEventRequest {
            key: "dev_approval.granted".to_string(),
            payload: r#"{"issue":"BLOG-12"}"#.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    events
        .bulk_push(BulkPushEventRequest {
            events: vec![PushEventRequest {
                key: "a".to_string(),
                ..Default::default()
            }],
        })
        .await
        .unwrap();
    events
        .put_log(PutLogRequest {
            message: "building".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    events
        .put_stream_event(PutStreamEventRequest::default())
        .await
        .unwrap();

    assert_eq!(pushed.key, "dev_approval.granted");
    assert!(!pushed.event_id.is_empty());
    assert_eq!(
        engine.requests::<PushEventRequest>()[0].payload,
        r#"{"issue":"BLOG-12"}"#
    );
    assert_eq!(engine.requests::<PutLogRequest>()[0].message, "building");
    assert_eq!(engine.calls_to("BulkPush").len(), 1);
    assert_eq!(engine.calls_to("PutStreamEvent").len(), 1);
}

#[tokio::test]
async fn run_subscriptions_record_ids_and_deliver_events() {
    let engine = MockEngine::start().await;
    let mut dispatcher = DispatcherClient::connect(uri(&engine)).await.unwrap();
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let mut events = dispatcher
        .subscribe_to_workflow_runs(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    engine.wait_for_run_subscribers(1).await;

    tx.send(SubscribeToWorkflowRunsRequest {
        workflow_run_id: "run-1".to_string(),
    })
    .await
    .unwrap();
    engine
        .wait_until("the subscription request", |e| {
            !e.requests::<SubscribeToWorkflowRunsRequest>().is_empty()
        })
        .await;

    engine.send_run_event(WorkflowRunEvent {
        workflow_run_id: "run-1".to_string(),
        event_type: WorkflowRunEventType::Finished as i32,
        results: vec![StepRunResult {
            task_name: "agent-run".to_string(),
            output: Some(r#"{"pr":null}"#.to_string()),
            ..Default::default()
        }],
        ..Default::default()
    });

    let event = events.next().await.unwrap().unwrap();
    assert_eq!(event.workflow_run_id, "run-1");
    assert_eq!(event.results[0].output.as_deref(), Some(r#"{"pr":null}"#));
    assert_eq!(
        engine.requests::<SubscribeToWorkflowRunsRequest>()[0].workflow_run_id,
        "run-1"
    );
}

#[tokio::test]
async fn run_subscribers_can_be_disconnected_and_resubscribe() {
    let engine = MockEngine::start().await;
    let mut dispatcher = DispatcherClient::connect(uri(&engine)).await.unwrap();
    let (_tx, rx) = tokio::sync::mpsc::channel::<SubscribeToWorkflowRunsRequest>(8);
    let mut events = dispatcher
        .subscribe_to_workflow_runs(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    engine.wait_for_run_subscribers(1).await;

    engine.disconnect_run_subscribers();

    assert!(events.next().await.is_none());
    engine.wait_for_run_subscribers(0).await;

    let (_tx2, rx2) = tokio::sync::mpsc::channel::<SubscribeToWorkflowRunsRequest>(8);
    let _events2 = dispatcher
        .subscribe_to_workflow_runs(ReceiverStream::new(rx2))
        .await
        .unwrap();
    engine.wait_for_run_subscribers(1).await;
    assert_eq!(engine.calls_to("SubscribeToWorkflowRuns").len(), 2);
}

#[tokio::test]
async fn a_run_subscriber_that_goes_away_is_forgotten() {
    let engine = MockEngine::start().await;
    let mut dispatcher = DispatcherClient::connect(uri(&engine)).await.unwrap();
    let (tx, rx) = tokio::sync::mpsc::channel::<SubscribeToWorkflowRunsRequest>(8);
    let events = dispatcher
        .subscribe_to_workflow_runs(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    engine.wait_for_run_subscribers(1).await;

    drop(events);
    drop(tx);
    engine.wait_for_run_subscribers(0).await;
}

#[tokio::test]
async fn the_v0_and_v1_put_workflow_are_told_apart() {
    let engine = MockEngine::start().await;
    let mut workflow_v0 = WorkflowServiceClient::connect(uri(&engine)).await.unwrap();
    let mut admin_v1 = AdminServiceClient::connect(uri(&engine)).await.unwrap();

    let v0_error = workflow_v0
        .put_workflow(hatchet_proto::root::PutWorkflowRequest::default())
        .await
        .unwrap_err();
    assert_eq!(v0_error.code(), Code::Unimplemented);

    admin_v1
        .put_workflow(v1::CreateWorkflowVersionRequest {
            name: "dev_agent-run".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    assert_eq!(engine.calls_to("WorkflowService.PutWorkflow").len(), 1);
    assert_eq!(engine.calls_to("PutWorkflow").len(), 1);
}

#[tokio::test]
async fn failures_can_be_injected_into_the_other_services() {
    let engine = MockEngine::start().await;
    let mut workflows = WorkflowServiceClient::connect(uri(&engine)).await.unwrap();
    engine.fail_next(
        "TriggerWorkflow",
        hatchet_proto::tonic::Status::resource_exhausted("slow down"),
    );

    let error = workflows
        .trigger_workflow(v1::TriggerWorkflowRequest::default())
        .await
        .unwrap_err();

    assert_eq!(error.code(), Code::ResourceExhausted);
    workflows
        .trigger_workflow(v1::TriggerWorkflowRequest::default())
        .await
        .unwrap();
}
