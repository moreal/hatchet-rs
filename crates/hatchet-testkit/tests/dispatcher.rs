//! The mock engine's own acceptance tests, driven through the raw generated
//! clients so the testkit does not depend on hatchet-client.

use hatchet_proto::root::dispatcher_client::DispatcherClient;
use hatchet_proto::root::{
    ActionType, AssignedAction, GetVersionRequest, HeartbeatRequest, StepActionEvent,
    WorkerListenRequest, WorkerRegisterRequest,
};
use hatchet_proto::tonic::transport::Channel;
use hatchet_proto::tonic::{Code, Request, Status};
use hatchet_testkit::MockEngine;
use tokio_stream::StreamExt;

async fn connect(engine: &MockEngine) -> DispatcherClient<Channel> {
    DispatcherClient::connect(format!("http://{}", engine.host_port()))
        .await
        .unwrap()
}

fn action(id: &str) -> AssignedAction {
    AssignedAction {
        task_run_external_id: id.to_string(),
        action_id: "dev_agent-run:agent-run".to_string(),
        action_type: ActionType::StartStepRun as i32,
        action_payload: r#"{"input":{}}"#.to_string(),
        ..Default::default()
    }
}

#[tokio::test]
async fn get_version_returns_the_configured_version_and_is_recorded() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;

    let default = client
        .get_version(GetVersionRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(default.version, "v0.107.0");

    engine.set_version("v0.79.9");
    let older = client
        .get_version(GetVersionRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(older.version, "v0.79.9");

    assert_eq!(engine.calls_to("GetVersion").len(), 2);
}

#[tokio::test]
async fn register_is_recorded_with_its_metadata_and_gets_increasing_worker_ids() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;

    let mut request = Request::new(WorkerRegisterRequest {
        worker_name: "mac-studio-1".to_string(),
        actions: vec!["dev_agent-run:agent-run".to_string()],
        ..Default::default()
    });
    request
        .metadata_mut()
        .insert("authorization", "Bearer test-token".parse().unwrap());
    let first = client.register(request).await.unwrap().into_inner();
    let second = client
        .register(WorkerRegisterRequest {
            worker_name: "other".to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(first.worker_id, "worker-1");
    assert_eq!(first.worker_name, "mac-studio-1");
    assert_eq!(first.tenant_id, MockEngine::TENANT_ID);
    assert_eq!(second.worker_id, "worker-2");

    let requests = engine.requests::<WorkerRegisterRequest>();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].worker_name, "mac-studio-1");
    assert_eq!(requests[0].actions, ["dev_agent-run:agent-run"]);
    let calls = engine.calls_to("Register");
    assert_eq!(
        calls[0].metadata.get("authorization").unwrap(),
        "Bearer test-token"
    );
}

#[tokio::test]
async fn pushed_actions_arrive_on_the_listen_v2_stream() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;
    let mut stream = client
        .listen_v2(WorkerListenRequest {
            worker_id: "worker-1".to_string(),
        })
        .await
        .unwrap()
        .into_inner();
    engine.wait_for_listeners(1).await;

    engine.push_action(action("run-a"));
    engine.push_action(action("run-b"));

    assert_eq!(
        stream.next().await.unwrap().unwrap().task_run_external_id,
        "run-a"
    );
    assert_eq!(
        stream.next().await.unwrap().unwrap().task_run_external_id,
        "run-b"
    );
    assert_eq!(
        engine.requests::<WorkerListenRequest>()[0].worker_id,
        "worker-1"
    );
}

#[tokio::test]
async fn disconnecting_ends_the_stream_and_queued_actions_reach_the_next_listener() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;
    let listen = WorkerListenRequest {
        worker_id: "worker-1".to_string(),
    };
    let mut stream = client.listen_v2(listen.clone()).await.unwrap().into_inner();
    engine.wait_for_listeners(1).await;

    engine.disconnect_listeners();
    assert!(
        stream.next().await.is_none(),
        "a clean disconnect is end-of-stream"
    );
    engine.wait_for_listeners(0).await;

    // Pushed while nobody listens: must not be lost.
    engine.push_action(action("after-reconnect"));
    let mut stream = client.listen_v2(listen).await.unwrap().into_inner();
    assert_eq!(
        stream.next().await.unwrap().unwrap().task_run_external_id,
        "after-reconnect"
    );
}

#[tokio::test]
async fn disconnecting_with_a_status_ends_the_stream_with_that_error() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;
    let mut stream = client
        .listen_v2(WorkerListenRequest {
            worker_id: "worker-1".to_string(),
        })
        .await
        .unwrap()
        .into_inner();
    engine.wait_for_listeners(1).await;

    engine.disconnect_listeners_with(Status::unauthenticated("token revoked"));

    let error = stream.next().await.unwrap().unwrap_err();
    assert_eq!(error.code(), Code::Unauthenticated);
    assert_eq!(error.message(), "token revoked");
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn a_listener_that_goes_away_does_not_swallow_later_actions() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;
    let listen = WorkerListenRequest {
        worker_id: "worker-1".to_string(),
    };
    let stream = client.listen_v2(listen.clone()).await.unwrap().into_inner();
    engine.wait_for_listeners(1).await;

    drop(stream);
    engine.wait_for_listeners(0).await;
    engine.push_action(action("for-the-next-one"));

    let mut stream = client.listen_v2(listen).await.unwrap().into_inner();
    assert_eq!(
        stream.next().await.unwrap().unwrap().task_run_external_id,
        "for-the-next-one"
    );
}

#[tokio::test]
async fn fail_next_fails_exactly_one_call_and_still_records_it() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;
    engine.fail_next("Heartbeat", Status::unavailable("restarting"));

    let error = client
        .heartbeat(HeartbeatRequest::default())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    client.heartbeat(HeartbeatRequest::default()).await.unwrap();

    assert_eq!(engine.calls_to("Heartbeat").len(), 2);
}

#[tokio::test]
async fn fail_next_applies_to_opening_a_stream_too() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;
    engine.fail_next("ListenV2", Status::permission_denied("no"));

    let error = client
        .listen_v2(WorkerListenRequest::default())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
}

#[tokio::test]
async fn step_action_events_are_recorded_in_order() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;

    for payload in ["first", "second"] {
        client
            .send_step_action_event(StepActionEvent {
                event_payload: payload.to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    let events = engine.wait_for_calls("SendStepActionEvent", 2).await;
    assert_eq!(events.len(), 2);
    let payloads: Vec<String> = engine
        .requests::<StepActionEvent>()
        .into_iter()
        .map(|e| e.event_payload)
        .collect();
    assert_eq!(payloads, ["first", "second"]);
}

#[tokio::test]
async fn requests_can_be_read_back_per_rpc_and_per_call() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;
    let listen = |worker: &str| WorkerListenRequest {
        worker_id: worker.to_string(),
    };

    let _ = client.listen(listen("v1-worker")).await;
    let _ = client.listen_v2(listen("v2-worker")).await;

    // Both RPCs carry a WorkerListenRequest, so an untyped lookup cannot tell
    // them apart but an RPC-scoped one can.
    assert_eq!(engine.requests::<WorkerListenRequest>().len(), 2);
    let v2 = engine.requests_to::<WorkerListenRequest>("ListenV2");
    assert_eq!(v2.len(), 1);
    assert_eq!(v2[0].worker_id, "v2-worker");
    assert_eq!(
        engine.requests_to::<WorkerListenRequest>("Listen")[0].worker_id,
        "v1-worker"
    );
    assert!(
        engine
            .requests_to::<HeartbeatRequest>("ListenV2")
            .is_empty(),
        "a request of another type never matches"
    );

    // A single call answers for its own body, alongside its metadata.
    let call = &engine.calls_to("ListenV2")[0];
    assert_eq!(
        call.message::<WorkerListenRequest>().unwrap().worker_id,
        "v2-worker"
    );
    assert!(call.message::<HeartbeatRequest>().is_none());
}

#[tokio::test]
async fn the_proto_types_are_reachable_through_the_testkit() {
    // Consumers need AssignedAction, Status and friends to script the engine;
    // re-exporting them means they need no direct hatchet-proto dependency.
    let engine = MockEngine::start().await;
    let action = hatchet_testkit::hatchet_proto::root::AssignedAction {
        task_run_external_id: "re-exported".to_string(),
        ..Default::default()
    };

    engine.push_action(action);
    engine.fail_next(
        "Heartbeat",
        hatchet_testkit::tonic::Status::unavailable("restarting"),
    );

    let mut client = connect(&engine).await;
    assert_eq!(
        client
            .heartbeat(HeartbeatRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
}

#[tokio::test]
async fn unsupported_rpcs_are_recorded_and_answer_unimplemented() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;

    let error = client
        .listen(WorkerListenRequest::default())
        .await
        .unwrap_err();

    assert_eq!(error.code(), Code::Unimplemented);
    assert_eq!(engine.calls_to("Listen").len(), 1);
}

#[tokio::test]
async fn the_token_points_at_this_engine() {
    use base64::Engine as _;
    let engine = MockEngine::start().await;
    let token = engine.token();
    let payload = token.split('.').nth(1).unwrap();
    let claims: serde_json::Value = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(claims["grpc_broadcast_address"], engine.host_port());
    assert_eq!(claims["sub"], MockEngine::TENANT_ID);
    assert!(
        claims["server_url"]
            .as_str()
            .unwrap()
            .starts_with("http://")
    );
}

#[tokio::test]
async fn dropping_the_engine_stops_the_server() {
    let engine = MockEngine::start().await;
    let mut client = connect(&engine).await;
    client.get_version(GetVersionRequest {}).await.unwrap();

    drop(engine);

    // The in-flight connection is closed and new calls fail.
    let mut failed = false;
    for _ in 0..50 {
        if client.get_version(GetVersionRequest {}).await.is_err() {
            failed = true;
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        failed,
        "the server kept answering after the engine was dropped"
    );
}
