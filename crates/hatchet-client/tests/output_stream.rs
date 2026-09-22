//! Reading a run's output stream against the mock engine: the P5 acceptance
//! criteria.
//!
//! The rules these tests follow. One `Client` per test. Never an exact mock
//! id. Every await is bounded, so a regression fails the test instead of
//! hanging the suite. Engine-side state is waited for with `wait_until` or
//! `wait_for_calls` — never `wait_for_event_subscribers` for a *reconnect*,
//! which is edge-triggered and can step over the 1 → 0 → 1 a reconnect makes.
//! And the mock does not route: what proves the SDK subscribed to the right
//! thing is the recorded request, not what came back.

use std::time::Duration;

use hatchet_client::hatchet_proto::root::{
    ResourceEventType, ResourceType, SubscribeToWorkflowEventsRequest, WorkflowEvent,
};
use hatchet_client::tonic::{Code, Status};
use hatchet_client::{Client, Error, StreamChunk, TlsStrategy};
use hatchet_testkit::{MockEngine, pin_paused_clock};

/// Nothing here may block for ever: a regression should fail the test rather
/// than hang the suite. Far past anything a passing test waits for.
const NEVER: Duration = Duration::from_secs(10);

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .namespace("dev")
        .tls(TlsStrategy::None)
        .build()
        .expect("the mock engine's token is well formed")
}

/// One STREAM event carrying `payload` as chunk number `index` of task run
/// `task_run_id`.
fn chunk(run_id: &str, task_run_id: &str, index: i64, payload: &str) -> WorkflowEvent {
    WorkflowEvent {
        workflow_run_id: run_id.to_string(),
        resource_type: ResourceType::StepRun as i32,
        event_type: ResourceEventType::Stream as i32,
        resource_id: task_run_id.to_string(),
        event_payload: payload.to_string(),
        event_index: Some(index),
        ..WorkflowEvent::default()
    }
}

/// A non-STREAM event of the kind the engine mixes into the same stream.
fn status_event(run_id: &str, resource: ResourceType, event: ResourceEventType) -> WorkflowEvent {
    WorkflowEvent {
        workflow_run_id: run_id.to_string(),
        resource_type: resource as i32,
        event_type: event as i32,
        resource_id: run_id.to_string(),
        event_payload: "{\"not\":\"a chunk\"}".to_string(),
        ..WorkflowEvent::default()
    }
}

/// The next chunk, bounded.
async fn next(stream: &mut hatchet_client::OutputStream) -> StreamChunk {
    tokio::time::timeout(NEVER, stream.next())
        .await
        .expect("timed out waiting for a chunk")
        .expect("the stream ended early")
        .expect("the chunk is not an error")
}

/// Criterion 1: chunks pushed in order come out in order, with the fields the
/// wire carried.
#[tokio::test(start_paused = true)]
async fn chunks_arrive_in_order_with_their_ids_and_indexes() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let mut stream = client
        .runs()
        .stream("run-7")
        .await
        .expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    for n in 0..3 {
        engine.push_workflow_event(chunk("run-7", "task-1", n, &format!("chunk-{n}")));
    }

    for n in 0..3 {
        let chunk = next(&mut stream).await;
        assert_eq!(chunk.payload, format!("chunk-{n}"));
        assert_eq!(chunk.index, Some(n));
        assert_eq!(chunk.task_run_id, "task-1");
        assert_eq!(chunk.run_id, "run-7");
    }

    // And the SDK asked about the run it was given, by id rather than by
    // metadata — what the mock received is the only proof of that.
    let requests =
        engine.requests_to::<SubscribeToWorkflowEventsRequest>("SubscribeToWorkflowEvents");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].workflow_run_id.as_deref(), Some("run-7"));
    assert_eq!(requests[0].additional_meta_key, None);
    assert_eq!(requests[0].additional_meta_value, None);
}

/// Criterion 2: pushed 2, 0, 1 — delivered 0, 1, 2.
#[tokio::test(start_paused = true)]
async fn chunks_that_arrive_out_of_order_are_put_back_in_order() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let mut stream = client
        .runs()
        .stream("run-8")
        .await
        .expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    // 0 first, so the sequence starts where the run did; then 2 before 1.
    engine.push_workflow_event(chunk("run-8", "task-1", 0, "chunk-0"));
    assert_eq!(next(&mut stream).await.payload, "chunk-0");
    engine.push_workflow_event(chunk("run-8", "task-1", 2, "chunk-2"));
    engine.push_workflow_event(chunk("run-8", "task-1", 1, "chunk-1"));

    assert_eq!(next(&mut stream).await.payload, "chunk-1");
    assert_eq!(next(&mut stream).await.payload, "chunk-2");
}

/// Criterion 3: a chunk that never arrives does not block the stream. The hole
/// is reported once, and what was waiting behind it follows.
///
/// The reorder buffer's depth is a crate constant this test cannot see, so it
/// pushes far more than any depth the SDK would choose: what is pinned here is
/// "the stream never stalls", not the exact depth.
#[tokio::test(start_paused = true)]
async fn a_chunk_that_never_arrives_does_not_stall_the_stream() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let mut stream = client
        .runs()
        .stream("run-10")
        .await
        .expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    engine.push_workflow_event(chunk("run-10", "task-1", 0, "chunk-0"));
    assert_eq!(next(&mut stream).await.payload, "chunk-0");
    // Index 1 is never pushed.
    for n in 2..200 {
        engine.push_workflow_event(chunk("run-10", "task-1", n, &format!("chunk-{n}")));
    }

    let gap = tokio::time::timeout(NEVER, stream.next())
        .await
        .expect("timed out waiting for the gap")
        .expect("the stream is still going")
        .expect_err("a skipped chunk is reported as an error");
    let Error::StreamGap {
        task_run_id,
        expected,
        got,
    } = gap
    else {
        panic!("{gap:?}")
    };
    assert_eq!(task_run_id, "task-1");
    assert_eq!((expected, got), (1, 2));
    // And the held chunks follow, in order, starting at the one that was
    // waiting.
    assert_eq!(next(&mut stream).await.payload, "chunk-2");
    assert_eq!(next(&mut stream).await.payload, "chunk-3");
}

/// A chunk delivered once is not delivered again when the subscription is
/// reopened — which is what a reconnect can make the engine do.
#[tokio::test(start_paused = true)]
async fn a_replayed_chunk_is_not_delivered_twice() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let mut stream = client
        .runs()
        .stream("run-11")
        .await
        .expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    engine.push_workflow_event(chunk("run-11", "task-1", 0, "chunk-0"));
    assert_eq!(next(&mut stream).await.payload, "chunk-0");

    engine.disconnect_event_subscribers();
    engine.wait_for_calls("SubscribeToWorkflowEvents", 2).await;
    // The new subscription starts from the beginning, as an engine that
    // replays would.
    engine.push_workflow_event(chunk("run-11", "task-1", 0, "chunk-0"));
    engine.push_workflow_event(chunk("run-11", "task-1", 1, "chunk-1"));

    // The replayed 0 is dropped; the next thing the consumer sees is 1.
    assert_eq!(next(&mut stream).await.payload, "chunk-1");
}

/// Criterion 4: everything that is not a STREAM event is dropped, whatever its
/// resource type — and a STREAM event *is* a chunk whatever its resource type,
/// which is the deliberate difference from the milestone's wording (a second
/// condition could only make chunks disappear).
#[tokio::test(start_paused = true)]
async fn only_stream_events_become_chunks() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let mut stream = client
        .runs()
        .stream("run-9")
        .await
        .expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    for (resource, event) in [
        (ResourceType::StepRun, ResourceEventType::Started),
        (ResourceType::StepRun, ResourceEventType::Completed),
        (ResourceType::WorkflowRun, ResourceEventType::Completed),
        (ResourceType::WorkflowRun, ResourceEventType::Failed),
        (ResourceType::Unknown, ResourceEventType::Unknown),
    ] {
        engine.push_workflow_event(status_event("run-9", resource, event));
    }
    // A chunk whose resource type is the *workflow* run: still a chunk.
    let mut odd = chunk("run-9", "task-1", 0, "kept");
    odd.resource_type = ResourceType::WorkflowRun as i32;
    engine.push_workflow_event(odd);

    // The five events before it were dropped, so this is the first thing the
    // consumer sees.
    let chunk = next(&mut stream).await;
    assert_eq!(chunk.payload, "kept");
}

/// Criterion 5, first half: `hangup` ends the stream cleanly and nothing is
/// resubscribed.
#[tokio::test(start_paused = true)]
async fn a_hangup_ends_the_stream_without_resubscribing() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let mut stream = client
        .runs()
        .stream("run-3")
        .await
        .expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    // The hang-up rides on a chunk, which the engine is allowed to do: the
    // chunk must still be delivered.
    let mut last = chunk("run-3", "task-1", 0, "bye");
    last.hangup = true;
    engine.push_workflow_event(last);

    assert_eq!(next(&mut stream).await.payload, "bye");
    assert!(
        tokio::time::timeout(NEVER, stream.next())
            .await
            .expect("timed out waiting for the end of the stream")
            .is_none(),
        "a hang-up ends the stream",
    );
    // The control: one subscribe call, ever. A resubscribe would be a second
    // one, and call counts never go down.
    assert_eq!(engine.calls_to("SubscribeToWorkflowEvents").len(), 1);
}

/// Criterion 5, second half: a plain drop is reconnected — and the SDK asks
/// about the same run again.
#[tokio::test(start_paused = true)]
async fn a_dropped_stream_is_resubscribed() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let mut stream = client
        .runs()
        .stream("run-4")
        .await
        .expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    engine.push_workflow_event(chunk("run-4", "task-1", 0, "before"));
    assert_eq!(next(&mut stream).await.payload, "before");

    engine.disconnect_event_subscribers();

    // Counted rather than waited for as a subscriber count: a reconnect takes
    // the count 1 → 0 → 1 and an edge-triggered wait can step over the 0.
    engine.wait_for_calls("SubscribeToWorkflowEvents", 2).await;
    engine.push_workflow_event(chunk("run-4", "task-1", 1, "after"));
    assert_eq!(next(&mut stream).await.payload, "after");

    let requests =
        engine.requests_to::<SubscribeToWorkflowEventsRequest>("SubscribeToWorkflowEvents");
    assert_eq!(
        requests.len(),
        2,
        "the run id goes out again on the new stream"
    );
    assert!(
        requests
            .iter()
            .all(|request| request.workflow_run_id.as_deref() == Some("run-4")),
        "{requests:?}",
    );
}

/// A failure reconnecting cannot fix is the stream's last item, and then the
/// stream ends. Silence would look exactly like a run with no output.
#[tokio::test(start_paused = true)]
async fn a_fatal_error_is_yielded_and_ends_the_stream() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let mut stream = client
        .runs()
        .stream("run-5")
        .await
        .expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    engine.disconnect_event_subscribers_with(Status::unauthenticated("token revoked"));

    let error = tokio::time::timeout(NEVER, stream.next())
        .await
        .expect("timed out waiting for the error")
        .expect("the stream ends with the error, not before it")
        .expect_err("an unauthenticated stream is an error");
    let Error::ResultStream(status) = error else {
        panic!("{error:?}")
    };
    assert_eq!(status.code(), Code::Unauthenticated);
    assert!(
        tokio::time::timeout(NEVER, stream.next())
            .await
            .expect("timed out waiting for the end of the stream")
            .is_none(),
    );
    assert_eq!(engine.calls_to("SubscribeToWorkflowEvents").len(), 1);
}

/// Dropping the stream cancels the subscription: the engine sees it close.
#[tokio::test(start_paused = true)]
async fn dropping_the_stream_closes_the_subscription() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let stream = client
        .runs()
        .stream("run-6")
        .await
        .expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;

    drop(stream);

    engine.wait_for_event_subscribers(0).await;
    // And nothing reopened it.
    assert_eq!(engine.calls_to("SubscribeToWorkflowEvents").len(), 1);
}

/// A metadata subscription goes out as the metadata pair and nothing else —
/// the two ways of subscribing are exclusive on the wire.
#[tokio::test(start_paused = true)]
async fn a_metadata_subscription_asks_by_the_pair() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let mut stream = client
        .runs()
        .stream_by_metadata("job", "alpha")
        .await
        .expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    // The mock does not route, so what proves the SDK asked the right thing is
    // the recorded request — and chunks from two runs arriving on one
    // subscription is what this call is for.
    engine.push_workflow_event(chunk("run-a", "task-a", 0, "from a"));
    engine.push_workflow_event(chunk("run-b", "task-b", 0, "from b"));

    let first = next(&mut stream).await;
    let second = next(&mut stream).await;
    assert_eq!(
        [first.run_id.as_str(), second.run_id.as_str()],
        ["run-a", "run-b"],
    );
    assert_eq!(first.payload, "from a");
    assert_eq!(second.payload, "from b");

    let requests =
        engine.requests_to::<SubscribeToWorkflowEventsRequest>("SubscribeToWorkflowEvents");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].workflow_run_id, None);
    assert_eq!(requests[0].additional_meta_key.as_deref(), Some("job"));
    assert_eq!(requests[0].additional_meta_value.as_deref(), Some("alpha"));
}

/// A blank key or value is refused before any call: the engine would have to
/// decide what an empty half of the pair means, and a subscription that
/// silently matches everything (or nothing) is the worst answer.
#[tokio::test]
async fn a_blank_metadata_key_or_value_is_refused_without_a_call() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    for (key, value) in [("", "alpha"), ("job", " "), ("  ", "")] {
        let error = client
            .runs()
            .stream_by_metadata(key, value)
            .await
            .expect_err("a blank half of the pair is refused");
        assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
    }
    assert!(engine.calls_to("SubscribeToWorkflowEvents").is_empty());
}

/// A handle streams its own run: the id the SDK subscribes to is the one the
/// handle names, and nothing else.
#[tokio::test(start_paused = true)]
async fn a_handle_streams_the_run_it_names() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task =
        hatchet_client::TaskBuilder::<(), ()>::new("emit").handler(|_ctx, _input| async { Ok(()) });

    let run = task
        .run_no_wait(&client, &(), hatchet_client::RunOpts::default())
        .await
        .expect("the trigger succeeds");
    let mut stream = run.stream().await.expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    engine.push_workflow_event(chunk(run.id(), "task-1", 0, "from the handle"));

    assert_eq!(next(&mut stream).await.payload, "from the handle");
    let requests =
        engine.requests_to::<SubscribeToWorkflowEventsRequest>("SubscribeToWorkflowEvents");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].workflow_run_id.as_deref(), Some(run.id()));
}

/// A workflow run's handle streams the workflow run it names, the same way.
#[tokio::test(start_paused = true)]
async fn a_workflow_run_handle_streams_the_run_it_names() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let emit =
        hatchet_client::TaskBuilder::<(), ()>::new("emit").handler(|_ctx, _input| async { Ok(()) });
    let workflow = hatchet_client::Workflow::new("pipeline").task(&emit);

    let run = workflow
        .run_no_wait(&client, &(), hatchet_client::RunOpts::default())
        .await
        .expect("the trigger succeeds");
    let mut stream = run.stream().await.expect("the subscription opens");
    engine.wait_for_event_subscribers(1).await;
    engine.push_workflow_event(chunk(run.id(), "task-1", 0, "from the workflow"));

    assert_eq!(next(&mut stream).await.payload, "from the workflow");
    let requests =
        engine.requests_to::<SubscribeToWorkflowEventsRequest>("SubscribeToWorkflowEvents");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].workflow_run_id.as_deref(), Some(run.id()));
}

/// A run id the engine has never heard of is refused on the spot rather than
/// becoming a stream that quietly yields nothing.
#[tokio::test(start_paused = true)]
async fn an_unknown_run_id_is_refused_when_the_stream_is_opened() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.fail_next(
        "SubscribeToWorkflowEvents",
        Status::not_found("workflow run not found"),
    );

    let error = client
        .runs()
        .stream("run-nope")
        .await
        .expect_err("NotFound is not worth reconnecting for");
    let Error::Grpc(status) = error else {
        panic!("{error:?}")
    };
    assert_eq!(status.code(), Code::NotFound);
    // And nothing was left running to retry it.
    assert_eq!(engine.calls_to("SubscribeToWorkflowEvents").len(), 1);
}

/// A blank run id is refused before any call is made.
#[tokio::test]
async fn a_blank_run_id_is_refused_without_a_call() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let error = client
        .runs()
        .stream("  ")
        .await
        .expect_err("a blank id is refused");
    assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
    assert!(engine.calls_to("SubscribeToWorkflowEvents").is_empty());
}
