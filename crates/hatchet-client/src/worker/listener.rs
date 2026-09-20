//! The `ListenV2` reconnect loop.
//!
//! Network-agnostic on purpose: `run` is handed a function that opens one
//! stream, so classification, backoff, and the give-up rule can be tested
//! against a scripted stream rather than a socket.

use hatchet_proto::root::AssignedAction;
use tokio_stream::{Stream, StreamExt};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::retry::{
    STREAM_MAX_CONSECUTIVE_OTHER_FAILURES, StreamErrorClass, classify_stream_end, full_jitter,
    stream_backoff_cap,
};

/// Reopens `connect()` for as long as the engine keeps dropping the stream,
/// handing every action to `on_action`, until `stop` fires or the failure is
/// one that reconnecting cannot fix.
///
/// Returns `Ok(())` when `stop` fires or the stream ends with `Cancelled`, and
/// the gRPC error otherwise. `connect` failures are classified exactly like a
/// stream that ended with the same status: for the caller's purposes there is
/// no difference between "could not open the stream" and "the stream closed
/// immediately".
///
/// The caller is expected to reopen the *stream* only — a reconnect must not
/// re-`Register` the worker, which is why this loop never touches
/// registration.
pub(crate) async fn run<C, CFut, S, A>(
    mut connect: C,
    mut on_action: A,
    stop: CancellationToken,
) -> crate::Result<()>
where
    C: FnMut() -> CFut,
    CFut: Future<Output = Result<S, Status>>,
    S: Stream<Item = Result<AssignedAction, Status>> + Unpin,
    A: FnMut(AssignedAction),
{
    // The backoff exponent and the run of unclassified failures. Both are
    // reset by a single received message: a stream that delivered work was
    // healthy, whatever it did afterwards.
    let mut attempt: u32 = 0;
    let mut consecutive_other: u32 = 0;

    loop {
        let outcome = tokio::select! {
            () = stop.cancelled() => return Ok(()),
            connected = connect() => match connected {
                Ok(stream) => receive(stream, &mut on_action, &stop).await,
                Err(status) => Outcome::Ended { status: Some(status), received: false },
            }
        };

        let (status, received) = match outcome {
            Outcome::Stopped => return Ok(()),
            Outcome::Ended { status, received } => (status, received),
        };
        if received {
            attempt = 0;
            consecutive_other = 0;
        }

        match classify_stream_end(status.as_ref()) {
            StreamErrorClass::StopClean => return Ok(()),
            StreamErrorClass::Fatal => return Err(stream_error(status)),
            StreamErrorClass::Other => {
                consecutive_other += 1;
                if consecutive_other >= STREAM_MAX_CONSECUTIVE_OTHER_FAILURES {
                    return Err(stream_error(status));
                }
            }
            StreamErrorClass::Transient => {}
        }

        let delay = {
            let mut rng = rand::rng();
            full_jitter(stream_backoff_cap(attempt), &mut rng)
        };
        attempt = attempt.saturating_add(1);
        log_reconnect(attempt, consecutive_other, delay, status.as_ref());

        tokio::select! {
            () = stop.cancelled() => return Ok(()),
            () = tokio::time::sleep(delay) => {}
        }
    }
}

/// How one connection ended.
enum Outcome {
    /// `stop` fired while receiving.
    Stopped,
    /// The stream ended; `status` is `None` when the engine closed it cleanly.
    Ended {
        status: Option<Status>,
        /// Whether this connection delivered at least one action.
        received: bool,
    },
}

/// Hands every action on `stream` to `on_action` until it ends or `stop` fires.
///
/// The `select!` races the two, so an action already buffered in the stream at
/// the instant `stop` fires may be dropped unread. That is deliberate and
/// harmless: an action this worker never acknowledges is one the engine times
/// out and reassigns, whereas taking it on at the moment the worker stops
/// listening would only add a run to the drain. The official SDKs race the
/// same way.
async fn receive<S, A>(mut stream: S, on_action: &mut A, stop: &CancellationToken) -> Outcome
where
    S: Stream<Item = Result<AssignedAction, Status>> + Unpin,
    A: FnMut(AssignedAction),
{
    let mut received = false;
    loop {
        tokio::select! {
            () = stop.cancelled() => return Outcome::Stopped,
            item = stream.next() => match item {
                Some(Ok(action)) => {
                    received = true;
                    on_action(action);
                }
                Some(Err(status)) => return Outcome::Ended { status: Some(status), received },
                None => return Outcome::Ended { status: None, received },
            }
        }
    }
}

/// `classify_stream_end` only answers `Fatal` or `Other` for an actual status,
/// so the fallback is unreachable; it keeps the loop free of a panic path.
fn stream_error(status: Option<Status>) -> crate::Error {
    status
        .unwrap_or_else(|| Status::unknown("the action stream ended"))
        .into()
}

/// Reconnecting is normal, so only the first attempt and every fifth one are
/// worth a warning; the rest would drown a long outage in log lines.
fn log_reconnect(
    attempt: u32,
    consecutive_other: u32,
    delay: std::time::Duration,
    status: Option<&Status>,
) {
    let code = status.map(Status::code);
    let message = status.map(Status::message).unwrap_or_default();
    if attempt == 1 || attempt.is_multiple_of(5) {
        tracing::warn!(
            attempt,
            consecutive_other,
            ?delay,
            ?code,
            message,
            "reconnecting to the engine's action stream",
        );
    } else {
        tracing::debug!(
            attempt,
            consecutive_other,
            ?delay,
            ?code,
            message,
            "reconnecting to the engine's action stream",
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;
    use hatchet_proto::root::AssignedAction;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::mpsc;
    use tokio::time::Instant;
    use tokio_util::sync::CancellationToken;
    use tonic::{Code, Status};

    /// One scripted connection: either a stream of items, or a failure to
    /// connect at all.
    type Step = Result<Vec<Result<AssignedAction, Status>>, Status>;
    type ScriptedStream = tokio_stream::Iter<std::vec::IntoIter<Result<AssignedAction, Status>>>;

    /// A `connect` function driven by a script. Once the script runs out it
    /// blocks forever, so the loop sits waiting for `stop`.
    #[derive(Clone)]
    struct Script {
        steps: Arc<Mutex<VecDeque<Step>>>,
        calls: Arc<AtomicUsize>,
        connected: mpsc::UnboundedSender<()>,
    }

    impl Script {
        fn new(steps: Vec<Step>) -> (Self, mpsc::UnboundedReceiver<()>) {
            let (connected, rx) = mpsc::unbounded_channel();
            let script = Self {
                steps: Arc::new(Mutex::new(steps.into())),
                calls: Arc::new(AtomicUsize::new(0)),
                connected,
            };
            (script, rx)
        }

        async fn connect(self) -> Result<ScriptedStream, Status> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let _ = self.connected.send(());
            let step = self.steps.lock().unwrap().pop_front();
            match step {
                Some(Ok(items)) => Ok(tokio_stream::iter(items)),
                Some(Err(status)) => Err(status),
                None => std::future::pending().await,
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    fn action(id: &str) -> AssignedAction {
        AssignedAction {
            action_id: id.to_string(),
            ..AssignedAction::default()
        }
    }

    /// A sink for `on_action` that the test can read in order.
    fn collector() -> (
        impl FnMut(AssignedAction),
        mpsc::UnboundedReceiver<AssignedAction>,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        (
            move |received: AssignedAction| {
                let _ = tx.send(received);
            },
            rx,
        )
    }

    fn unknown(n: usize) -> Step {
        Err(Status::unknown(format!("odd failure {n}")))
    }

    #[tokio::test(start_paused = true)]
    async fn reconnects_after_a_clean_end_and_keeps_delivering() {
        let (script, mut connects) =
            Script::new(vec![Ok(vec![Ok(action("a1"))]), Ok(vec![Ok(action("a2"))])]);
        let (on_action, mut actions) = collector();
        let stop = CancellationToken::new();

        let handle = tokio::spawn({
            let script = script.clone();
            let stop = stop.clone();
            async move { run(move || script.clone().connect(), on_action, stop).await }
        });

        assert_eq!(actions.recv().await.unwrap().action_id, "a1");
        assert_eq!(actions.recv().await.unwrap().action_id, "a2");
        for _ in 0..3 {
            connects.recv().await.unwrap();
        }

        stop.cancel();
        handle.await.unwrap().unwrap();
        assert_eq!(script.calls(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn stop_ends_the_loop_while_a_stream_is_open() {
        let (on_action, mut actions) = collector();
        let stop = CancellationToken::new();

        let handle = tokio::spawn({
            let stop = stop.clone();
            async move {
                run(
                    || async {
                        // Delivers one action, then stays open forever.
                        Ok::<_, Status>(
                            tokio_stream::iter(vec![Ok(action("a1"))])
                                .chain(tokio_stream::pending()),
                        )
                    },
                    on_action,
                    stop,
                )
                .await
            }
        });

        assert_eq!(actions.recv().await.unwrap().action_id, "a1");
        stop.cancel();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_connect_error_is_classified_like_a_stream_error() {
        let (script, _connects) = Script::new(vec![
            Err(Status::unavailable("engine restarting")),
            Ok(vec![Ok(action("a1"))]),
        ]);
        let (on_action, mut actions) = collector();
        let stop = CancellationToken::new();

        let handle = tokio::spawn({
            let script = script.clone();
            let stop = stop.clone();
            async move { run(move || script.clone().connect(), on_action, stop).await }
        });

        assert_eq!(actions.recv().await.unwrap().action_id, "a1");
        stop.cancel();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_fatal_status_ends_the_loop_with_that_error() {
        let (script, _connects) =
            Script::new(vec![Ok(vec![Err(Status::unauthenticated("revoked"))])]);
        let (on_action, _actions) = collector();

        let result = run(
            || script.clone().connect(),
            on_action,
            CancellationToken::new(),
        )
        .await;

        let Err(Error::Grpc(status)) = result else {
            panic!("expected a gRPC error, got {result:?}");
        };
        assert_eq!(status.code(), Code::Unauthenticated);
        assert_eq!(status.message(), "revoked");
        assert_eq!(script.calls(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_fatal_connect_error_ends_the_loop() {
        let (script, _connects) = Script::new(vec![Err(Status::permission_denied("no"))]);
        let (on_action, _actions) = collector();

        let result = run(
            || script.clone().connect(),
            on_action,
            CancellationToken::new(),
        )
        .await;

        let Err(Error::Grpc(status)) = result else {
            panic!("expected a gRPC error, got {result:?}");
        };
        assert_eq!(status.code(), Code::PermissionDenied);
        assert_eq!(script.calls(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_status_ends_the_loop_cleanly() {
        let (script, _connects) =
            Script::new(vec![Ok(vec![Err(Status::cancelled("shutting down"))])]);
        let (on_action, _actions) = collector();

        let result = run(
            || script.clone().connect(),
            on_action,
            CancellationToken::new(),
        )
        .await;

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(script.calls(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn ten_consecutive_other_failures_give_up() {
        let (script, _connects) = Script::new((0..10).map(unknown).collect());
        let (on_action, _actions) = collector();

        let result = run(
            || script.clone().connect(),
            on_action,
            CancellationToken::new(),
        )
        .await;

        let Err(Error::Grpc(status)) = result else {
            panic!("expected a gRPC error, got {result:?}");
        };
        assert_eq!(status.code(), Code::Unknown);
        assert_eq!(status.message(), "odd failure 9");
        assert_eq!(script.calls(), 10);
    }

    #[tokio::test(start_paused = true)]
    async fn a_received_message_resets_the_failure_count() {
        let mut steps: Vec<Step> = (0..9).map(unknown).collect();
        steps.push(Ok(vec![
            Ok(action("a1")),
            Err(Status::unknown("odd failure after a1")),
        ]));
        steps.extend((10..18).map(unknown));
        steps.push(Ok(vec![Ok(action("a2"))]));
        let (script, _connects) = Script::new(steps);
        let (on_action, mut actions) = collector();
        let stop = CancellationToken::new();

        let handle = tokio::spawn({
            let script = script.clone();
            let stop = stop.clone();
            async move { run(move || script.clone().connect(), on_action, stop).await }
        });

        assert_eq!(actions.recv().await.unwrap().action_id, "a1");
        assert_eq!(actions.recv().await.unwrap().action_id, "a2");
        stop.cancel();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn backoff_is_bounded_by_the_stream_policy() {
        let mut steps: Vec<Step> = (0..6)
            .map(|n| Err(Status::unavailable(format!("restart {n}"))))
            .collect();
        steps.push(Ok(vec![Ok(action("a1"))]));
        let (script, _connects) = Script::new(steps);
        let (on_action, mut actions) = collector();
        let stop = CancellationToken::new();

        let started = Instant::now();
        let handle = tokio::spawn({
            let script = script.clone();
            let stop = stop.clone();
            async move { run(move || script.clone().connect(), on_action, stop).await }
        });

        assert_eq!(actions.recv().await.unwrap().action_id, "a1");
        let elapsed = started.elapsed();
        // Caps of the six reconnects: 1 + 2 + 4 + 8 + 16 + 30 seconds.
        assert!(elapsed <= Duration::from_secs(61), "{elapsed:?}");

        stop.cancel();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn stop_interrupts_a_backoff_sleep() {
        let (script, mut connects) = Script::new(vec![Err(Status::unavailable("restarting"))]);
        let (on_action, _actions) = collector();
        let stop = CancellationToken::new();

        let started = Instant::now();
        let handle = tokio::spawn({
            let script = script.clone();
            let stop = stop.clone();
            async move { run(move || script.clone().connect(), on_action, stop).await }
        });

        // The loop is sitting in its first backoff, whose cap is one second.
        connects.recv().await.unwrap();
        stop.cancel();
        handle.await.unwrap().unwrap();

        // Cancelling wakes the sleep at once, so the virtual clock never
        // moves; sleeping it through would show up here as up to a second.
        let elapsed = started.elapsed();
        assert_eq!(elapsed, Duration::ZERO, "the backoff was slept through");
    }
}
