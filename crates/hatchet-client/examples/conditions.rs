//! Tasks gated by conditions: `publish` waits for an approval event and goes
//! ahead on its own if none arrives within ten seconds, and `open-ticket` is
//! skipped because the review came back clean.
//!
//! Run against a local hatchet-lite engine (see `examples/README.md`):
//!
//!     cargo run -p hatchet-client --example conditions

use std::time::{Duration, Instant};

use hatchet_client::{
    Client, Condition, PushOpts, RunOpts, TaskBuilder, Workflow, WorkflowResult, any_of,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

#[derive(Clone, Deserialize, Serialize)]
struct Change {
    id: String,
}

#[derive(Clone, Deserialize, Serialize)]
struct Review {
    findings: u32,
}

#[derive(Deserialize, Serialize)]
struct Published {
    change: String,
}

/// How long `publish` waits for its approval event before publishing anyway.
///
/// Ten seconds keeps the example quick while staying well clear of the one
/// second below which a sleep condition was observed not to fire at all. It
/// is also what tells this process which of the two conditions released the
/// task: the run cannot finish sooner than this unless the event did it.
const APPROVAL_DEADLINE: Duration = Duration::from_secs(10);

/// How long this example waits for the run, and for the first task in it,
/// before giving up.
///
/// Both waits are bounded so that a workflow that is never released — a
/// mistyped event key, say — ends the example with an error instead of
/// hanging. A local engine needs nothing like this long.
const WAIT_LIMIT: Duration = Duration::from_secs(60);

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let client = Client::from_env()?;

    // `review` carries no conditions, so its arrival says the run is under
    // way — and with it, that `publish` is already waiting for its event. The
    // engine weighs a pending event condition against pushes that follow it,
    // so this example pushes only once this has reported in.
    let (reviewed, mut reviews) = mpsc::unbounded_channel();
    let review =
        TaskBuilder::<Change, Review>::new("review").handler(move |_ctx, _change: Change| {
            let reviewed = reviewed.clone();
            async move {
                let _ = reviewed.send(());
                // A clean bill of health, which is what skips `open-ticket`.
                Ok(Review { findings: 0 })
            }
        });

    // Skipped when the review found nothing. A parent condition reads the
    // parent's output as `output`, and needs no `wait_for` beside it: the
    // engine weighs it as soon as the parent finishes.
    let open_ticket = TaskBuilder::<Change, ()>::new("open-ticket")
        .skip_if(Condition::parent(&review).expression("output.findings == 0"))
        .handler(|_ctx, change: Change| async move {
            println!("opening a ticket for {}", change.id);
            Ok(())
        })
        .parent(&review);

    // No parent, so it starts waiting the moment the run is triggered.
    // Whichever of the two conditions is satisfied first releases it: the
    // approval event, or the sleep that gives up waiting for it.
    let publish = TaskBuilder::<Change, Published>::new("publish")
        .wait_for(any_of([
            Condition::on_event("publish.approved"),
            Condition::sleep(APPROVAL_DEADLINE),
        ]))
        .handler(|_ctx, change: Change| async move { Ok(Published { change: change.id }) });

    let workflow = Workflow::new("conditions-example")
        .task(&review)
        .task(&open_ticket)
        .task(&publish);

    let worker = client
        .worker("conditions-example")
        .register(&workflow)
        .build()
        .await?;
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());

    let change = Change {
        id: "chg-7".to_string(),
    };
    let triggered = Instant::now();
    let outcome: Result<WorkflowResult, Box<dyn std::error::Error>> = async {
        let handle = workflow
            .run_no_wait(&client, &change, RunOpts::default())
            .await?;
        // The subscription to the run's result opens when `result` is first
        // awaited, so it is started here — before the push that can end the
        // run — rather than after it.
        let finished = tokio::spawn(async move { handle.result().await });

        match tokio::time::timeout(WAIT_LIMIT, reviews.recv()).await {
            Ok(Some(())) => {}
            Ok(None) => return Err("the worker's channel closed before the review ran".into()),
            Err(elapsed) => return Err(elapsed.into()),
        }

        let approval = client
            .events()
            .push(
                "publish.approved",
                &serde_json::json!({ "by": "release-manager" }),
                PushOpts::default(),
            )
            .await?;
        println!("pushed event {} under key {}", approval.id, approval.key);

        let finished = tokio::time::timeout(WAIT_LIMIT, finished).await?;
        Ok(finished??)
    }
    .await;

    shutdown.shutdown();
    running.await??;

    let result = outcome?;
    let published: Published = result.output(&publish)?;
    // The sleep counts from the trigger, so a run that finished sooner than
    // the deadline can only have been released by the event.
    let released_by = if triggered.elapsed() < APPROVAL_DEADLINE {
        "the approval event"
    } else {
        "the fallback sleep"
    };
    println!(
        "published {} after {released_by}; open-ticket was skipped: {}",
        published.change,
        result.was_skipped(&open_ticket)
    );
    Ok(())
}
