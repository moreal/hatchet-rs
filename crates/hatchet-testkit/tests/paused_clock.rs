//! The mock engine under tokio's paused clock: real sockets and a fake clock
//! only mix if the clock cannot leap over a round trip, and if waiting for the
//! engine is budgeted in real time.

use std::time::{Duration, Instant};

use hatchet_proto::root::GetVersionRequest;
use hatchet_proto::root::dispatcher_client::DispatcherClient;
use hatchet_testkit::{MockEngine, pin_paused_clock};

/// A paused clock auto-advances to the next pending timer every time the
/// runtime parks with nothing ready — which is exactly what it does while
/// waiting for bytes from the engine. Without a [`pin_paused_clock`] guard the
/// first park therefore fires `wait_until`'s own five-second timer before the
/// round trip has even happened, and only a real-time budget keeps the wait
/// alive to see the call arrive.
#[tokio::test(start_paused = true)]
async fn wait_until_outlives_a_fake_clock_that_jumps() {
    let engine = MockEngine::start().await;
    let uri = format!("http://{}", engine.host_port());
    tokio::spawn(async move {
        DispatcherClient::connect(uri)
            .await
            .expect("connect to the mock engine")
            .get_version(GetVersionRequest {})
            .await
            .expect("GetVersion");
    });

    engine
        .wait_until("a GetVersion call", |engine| {
            !engine.calls_to("GetVersion").is_empty()
        })
        .await;

    assert_eq!(engine.calls_to("GetVersion").len(), 1);
}

/// With the pin held, a round trip costs a few milliseconds of virtual time
/// instead of jumping past a deadline that a real engine would never have hit.
#[tokio::test(start_paused = true)]
async fn the_pin_keeps_a_long_deadline_from_firing_over_a_round_trip() {
    let _pin = pin_paused_clock();
    let engine = MockEngine::start().await;
    let started = tokio::time::Instant::now();

    let round_trip = async {
        DispatcherClient::connect(format!("http://{}", engine.host_port()))
            .await
            .expect("connect to the mock engine")
            .get_version(GetVersionRequest {})
            .await
            .expect("GetVersion")
    };
    tokio::time::timeout(Duration::from_secs(30), round_trip)
        .await
        .expect("the 30s deadline must not fire over a loopback round trip");

    let virtual_elapsed = started.elapsed();
    assert!(
        virtual_elapsed < Duration::from_secs(1),
        "{virtual_elapsed:?} of virtual time for one round trip: the clock is not pinned"
    );
}

/// Dropping the guard hands the clock back: with no millisecond timer left to
/// step to, one park skips a whole hour again.
#[tokio::test(start_paused = true)]
async fn dropping_the_pin_lets_the_clock_leap_again() {
    drop(pin_paused_clock());

    let started = Instant::now();
    tokio::time::sleep(Duration::from_secs(3600)).await;

    // Pinned, an hour would be 3.6 million park cycles and take seconds.
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
}

/// A condition that never comes true must still give up, in real time, rather
/// than spin for as long as the test runner allows. The wait runs on a thread
/// of its own so its panic can be caught and timed. It prints that panic; the
/// test passes when it sees it.
#[test]
fn a_wait_that_never_comes_true_gives_up_after_five_real_seconds() {
    let started = Instant::now();
    let gave_up = std::thread::spawn(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("build a paused runtime");
        runtime.block_on(async {
            let engine = MockEngine::start().await;
            engine
                .wait_until("something that never happens", |_| false)
                .await;
        });
    })
    .join()
    .is_err();
    let elapsed = started.elapsed();

    assert!(gave_up, "the wait must panic rather than hang");
    assert!(
        elapsed >= Duration::from_secs(5),
        "{elapsed:?}: the fake clock cut the budget short"
    );
    assert!(
        elapsed < Duration::from_secs(30),
        "{elapsed:?}: the wait ran far past its budget"
    );
}
