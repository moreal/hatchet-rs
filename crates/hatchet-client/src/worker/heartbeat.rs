//! The worker's heartbeat loop.
//!
//! Network-agnostic on purpose: `run` is handed a function that sends one
//! heartbeat, so the timing can be tested without a socket.

use std::time::Duration;

use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

/// How often the worker tells the engine it is still alive. The engine marks a
/// worker inactive well after this, so a few missed beats are survivable.
pub(crate) const INTERVAL: Duration = Duration::from_secs(4);

/// Beats once immediately, then every [`INTERVAL`], until `stop` fires.
///
/// A failed beat is logged and forgotten: the engine will either see the next
/// one or time the worker out, and tearing the worker down over a single
/// failed heartbeat would be worse than missing it. Ticks that are missed
/// because a beat took longer than [`INTERVAL`] are delayed, not bunched up
/// ([`MissedTickBehavior::Delay`]), so a slow engine cannot make the worker
/// beat in a tight loop.
pub(crate) async fn run<F, Fut>(mut beat: F, stop: CancellationToken)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), tonic::Status>>,
{
    let mut ticker = tokio::time::interval(INTERVAL);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        // The first tick completes immediately, so this beats right away.
        tokio::select! {
            () = stop.cancelled() => return,
            _ = ticker.tick() => {}
        }
        tokio::select! {
            () = stop.cancelled() => return,
            result = beat() => {
                if let Err(status) = result {
                    tracing::warn!(
                        code = ?status.code(),
                        message = status.message(),
                        "worker heartbeat failed",
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::time::Instant;
    use tokio_util::sync::CancellationToken;
    use tonic::Status;

    #[tokio::test(start_paused = true)]
    async fn beats_immediately_and_then_every_four_seconds() {
        let start = Instant::now();
        let beats: Arc<Mutex<Vec<Duration>>> = Arc::new(Mutex::new(Vec::new()));
        let stop = CancellationToken::new();

        let handle = tokio::spawn({
            let beats = Arc::clone(&beats);
            let stop = stop.clone();
            async move {
                run(
                    move || {
                        let beats = Arc::clone(&beats);
                        async move {
                            beats.lock().unwrap().push(start.elapsed());
                            Ok(())
                        }
                    },
                    stop,
                )
                .await;
            }
        });

        tokio::time::sleep(Duration::from_secs(9)).await;
        stop.cancel();
        handle.await.unwrap();

        let recorded = beats.lock().unwrap().clone();
        assert_eq!(
            recorded,
            [
                Duration::ZERO,
                Duration::from_secs(4),
                Duration::from_secs(8)
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_beat_does_not_stop_the_loop() {
        let calls = Arc::new(AtomicUsize::new(0));
        let stop = CancellationToken::new();

        let handle = tokio::spawn({
            let calls = Arc::clone(&calls);
            let stop = stop.clone();
            async move {
                run(
                    move || {
                        let calls = Arc::clone(&calls);
                        async move {
                            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                                Err(Status::unavailable("engine restarting"))
                            } else {
                                Ok(())
                            }
                        }
                    },
                    stop,
                )
                .await;
            }
        });

        tokio::time::sleep(Duration::from_secs(9)).await;
        stop.cancel();
        handle.await.unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn stops_when_cancelled() {
        let calls = Arc::new(AtomicUsize::new(0));
        let stop = CancellationToken::new();

        let handle = tokio::spawn({
            let calls = Arc::clone(&calls);
            let stop = stop.clone();
            async move {
                run(
                    move || {
                        let calls = Arc::clone(&calls);
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            Ok(())
                        }
                    },
                    stop,
                )
                .await;
            }
        });

        tokio::time::sleep(Duration::from_secs(1)).await;
        stop.cancel();
        handle.await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
