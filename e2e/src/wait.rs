//! Bounded waiting. Every wait in the check goes through here, so none of
//! them can hang: one that runs out says what it was waiting for and the
//! last thing it saw.

use std::future::Future;
use std::time::Duration;

use hatchet_client::Client;

/// The gap between two looks at a condition — a sampling interval, not a
/// synchronisation device: [`eventually`] still ends on the condition.
pub const POLL: Duration = Duration::from_millis(250);

/// `future`, or an error naming `what` once `limit` has passed.
///
/// # Errors
///
/// `"<what>: not within <limit>s"` when the time runs out.
pub async fn bounded<T>(
    what: &str,
    limit: Duration,
    future: impl Future<Output = T>,
) -> Result<T, String> {
    tokio::time::timeout(limit, future)
        .await
        .map_err(|_| format!("{what}: not within {}s", limit.as_secs()))
}

/// Asks `probe` every [`POLL`] until it answers `Ok`, for at most `limit`.
/// An `Err` from `probe` means "not yet, because …".
///
/// # Errors
///
/// `"<what>: not within <limit>s; last: <the last Err>"` when the time runs
/// out.
pub async fn eventually<T, F, Fut>(what: &str, limit: Duration, mut probe: F) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, String>>,
{
    let deadline = tokio::time::Instant::now() + limit;
    let mut last = String::from("no attempt finished");
    loop {
        match tokio::time::timeout_at(deadline, probe()).await {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(note)) => last = note,
            Err(_) => last = format!("an attempt was still running at the deadline ({last})"),
        }
        if tokio::time::Instant::now() + POLL > deadline {
            return Err(format!(
                "{what}: not within {}s; last: {last}",
                limit.as_secs()
            ));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// The version the engine reports over `GetVersion`, once it answers.
///
/// # Errors
///
/// As [`eventually`], when the engine has not answered within `limit`.
pub async fn engine_version(client: &Client, limit: Duration) -> Result<String, String> {
    eventually(
        "the engine to answer GetVersion",
        limit,
        move || async move {
            match client.engine_version().await {
                Ok(version) if !version.is_empty() => Ok(version),
                Ok(_) => Err("the engine reported an empty version".to_string()),
                Err(error) => Err(error.to_string()),
            }
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{bounded, eventually};

    // Pure timers and no socket: a paused clock, and no `pin_paused_clock`
    // (AGENTS.md, "Testing rules").

    #[tokio::test(start_paused = true)]
    async fn eventually_returns_the_first_success() {
        let mut attempts = 0;
        let got = eventually("the third attempt", Duration::from_secs(5), || {
            attempts += 1;
            let attempt = attempts;
            async move {
                if attempt < 3 {
                    Err(format!("attempt {attempt}"))
                } else {
                    Ok(attempt)
                }
            }
        })
        .await;
        assert_eq!(got, Ok(3));
    }

    #[tokio::test(start_paused = true)]
    async fn eventually_names_what_it_waited_for_and_the_last_note() {
        let got: Result<(), String> = eventually("the moon", Duration::from_secs(2), || async {
            Err("still rising".to_string())
        })
        .await;
        let error = got.unwrap_err();
        assert!(error.starts_with("the moon: not within 2s"), "{error}");
        assert!(error.ends_with("last: still rising"), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn bounded_gives_up_at_the_limit() {
        let got = bounded(
            "a future that never ends",
            Duration::from_secs(3),
            std::future::pending::<()>(),
        )
        .await;
        assert_eq!(
            got,
            Err("a future that never ends: not within 3s".to_string())
        );
    }
}
