//! Several exchanges on one thread: each one fails and restarts on its own.
use anyhow::{anyhow, Result};
use order_common::TradingVenue;
use std::{future::Future, time::Duration};
use tokio::{
    task::JoinSet,
    time::{timeout, Instant},
};
use tokio_util::sync::CancellationToken;

const FIRST_DELAY: Duration = Duration::from_secs(5);
const LONGEST_DELAY: Duration = Duration::from_secs(60);
/// A run this long counts as healthy, so the next failure starts at `FIRST_DELAY` again.
const HEALTHY: Duration = Duration::from_secs(300);
const CLEANUP: Duration = Duration::from_secs(8);

/// Runs until `stop`. Needs a `LocalSet`. `run` gets a token that ends that
/// one attempt, including the tasks it spawned.
pub async fn supervise<F, R>(venues: Vec<TradingVenue>, stop: CancellationToken, run: F)
where
    F: Fn(TradingVenue, CancellationToken) -> R + Clone + 'static,
    R: Future<Output = Result<()>> + 'static,
{
    let mut exchanges = JoinSet::new();
    for venue in venues {
        exchanges.spawn_local(keep_running(venue, stop.clone(), run.clone()));
    }
    while exchanges.join_next().await.is_some() {}
}

async fn keep_running<F, R>(venue: TradingVenue, stop: CancellationToken, run: F)
where
    F: Fn(TradingVenue, CancellationToken) -> R,
    R: Future<Output = Result<()>> + 'static,
{
    let name = venue.trade_engine_exchange();
    let mut delay = FIRST_DELAY;
    while !stop.is_cancelled() {
        let started = Instant::now();
        let token = stop.child_token();
        // Its own task, so that a panic ends this attempt and nothing else.
        let mut attempt = tokio::task::spawn_local(run(venue, token.clone()));
        let ended = tokio::select! {
            biased;
            ended = &mut attempt => Some(ended),
            _ = stop.cancelled() => None,
        };
        token.cancel();
        let Some(ended) = ended else {
            match timeout(CLEANUP, &mut attempt).await {
                Ok(Ok(Ok(()))) => log::info!("{name} stopped"),
                Ok(Ok(Err(error))) => log::warn!("{name} stopped with an error: {error:#}"),
                Ok(Err(error)) => log::error!("{name} stopped with a panic: {error}"),
                Err(_) => {
                    attempt.abort();
                    log::error!("{name} did not stop in {CLEANUP:?}")
                }
            }
            return;
        };
        if stop.is_cancelled() {
            return;
        }
        let error = match ended {
            Ok(Ok(())) => anyhow!("ended unexpectedly"),
            Ok(Err(error)) => error,
            Err(error) => anyhow!("panic: {error}"),
        };
        if started.elapsed() >= HEALTHY {
            delay = FIRST_DELAY;
        }
        log::error!(
            "{name} failed, restarting in {}s; other exchanges keep running: {error:#}",
            delay.as_secs()
        );
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = tokio::time::sleep(delay) => {}
        }
        delay = (delay * 2).min(LONGEST_DELAY);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::RefCell, rc::Rc};
    use TradingVenue::{BinanceFutures, BitgetFutures, GateFutures};

    #[tokio::test(start_paused = true)]
    async fn a_failing_exchange_restarts_without_touching_the_others() {
        let starts = Rc::new(RefCell::new(Vec::new()));
        let seen = starts.clone();
        let stop = CancellationToken::new();
        let end = stop.clone();
        let begin = tokio::time::Instant::now();
        tokio::task::LocalSet::new()
            .run_until(async move {
                tokio::task::spawn_local(async move {
                    tokio::time::sleep(Duration::from_secs(40)).await;
                    end.cancel();
                });
                supervise(
                    vec![BinanceFutures, BitgetFutures, GateFutures],
                    stop,
                    move |venue, token| {
                        let seen = seen.clone();
                        async move {
                            seen.borrow_mut().push((venue, begin.elapsed().as_secs()));
                            match venue {
                                BitgetFutures => anyhow::bail!("rejected"),
                                GateFutures => panic!("bug"),
                                _ => token.cancelled().await,
                            }
                            Ok(())
                        }
                    },
                )
                .await;
            })
            .await;
        assert_eq!(begin.elapsed().as_secs(), 40);
        let at = |venue| -> Vec<u64> {
            let starts = starts.borrow();
            starts
                .iter()
                .filter(|s| s.0 == venue)
                .map(|s| s.1)
                .collect()
        };
        assert_eq!(at(BinanceFutures), [0]);
        assert_eq!(at(BitgetFutures), [0, 5, 15, 35]);
        assert_eq!(at(GateFutures), [0, 5, 15, 35]);
    }

    #[tokio::test(start_paused = true)]
    async fn one_that_ignores_the_stop_does_not_hold_the_process() {
        let stop = CancellationToken::new();
        stop.cancel();
        let later = CancellationToken::new();
        let end = later.clone();
        let begin = tokio::time::Instant::now();
        tokio::task::LocalSet::new()
            .run_until(async move {
                // Already stopped: nothing starts.
                supervise(vec![GateFutures], stop, |_, _| async { panic!("started") }).await;
                tokio::task::spawn_local(async move {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    end.cancel();
                });
                supervise(vec![GateFutures], later, |_, _| std::future::pending()).await;
            })
            .await;
        assert_eq!(begin.elapsed(), Duration::from_secs(1) + CLEANUP);
    }
}
