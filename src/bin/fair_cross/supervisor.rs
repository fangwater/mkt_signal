//! One process, one local reactor per venue. Engine and account callbacks
//! share that reactor because the existing IPC publishers are thread-local.
use anyhow::{bail, ensure, Context, Result};
use order_common::TradingVenue;
use std::{future::Future, thread, time::Duration};
use tokio::{runtime::Builder, sync::watch, task::LocalSet, time::timeout};
use tokio_util::sync::CancellationToken;

pub const VENUES: [TradingVenue; 3] = [
    TradingVenue::BitgetFutures,
    TradingVenue::GateFutures,
    TradingVenue::BinanceFutures,
];

pub async fn pair<E, A>(stop: CancellationToken, engine: E, account: A) -> Result<()>
where
    E: Future<Output = Result<()>>,
    A: FnOnce(watch::Receiver<bool>) -> std::pin::Pin<Box<dyn Future<Output = Result<()>>>>,
{
    let (tx, rx) = watch::channel(false);
    let mut account = account(rx);
    tokio::pin!(engine);
    let (name, result) = tokio::select! {
        biased;
        _ = stop.cancelled() => {
            tx.send_replace(true);
            timeout(Duration::from_secs(8),async { tokio::try_join!(&mut engine,&mut account) }).await
                .context("venue shutdown timed out")??;
            return Ok(());
        }
        r = &mut engine => ("engine",r),
        r = &mut account => ("account",r),
    };
    let stopping = stop.is_cancelled();
    stop.cancel();
    tx.send_replace(true);
    let other = async {
        if name == "engine" {
            account.await
        } else {
            engine.await
        }
    };
    let cleanup = timeout(Duration::from_secs(8), other).await;
    result.with_context(|| format!("{name} failed"))?;
    ensure!(stopping, "{name} stopped unexpectedly");
    cleanup.context("peer shutdown timed out")?
}

pub async fn supervise<F, R, S>(run: F, signal: S) -> Result<()>
where
    F: Fn(TradingVenue, CancellationToken) -> R + Clone + Send + 'static,
    R: Future<Output = Result<()>>,
    S: Future<Output = Result<()>>,
{
    let stop = CancellationToken::new();
    let _guard = stop.clone().drop_guard();
    let mut workers = Vec::with_capacity(VENUES.len());
    let mut result = Ok(());
    for venue in VENUES {
        let name = venue.trade_engine_exchange();
        let token = stop.clone();
        let run = run.clone();
        let thread =
            thread::Builder::new()
                .name(format!("fair-{name}"))
                .spawn(move || -> Result<()> {
                    let _guard = token.clone().drop_guard();
                    let rt = Builder::new_current_thread().enable_all().build()?;
                    let outcome = LocalSet::new().block_on(&rt, run(venue, token.clone()));
                    let stopped = token.is_cancelled();
                    token.cancel();
                    rt.shutdown_timeout(Duration::from_secs(1));
                    outcome?;
                    if !stopped {
                        bail!("venue exited unexpectedly")
                    }
                    Ok(())
                });
        match thread {
            Ok(handle) => workers.push((name, handle)),
            Err(err) => {
                result = Err(err).context("start venue reactor");
                stop.cancel();
                break;
            }
        }
    }
    tokio::select! {
        _ = stop.cancelled() => (),
        r = signal => {result=r; stop.cancel();}
    }
    // Always join the other accounts, including when one worker panics.
    for (name, worker) in workers {
        let joined = worker
            .join()
            .unwrap_or_else(|_| Err(anyhow::anyhow!("worker panic")));
        result = result.and(joined.with_context(|| format!("{name} worker")));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::HashSet,
        future::pending,
        sync::{Arc, Mutex},
    };
    #[tokio::test]
    async fn one_process_three_reactors_six_jobs() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let done = Arc::new(tokio::sync::Notify::new());
        let stop = done.clone();
        let trace = seen.clone();
        let result = supervise(
            move |venue, token| {
                let seen = seen.clone();
                let done = done.clone();
                async move {
                    let mark = move |job| {
                        let mut events = seen.lock().unwrap();
                        events.push((std::process::id(), thread::current().id(), venue, job));
                        if events.len() == 6 {
                            done.notify_one();
                        }
                    };
                    let other = mark.clone();
                    pair(
                        token.clone(),
                        async move {
                            mark("engine");
                            token.cancelled().await;
                            Ok(())
                        },
                        move |mut rx| {
                            Box::pin(async move {
                                other("account");
                                rx.changed().await?;
                                ensure!(*rx.borrow());
                                Ok(())
                            })
                        },
                    )
                    .await
                }
            },
            async move {
                timeout(Duration::from_secs(4), stop.notified()).await?;
                Ok(())
            },
        )
        .await;
        result.unwrap();
        let rows = trace.lock().unwrap();
        assert_eq!(rows.len(), 6);
        assert!(rows.iter().all(|x| x.0 == std::process::id()));
        assert_eq!(rows.iter().map(|x| x.1).collect::<HashSet<_>>().len(), 3);
        for venue in VENUES {
            let jobs: Vec<_> = rows.iter().filter(|x| x.2 == venue).collect();
            assert_eq!(jobs.len(), 2);
            assert_eq!(jobs[0].1, jobs[1].1);
            assert_ne!(jobs[0].3, jobs[1].3);
        }
    }

    #[tokio::test]
    async fn a_failed_account_stops_all_engines() {
        let result = supervise(
            |venue, stop| async move {
                pair(
                    stop.clone(),
                    async move {
                        stop.cancelled().await;
                        Ok(())
                    },
                    move |mut rx| {
                        Box::pin(async move {
                            if venue == TradingVenue::GateFutures {
                                bail!("monitor error");
                            }
                            rx.changed().await?;
                            Ok(())
                        })
                    },
                )
                .await
            },
            pending(),
        )
        .await;
        assert!(format!("{:#}", result.unwrap_err()).contains("monitor error"));
    }
}
