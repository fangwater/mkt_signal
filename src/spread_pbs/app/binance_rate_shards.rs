use super::*;
use std::collections::HashMap;

pub(super) struct RateShards {
    count: usize,
    weights_path: String,
    trades: bool,
}

impl RateShards {
    pub(super) fn from_env(trades: bool) -> Result<Option<Self>> {
        let key = if trades {
            "SPREAD_PBS_BINANCE_TRADE_SHARDS"
        } else {
            "SPREAD_PBS_BINANCE_BBO_SHARDS"
        };
        let Ok(raw) = env::var(key) else {
            return Ok(None);
        };
        let count = raw.parse().with_context(|| format!("invalid {key}"))?;
        anyhow::ensure!((1..=64).contains(&count), "{key} must be 1..=64");
        Ok(Some(Self {
            count,
            weights_path: env::var("SPREAD_PBS_BINANCE_WS_RATES")
                .context("missing per-symbol WS rate sample")?,
            trades,
        }))
    }

    fn groups(&self, symbols: &[String]) -> Result<Vec<Vec<String>>> {
        let tsv =
            std::fs::read_to_string(&self.weights_path).context("read Binance WS rate sample")?;
        let mut weights = HashMap::new();
        for line in tsv.lines() {
            let mut cols = line.split('\t');
            let symbol = cols.next().context("missing symbol")?;
            let quotes = cols.next().context("missing BBO count")?.parse::<u64>()?;
            let prints = cols.next().context("missing trade count")?.parse::<u64>()?;
            anyhow::ensure!(
                !symbol.is_empty() && cols.next().is_none(),
                "invalid WS rate row"
            );
            weights.insert(symbol, if self.trades { prints } else { quotes });
        }
        anyhow::ensure!(weights.values().any(|&v| v > 0), "empty WS rate sample");
        Ok(partition(symbols, &weights, self.count))
    }
}

fn partition(symbols: &[String], weights: &HashMap<&str, u64>, count: usize) -> Vec<Vec<String>> {
    let mut ranked = symbols.to_vec();
    ranked.sort();
    ranked.dedup();
    let weight = |s: &String| weights.get(s.as_str()).copied().unwrap_or(1).max(1);
    ranked.sort_by_key(|s| std::cmp::Reverse(weight(s)));
    let n = count.min(ranked.len());
    let mut groups = vec![Vec::new(); n];
    let mut loads = vec![0u128; n];
    for s in ranked {
        let index = (0..n)
            .min_by_key(|&i| (loads[i], groups[i].len(), i))
            .unwrap();
        loads[index] += u128::from(weight(&s));
        groups[index].push(s);
    }
    groups
}

fn start_side(
    ctx: &LegCtx,
    groups: &[Vec<String>],
    trades: Option<&Rc<TradeOutputs>>,
    side: &str,
    ip: &str,
) -> Vec<WsLeg> {
    groups
        .iter()
        .enumerate()
        .map(|(i, symbols)| {
            let label = format!(
                "bn-{}-{side}-{i}",
                if trades.is_some() { "trade" } else { "bbo" }
            );
            if let Some(publisher) = trades {
                spawn_direct_replacement_leg(
                    label,
                    ctx.adapter
                        .trade_ws_url()
                        .expect("native Binance trade URL"),
                    ip.to_owned(),
                    ctx.adapter.build_trade_subscribe(symbols),
                    ctx.adapter.clone(),
                    Some(publisher.clone()),
                    None,
                    None,
                    None,
                    None,
                    ctx.state.clone(),
                )
            } else {
                spawn_leg(
                    label,
                    ip.to_owned(),
                    ctx.url.clone(),
                    MarketSource::Other,
                    ctx.adapter.build_subscribe(symbols),
                    ctx,
                    ctx.publisher.clone().expect("bookticker publisher"),
                )
            }
        })
        .collect()
}

async fn stop_side(legs: &mut Vec<WsLeg>) {
    for l in legs.iter() {
        let _ = l.shutdown_tx.send(true);
    }
    for l in legs.drain(..) {
        let _ = l.handle.await;
    }
}

pub(super) async fn run(
    policy: RateShards,
    ctx: LegCtx,
    config: &Config,
    symbols: Vec<String>,
    ips: [String; 2],
    trades: Option<Rc<TradeOutputs>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let groups = policy.groups(&symbols)?;
    let labels = ["primary", "secondary"];
    let mut sides = [
        start_side(&ctx, &groups, trades.as_ref(), labels[0], &ips[0]),
        start_side(&ctx, &groups, trades.as_ref(), labels[1], &ips[1]),
    ];
    log::info!(
        "Binance rate shards started symbols={} groups={} replicas=2 trades={}",
        symbols.len(),
        groups.len(),
        policy.trades
    );
    let mut refresh =
        tokio::time::interval(Duration::from_secs(config.restart_duration_secs.max(2)) / 2);
    let mut stats = tokio::time::interval(Duration::from_secs(30));
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    stats.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    refresh.tick().await;
    let mut side = 1;
    loop {
        tokio::select! {
            changed=shutdown.changed()=>{if changed.is_err() || *shutdown.borrow(){break}},
            _=stats.tick()=>{
                let mut s=ctx.state.borrow_mut();
                if let Some(l)=&mut s.binance_feed_latency {l.log_completed(get_timestamp_us());}
                log::info!("Binance rate shards published BBO={} trade={}",s.published,s.trades_published);
            }
            _=refresh.tick()=>{
                let next=async {
                    let symbols=apply_symbol_filter(get_symbols_for_venue(config).await?, config.venue.data_pub_slug());
                    anyhow::ensure!(!symbols.is_empty(), "empty Binance symbol refresh");
                    let groups=policy.groups(&symbols)?;
                    if let Some(p)=&ctx.publisher {p.seed_symbols(&symbols)?;}
                    if let Some(p)=&trades {p.seed_symbols(&symbols)?;}
                    ctx.adapter.seed_symbols(&symbols);
                    ctx.state.borrow_mut().symbol_state.ensure_symbols(&symbols);
                    Ok::<_,anyhow::Error>(groups)
                }.await;
                match next {
                    Ok(groups)=>{
                        // Only one replica rotates at a time. Its peer still covers the whole market.
                        stop_side(&mut sides[side]).await;
                        sides[side]=start_side(&ctx,&groups,trades.as_ref(),labels[side],&ips[side]);
                        side=1-side;
                    }
                    Err(err)=>log::warn!("keep current Binance rate shards after refresh failure: {err:#}"),
                }
            }
        }
    }
    for side in &mut sides {
        stop_side(side).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn full_universe_including_unseen_and_tradfi_is_partitioned_once() {
        let market = ["BTC", "ETH", "SOL", "XAU", "NEW", "BTC"].map(str::to_string);
        let weights = HashMap::from([("BTC", 100), ("ETH", 60), ("SOL", 40), ("XAU", 0)]);
        let g = partition(&market, &weights, 2);
        assert_eq!(g, vec![vec!["BTC", "NEW"], vec!["ETH", "SOL", "XAU"]]);
        let mut reversed = market.to_vec();
        reversed.reverse();
        assert_eq!(g, partition(&reversed, &weights, 2));
    }
}
