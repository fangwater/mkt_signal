//! Read factual factor signals of every interval from the CTA worker over the local observation tunnel.
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
struct Worker {
    #[serde(flatten)]
    primary: Product,
    #[serde(default)]
    products: BTreeMap<String, Product>,
}

#[derive(Deserialize)]
struct Product {
    strategy_group: String,
    exchange: Option<String>,
    manager_publication: Option<Publication>,
    /// The aggregate target; its contract is the one the product trades now.
    summary: Option<Summary>,
    dominant: Option<Contract>,
    #[serde(default)]
    frequencies: BTreeMap<String, Frequency>,
}

#[derive(Deserialize)]
struct Publication {
    source_id: String,
}

#[derive(Deserialize)]
struct Summary {
    contract: Option<String>,
    member: Option<String>,
}

#[derive(Deserialize)]
struct Contract {
    contract: Option<String>,
}

/// One bar interval, or `day` with its momentum vote and daily rules.
#[derive(Deserialize)]
struct Frequency {
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    trading: bool,
    positions: Option<Decision>,
    rules: Option<Vec<Rule>>,
    factor: Option<String>,
    vote: Option<Vote>,
    rule_positions: Option<Vec<Option<f64>>>,
    rule_state: Option<RuleState>,
}

#[derive(Deserialize)]
struct Decision {
    decision_ms: i64,
}

#[derive(Deserialize)]
struct Rule {
    factor: String,
    id: Option<String>,
    flag: Option<f64>,
}

#[derive(Deserialize)]
struct Vote {
    position: Option<f64>,
    signal_day: Option<u32>,
}

#[derive(Deserialize)]
struct RuleState {
    outcome: Option<Outcome>,
}

#[derive(Deserialize)]
struct Outcome {
    signal_day: Option<u32>,
}

pub struct ProductSignals {
    /// Whether Manager carries this product's strategy group for the account.
    pub bound: bool,
    /// Manager member that carries the product target.
    pub member: String,
    pub signals: Vec<FactorSignals>,
}

#[derive(Serialize)]
pub struct FactorSignals {
    interval: String,
    /// False when the interval is computed but excluded from the target.
    trading: bool,
    decision_ms: Option<i64>,
    signal_day: Option<u32>,
    rules: Vec<FactorSignal>,
}

#[derive(Serialize)]
struct FactorSignal {
    factor: String,
    id: Option<String>,
    /// Position of this factor in [-1, 1]; `None` until it has one.
    signal: Option<f64>,
}

impl Frequency {
    fn signals(self, interval: String) -> Option<FactorSignals> {
        if !self.enabled {
            return None;
        }
        let vote_day = self.vote.as_ref().and_then(|vote| vote.signal_day);
        let rule_day = self
            .rule_state
            .and_then(|state| state.outcome)
            .and_then(|outcome| outcome.signal_day);
        let day = interval == "day";
        let daily = self.rule_positions.unwrap_or_default();
        let momentum = self.factor.map(|factor| FactorSignal {
            factor,
            id: None,
            signal: self.vote.and_then(|vote| vote.position),
        });
        let rules = self.rules.unwrap_or_default().into_iter().enumerate();
        let rules: Vec<_> = momentum
            .into_iter()
            .chain(rules.map(|(index, rule)| FactorSignal {
                signal: if day {
                    daily.get(index).copied().flatten()
                } else {
                    rule.flag
                },
                factor: rule.factor,
                id: rule.id,
            }))
            .collect();
        (!rules.is_empty()).then_some(FactorSignals {
            interval,
            trading: self.trading,
            decision_ms: self
                .positions
                .map(|decision| decision.decision_ms)
                .filter(|ms| *ms > 0),
            signal_day: vote_day.or(rule_day),
            rules,
        })
    }
}

/// Signals of every product configured for `source`, keyed by native market.
/// Flat products and those without a Manager group are included; `bound` marks
/// the latter. Manager has already authorized the viewer for the whole account.
pub async fn factor_signals(
    client: &reqwest::Client,
    port: u16,
    source: &str,
    groups: &BTreeSet<&str>,
) -> Result<BTreeMap<String, ProductSignals>> {
    let response = client
        .get(format!("http://127.0.0.1:{port}/state"))
        .send()
        .await?;
    let worker: Worker = super::manager::decode_json(response)
        .await
        .context("read CTA product signals")?;
    Ok(std::iter::once(worker.primary)
        .chain(worker.products.into_values())
        .filter_map(|product| {
            if product.manager_publication?.source_id != source {
                return None;
            }
            let bound = groups.contains(product.strategy_group.as_str());
            let (contract, member) = product
                .summary
                .map_or((None, None), |summary| (summary.contract, summary.member));
            let contract = contract
                .filter(|contract| !contract.is_empty())
                .or_else(|| product.dominant?.contract)
                .filter(|contract| !contract.is_empty())?;
            let market = format!("{}:{contract}", product.exchange?);
            let signals: Vec<_> = product
                .frequencies
                .into_iter()
                .filter_map(|(interval, frequency)| frequency.signals(interval))
                .collect();
            let member = member.unwrap_or_else(|| format!("{}-1h", product.strategy_group));
            (!signals.is_empty()).then_some((
                market,
                ProductSignals {
                    bound,
                    member,
                    signals,
                },
            ))
        })
        .collect())
}
