//! Order-chain facts shared by snapshot, streaming and query sources.

use crate::{
    decimal::DecimalValue,
    price::PriceScale,
    proto::{
        order_2::{Order, OrderStatus, Trade, TransactionStatus},
        shared_1::{order_status::Status as OrderCode, transaction_status::Status as TxCode},
    },
    session::timestamp_us,
};
use anyhow::{ensure, Context, Result};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lifecycle {
    New,
    Partial,
    Filled,
    Canceled,
    Expired,
}

impl Lifecycle {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Filled | Self::Canceled | Self::Expired)
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct ActiveOrder {
    pub order_id: String,
    pub cl_order_id: String,
}

#[derive(Clone)]
pub struct Fill {
    pub trade: Trade,
    pub trans_id: u64,
    pub qty: u64,
    pub maker: Option<bool>,
}

pub struct FillChange {
    pub fill: Fill,
    pub reversal: Option<u64>,
    pub evidence: TransactionEvidence,
    pub commission: Option<(String, f64)>,
    pub ref_trade_id: Option<String>,
    pub event_us: i64,
    pub cumulative: u64,
}

#[derive(Clone, Default)]
pub struct OrderEvidence {
    pub order_id: String,
    pub exec_order_id: Option<String>,
    pub status: u32,
    pub cumulative_fee: Option<(String, f64)>,
}

#[derive(Clone)]
pub struct TransactionEvidence {
    pub order: OrderEvidence,
    pub status: u32,
    pub trans_id: u64,
    pub ref_trans_id: Option<u64>,
    pub orig_cl_order_id: Option<String>,
    pub cl_order_id: String,
    pub reject_code: Option<u32>,
    pub trade_match_id: Option<String>,
    pub position_effect: Option<u32>,
    pub commission: Option<(String, f64)>,
}

impl TransactionEvidence {
    fn new(order: &OrderEvidence, tx: &TransactionStatus) -> Self {
        Self {
            order: order.clone(),
            status: tx.status,
            trans_id: tx.trans_id,
            ref_trans_id: tx.ref_trans_id,
            orig_cl_order_id: tx.orig_cl_order_id.clone(),
            cl_order_id: tx.cl_order_id.clone(),
            reject_code: tx.reject_code,
            trade_match_id: tx.trade_match_id.clone(),
            position_effect: tx.open_close_effect,
            commission: tx
                .fill_commission
                .as_ref()
                .map(|fee| (fee.commission_currency.clone(), fee.commission)),
        }
    }
}

pub struct Merge {
    pub fills: Vec<FillChange>,
    pub actions: Vec<Action>,
    pub changed: bool,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Action {
    pub code: TxCode,
    pub cl_order_id: String,
    pub reject_code: Option<u32>,
}

#[derive(Default)]
pub struct Chain {
    ids: HashSet<String>,
    clients: HashSet<String>,
    cancel_outcomes: HashMap<String, (u64, bool)>,
    pub order: Option<Order>,
    pub original_cl_id: Option<String>,
    pub active: Option<ActiveOrder>,
    pub lifecycle: Option<Lifecycle>,
    pub raw_status: u32,
    pub evidence: OrderEvidence,
    pub transaction_evidence: Option<TransactionEvidence>,
    pub event_us: i64,
    pub filled: u64,
    pub remaining: Option<u64>,
    pub needs_query: bool,
    pub amendment: Option<bool>,
    pub action_in_flight: bool,
    revision: (u64, i64),
    active_revision: (u64, i64),
    active_tx: u64,
    expected_filled: Option<u64>,
    observed_order_id: Option<String>,
    uncertain_order: bool,
    uncertain_tx: bool,
    transient_rejection: bool,
    seen: HashSet<u64>,
    waiting: BTreeMap<u64, (OrderEvidence, TransactionStatus)>,
    fills: HashMap<u64, Vec<Fill>>,
}

impl Chain {
    pub fn matches_client(&self, id: &str) -> bool {
        self.clients.contains(id)
    }

    pub fn client_ids(&self) -> impl Iterator<Item = &str> {
        self.clients.iter().map(String::as_str)
    }

    pub fn matches_order(&self, id: &str) -> bool {
        self.ids.contains(id)
    }

    pub fn cancel_outcome(&self, cl_id: &str) -> Option<bool> {
        self.cancel_outcomes
            .get(cl_id)
            .map(|&(_, accepted)| accepted)
    }

    pub fn missing_fill_references(&self) -> bool {
        !self.waiting.is_empty()
    }

    pub fn query_order_id(&self) -> Option<&str> {
        self.active
            .as_ref()
            .map(|active| active.order_id.as_str())
            .or_else(|| self.ids.iter().min().map(String::as_str))
    }
}

pub struct Orders {
    account: i32,
    pub chains: HashMap<String, Chain>,
    trade_ids: HashMap<String, (String, u64)>,
}

impl Orders {
    pub fn new(account: i32) -> Self {
        Self {
            account,
            chains: HashMap::new(),
            trade_ids: HashMap::new(),
        }
    }

    pub fn merge(
        &mut self,
        status: OrderStatus,
        subscription: bool,
        price_scale: impl Fn(u32) -> Option<PriceScale>,
    ) -> Result<Merge> {
        ensure!(
            status.account_id == self.account,
            "CQG order account mismatch"
        );
        ensure!(
            !status.chain_order_id.is_empty() && !status.order_id.is_empty(),
            "missing CQG order identity"
        );

        let chain_id = &status.chain_order_id;
        let chain = self.chains.entry(chain_id.clone()).or_default();
        let event_us = timestamp_us(&status.status_utc_timestamp)?;
        let last_transaction = status.transaction_statuses.iter().map(|t| t.trans_id).max();
        let revision = (last_transaction.unwrap_or(chain.revision.0), event_us);
        let fresh = revision >= chain.revision;
        let evidence = OrderEvidence {
            order_id: status.order_id.clone(),
            exec_order_id: status.exec_order_id,
            status: status.status,
            cumulative_fee: status
                .fill_commission
                .map(|fee| (fee.commission_currency, fee.commission)),
        };
        let previous = (
            chain.lifecycle,
            chain.filled,
            chain.remaining,
            chain.raw_status,
            chain.needs_query,
        );
        let mut merge = Merge {
            fills: Vec::new(),
            actions: Vec::new(),
            changed: false,
        };
        chain
            .ids
            .extend([status.order_id.clone(), chain_id.clone()]);
        if let Some(order) = &status.order {
            ensure!(
                order.account_id == self.account,
                "CQG order attributes account mismatch"
            );
            chain.clients.insert(order.cl_order_id.clone());
        }
        let mut ack_modify = None;
        let mut amended_parameters = None;
        let mut new_tx = false;
        let mut revised_fill = false;
        let mut terminal_tx = None;
        let mut txs = status.transaction_statuses;
        txs.sort_unstable_by_key(|tx| tx.trans_id);
        if fresh {
            chain.evidence = evidence.clone();
            chain.transaction_evidence =
                txs.last().map(|tx| TransactionEvidence::new(&evidence, tx));
        }
        for tx in txs {
            let code = TxCode::try_from(tx.status as i32).ok();
            if code == Some(TxCode::AckModify) {
                ack_modify = Some((tx.trans_id, tx.cl_order_id.clone()));
                if fresh && tx.trans_id >= chain.revision.0 {
                    amended_parameters = Some(tx.clone());
                }
            }
            chain.clients.insert(tx.cl_order_id.clone());
            if let Some(orig) = &tx.orig_cl_order_id {
                chain.clients.insert(orig.clone());
            }
            if matches!(code, Some(TxCode::AckCancel | TxCode::RejectCancel)) {
                let current = chain
                    .cancel_outcomes
                    .entry(tx.cl_order_id.clone())
                    .or_default();
                if tx.trans_id >= current.0 {
                    *current = (tx.trans_id, code == Some(TxCode::AckCancel));
                }
            }
            if !chain.seen.insert(tx.trans_id) {
                if let Some((order, waiting)) = chain.waiting.get_mut(&tx.trans_id) {
                    if waiting.status == tx.status {
                        if order.order_id == evidence.order_id {
                            order.exec_order_id = order
                                .exec_order_id
                                .take()
                                .or_else(|| evidence.exec_order_id.clone());
                        }
                        waiting.ref_trans_id = waiting.ref_trans_id.or(tx.ref_trans_id);
                        waiting.trade_match_id =
                            waiting.trade_match_id.take().or(tx.trade_match_id);
                        waiting.is_aggressive = waiting.is_aggressive.or(tx.is_aggressive);
                        waiting.open_close_effect =
                            waiting.open_close_effect.or(tx.open_close_effect);
                        if waiting.trades.is_empty() && !tx.trades.is_empty() {
                            waiting.trades = tx.trades;
                        }
                        if waiting.fill_qty.is_none() {
                            waiting.fill_qty = tx.fill_qty;
                        }
                        waiting.scaled_fill_price =
                            waiting.scaled_fill_price.or(tx.scaled_fill_price);
                        waiting.correct_fill_price =
                            waiting.correct_fill_price.or(tx.correct_fill_price);
                        if waiting.fill_commission.is_none() {
                            waiting.fill_commission = tx.fill_commission;
                        }
                    }
                }
                continue;
            }
            if matches!(
                code,
                Some(TxCode::InTransit | TxCode::AckPlace | TxCode::Rejected)
            ) && chain.original_cl_id.is_none()
            {
                chain.original_cl_id = Some(tx.cl_order_id.clone());
            }
            if fresh {
                chain.amendment = match code {
                    Some(TxCode::AckModify) => Some(true),
                    Some(TxCode::RejectModify) => Some(false),
                    _ => None,
                };
                terminal_tx = match code {
                    Some(TxCode::Rejected | TxCode::Expired) => Some(Lifecycle::Expired),
                    Some(TxCode::AckCancel) => Some(Lifecycle::Canceled),
                    _ => terminal_tx,
                };
                if let Some(pending) = action_state(code) {
                    chain.action_in_flight = pending;
                }
                chain.uncertain_tx = transaction_query(code) || !tx.strategy_leg_fills.is_empty();
                chain.transient_rejection =
                    matches!(code, Some(TxCode::RejectCancel | TxCode::RejectModify));
            }
            new_tx = true;
            if let Some(code) = code {
                merge.actions.push(Action {
                    code,
                    cl_order_id: tx.cl_order_id.clone(),
                    reject_code: tx.reject_code,
                });
            }
            chain.waiting.insert(tx.trans_id, (evidence.clone(), tx));
        }
        // A correction may arrive before its reference. Keep it pending until
        // the original transaction is received, even if the order is terminal.
        let mut waiting = BTreeMap::new();
        for (id, (order, mut tx)) in std::mem::take(&mut chain.waiting) {
            let code = TxCode::try_from(tx.status as i32).ok();
            let event_us = timestamp_us(&tx.trans_utc_timestamp)?;
            let evidence = TransactionEvidence::new(&order, &tx);
            let correction = matches!(
                code,
                Some(
                    TxCode::FillCorrect
                        | TxCode::FillCancel
                        | TxCode::FillBust
                        | TxCode::TradeBroken
                        | TxCode::TradeAmended
                )
            );
            if code == Some(TxCode::Fill) && tx.trades.is_empty() {
                waiting.insert(id, (order, tx));
                continue;
            }
            let mut referenced_trade_ids = Vec::new();
            if correction {
                let Some(ref_id) = tx.ref_trans_id else {
                    waiting.insert(id, (order, tx));
                    continue;
                };
                let Some(old_fills) = chain.fills.get(&ref_id) else {
                    waiting.insert(id, (order, tx));
                    continue;
                };
                if code == Some(TxCode::FillCorrect)
                    && tx.trades.is_empty()
                    && !(old_fills.len() == 1 && quantity(tx.fill_qty.as_ref())? == Some(0))
                {
                    if let Some(replacement) = fill_correction_trade(&tx, old_fills, &price_scale)?
                    {
                        tx.trades.push(replacement);
                    } else {
                        // Retain the original economics until a complete correction arrives.
                        waiting.insert(id, (order, tx));
                        continue;
                    }
                }
                let old_fills = chain
                    .fills
                    .remove(&ref_id)
                    .context("CQG correction lost reference")?;
                // The transaction fee is assignable to a reversal only when
                // the transaction names one original and supplies no replacement.
                let reversal_fee = tx
                    .fill_commission
                    .as_ref()
                    .filter(|_| tx.trades.is_empty() && old_fills.len() == 1)
                    .map(|fee| (fee.commission_currency.clone(), fee.commission));
                revised_fill = true;
                for fill in old_fills {
                    let ref_trade_id = fill.trade.trade_id.clone();
                    referenced_trade_ids.push(ref_trade_id.clone());
                    chain.filled = chain
                        .filled
                        .checked_sub(fill.qty)
                        .context("CQG fill underflow")?;
                    merge.fills.push(FillChange {
                        fill,
                        reversal: Some(id),
                        evidence: evidence.clone(),
                        commission: reversal_fee.clone(),
                        ref_trade_id: Some(ref_trade_id),
                        event_us,
                        cumulative: chain.filled,
                    });
                }
            }
            let commission = tx
                .fill_commission
                .filter(|_| tx.trades.len() == 1)
                .map(|fee| (fee.commission_currency, fee.commission));
            if matches!(
                code,
                Some(
                    TxCode::Fill
                        | TxCode::FillCorrect
                        | TxCode::Matched
                        | TxCode::TradeAmended
                        | TxCode::FillsAllocation
                )
            ) || (!correction && !tx.trades.is_empty())
            {
                let mut fills = Vec::new();
                for trade in tx.trades {
                    ensure!(
                        !trade.trade_id.is_empty() && trade.price_correct.is_finite(),
                        "invalid CQG trade"
                    );
                    if let Some((previous_chain, previous_tx)) = self.trade_ids.get(&trade.trade_id)
                    {
                        if correction
                            && previous_chain == chain_id
                            && Some(*previous_tx) == tx.ref_trans_id
                        {
                            // A replacement may reuse the trade ID it just reversed.
                        } else {
                            continue;
                        }
                    }
                    let qty = quantity(trade.qty.as_ref())?.context("CQG fill missing quantity")?;
                    ensure!(qty > 0, "zero CQG fill quantity");
                    let ref_trade_id = match referenced_trade_ids.as_slice() {
                        [only] => Some(only.clone()),
                        many => many.iter().find(|id| **id == trade.trade_id).cloned(),
                    };
                    self.trade_ids
                        .insert(trade.trade_id.clone(), (chain_id.clone(), id));
                    let fill = Fill {
                        qty,
                        maker: trade
                            .is_aggressive
                            .or(tx.is_aggressive)
                            .map(|aggressive| !aggressive),
                        trade,
                        trans_id: id,
                    };
                    chain.filled = chain.filled.checked_add(qty).context("CQG fill overflow")?;
                    merge.fills.push(FillChange {
                        fill: fill.clone(),
                        reversal: None,
                        evidence: evidence.clone(),
                        commission: commission.clone(),
                        ref_trade_id,
                        event_us,
                        cumulative: chain.filled,
                    });
                    fills.push(fill);
                }
                if !fills.is_empty() {
                    chain.fills.insert(id, fills);
                }
            }
        }
        chain.waiting = waiting;

        let code = OrderCode::try_from(status.status as i32).ok();
        if subscription && revision >= chain.active_revision {
            let accepted = match ack_modify {
                Some((tx, cl)) if tx >= chain.active_tx => {
                    chain.active_tx = tx;
                    Some(cl)
                }
                _ if chain.active.is_none()
                    && !matches!(
                        code,
                        Some(OrderCode::InTransit | OrderCode::InModify | OrderCode::InCancel)
                    ) =>
                {
                    status
                        .order
                        .as_ref()
                        .or_else(|| {
                            (chain.observed_order_id.as_deref() == Some(status.order_id.as_str()))
                                .then_some(chain.order.as_ref())
                                .flatten()
                        })
                        .map(|order| order.cl_order_id.clone())
                }
                _ => None,
            };
            if let Some(cl_order_id) = accepted {
                chain.active_revision = revision;
                let active = ActiveOrder {
                    order_id: status.order_id.clone(),
                    cl_order_id,
                };
                merge.changed |= chain.active.as_ref() != Some(&active);
                chain.active = Some(active);
            }
        }

        if fresh {
            chain.revision = revision;
            chain.raw_status = status.status;
            chain.event_us = event_us;
            chain.uncertain_order = order_query(code);
            chain.remaining = quantity(status.remaining_qty.as_ref())?;
            chain.expected_filled = quantity(status.fill_qty.as_ref())?;
            let pending_modify = matches!(code, Some(OrderCode::InModify))
                || merge
                    .actions
                    .last()
                    .is_some_and(|a| a.code == TxCode::RejectModify);
            if let Some(order) = status.order {
                if chain.original_cl_id.is_none()
                    && status.order_id == *chain_id
                    && !matches!(
                        code,
                        Some(OrderCode::InModify | OrderCode::InCancel | OrderCode::Cancelled)
                    )
                {
                    chain.original_cl_id = Some(order.cl_order_id.clone());
                }
                if !pending_modify || chain.order.is_none() {
                    chain.observed_order_id = Some(status.order_id.clone());
                    if chain.order.as_ref() != Some(&order) {
                        chain.order = Some(order);
                        merge.changed = true;
                    }
                }
            }
            if let (Some(tx), Some(order)) = (amended_parameters, chain.order.as_mut()) {
                chain.observed_order_id = Some(status.order_id.clone());
                order.cl_order_id = tx.cl_order_id;
                if tx.order_qty.is_some() {
                    order.qty = tx.order_qty;
                }
                order.scaled_limit_price = tx.scaled_limit_price.or(order.scaled_limit_price);
                order.scaled_stop_price = tx.scaled_stop_price.or(order.scaled_stop_price);
                order.duration = tx.duration.unwrap_or(order.duration);
                order.order_type = tx.order_type.unwrap_or(order.order_type);
                if !tx.exec_instructions.is_empty() {
                    order.exec_instructions = tx.exec_instructions;
                }
                merge.changed = true;
            }
            let working = if chain.filled > 0 {
                Lifecycle::Partial
            } else {
                Lifecycle::New
            };
            // fill_cnt is a count of events, including corrections and busts.
            let complete = chain.expected_filled == Some(chain.filled) && chain.waiting.is_empty();
            if revised_fill || !chain.lifecycle.is_some_and(Lifecycle::terminal) {
                chain.lifecycle = project(code, working, complete && chain.remaining == Some(0))
                    .or(terminal_tx)
                    .or(chain.lifecycle);
            }
            if matches!(code, Some(OrderCode::InCancel | OrderCode::InModify)) {
                chain.action_in_flight = true;
            } else if code == Some(OrderCode::Working)
                || chain.lifecycle.is_some_and(Lifecycle::terminal)
            {
                chain.action_in_flight = false;
            }
        } else if revised_fill {
            let native = OrderCode::try_from(chain.raw_status as i32).ok();
            let working = if chain.filled > 0 {
                Lifecycle::Partial
            } else {
                Lifecycle::New
            };
            chain.lifecycle = project(native, working, false).or(chain.lifecycle);
        } else if chain.filled > 0 && chain.lifecycle == Some(Lifecycle::New) {
            chain.lifecycle = Some(Lifecycle::Partial);
        }

        if !subscription
            && fresh
            && matches!(
                code,
                Some(
                    OrderCode::Working
                        | OrderCode::Cancelled
                        | OrderCode::Filled
                        | OrderCode::Expired
                )
            )
            && chain.transient_rejection
        {
            chain.uncertain_tx = false;
        }
        chain.needs_query = chain.uncertain_order
            || chain.uncertain_tx
            || !chain.waiting.is_empty()
            || chain.expected_filled.unwrap_or(0) != chain.filled
            || (chain.raw_status == OrderCode::Matched as u32
                && chain.lifecycle != Some(Lifecycle::Filled));
        merge.changed |= new_tx
            || previous
                != (
                    chain.lifecycle,
                    chain.filled,
                    chain.remaining,
                    chain.raw_status,
                    chain.needs_query,
                );
        Ok(merge)
    }
}

fn fill_correction_trade(
    tx: &TransactionStatus,
    old: &[Fill],
    price_scale: &impl Fn(u32) -> Option<PriceScale>,
) -> Result<Option<Trade>> {
    let [original] = old else { return Ok(None) };
    let Some(qty) = quantity(tx.fill_qty.as_ref())? else {
        return Ok(None);
    };
    if qty == 0 {
        return Ok(None);
    }
    let mut trade = original.trade.clone();
    trade.is_aggressive = None;
    trade.leg_execution_id = None;
    trade.trade_match_id = None;
    trade.open_close_effect = None;
    trade.qty.clone_from(&tx.fill_qty);
    trade.trade_utc_timestamp = tx.trans_utc_timestamp;
    if let Some(scaled) = tx.scaled_fill_price {
        if scaled != trade.scaled_price && tx.correct_fill_price.is_none() {
            let Some(scale) = price_scale(trade.contract_id) else {
                return Ok(None);
            };
            let (num, den) = scale.scaled_to_correct(scaled)?.ratio();
            trade.price_correct = num as f64 / den as f64;
        }
        trade.scaled_price = scaled;
    }
    if let Some(price) = tx.correct_fill_price {
        trade.price_correct = price;
    }
    Ok(Some(trade))
}

pub fn quantity(value: Option<&crate::proto::cqg::Decimal>) -> Result<Option<u64>> {
    DecimalValue::from_optional(value)
        .map(DecimalValue::to_contract_count)
        .transpose()
}

fn project(code: Option<OrderCode>, working: Lifecycle, fully_matched: bool) -> Option<Lifecycle> {
    use Lifecycle::*;
    match code? {
        OrderCode::InTransit => Some(New),
        OrderCode::Working => Some(working),
        OrderCode::PartiallyMatched => (working == Partial).then_some(Partial),
        OrderCode::Rejected | OrderCode::Expired | OrderCode::ApproveRejected => Some(Expired),
        OrderCode::Cancelled => Some(Canceled),
        OrderCode::Filled => Some(Filled),
        OrderCode::Matched if fully_matched => Some(Filled),
        OrderCode::Matched => (working == Partial).then_some(Partial),
        OrderCode::InCancel
        | OrderCode::InModify
        | OrderCode::Suspended
        | OrderCode::Disconnected
        | OrderCode::Activeat
        | OrderCode::ApproveRequired
        | OrderCode::ApprovedByExchange
        | OrderCode::TradeBroken
        | OrderCode::Managed => None,
    }
}

fn order_query(code: Option<OrderCode>) -> bool {
    matches!(
        code,
        None | Some(
            OrderCode::Suspended
                | OrderCode::Disconnected
                | OrderCode::Activeat
                | OrderCode::TradeBroken
                | OrderCode::Managed
        )
    )
}

fn action_state(code: Option<TxCode>) -> Option<bool> {
    match code? {
        TxCode::InCancel | TxCode::InModify => Some(true),
        TxCode::Rejected
        | TxCode::AckPlace
        | TxCode::Expired
        | TxCode::AckCancel
        | TxCode::RejectCancel
        | TxCode::AckModify
        | TxCode::RejectModify => Some(false),
        _ => None,
    }
}

fn transaction_query(code: Option<TxCode>) -> bool {
    match code {
        None
        | Some(
            TxCode::RejectCancel
            | TxCode::RejectModify
            | TxCode::Suspend
            | TxCode::Activeat
            | TxCode::Disconnect
            | TxCode::SyntheticActivated
            | TxCode::SyntheticFailed
            | TxCode::SyntheticOverfill
            | TxCode::SyntheticHang
            | TxCode::TradeBroken
            | TxCode::TradeAmended
            | TxCode::FillsAllocation
            | TxCode::AccessRemoved
            | TxCode::AccessRestored,
        ) => true,
        Some(
            TxCode::InTransit
            | TxCode::Rejected
            | TxCode::AckPlace
            | TxCode::Expired
            | TxCode::InCancel
            | TxCode::AckCancel
            | TxCode::InModify
            | TxCode::AckModify
            | TxCode::Fill
            | TxCode::FillCorrect
            | TxCode::FillCancel
            | TxCode::FillBust
            | TxCode::Update
            | TxCode::Approving
            | TxCode::ApproveRequested
            | TxCode::ApprovedByExchange
            | TxCode::RejectedByUser
            | TxCode::Matched,
        ) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_order_and_transaction_codes_are_mapped() {
        use Lifecycle::*;
        let order_states = [
            Some(New),
            Some(Expired),
            Some(Partial),
            Some(Expired),
            None,
            None,
            Some(Canceled),
            Some(Filled),
            None,
            None,
            None,
            None,
            None,
            Some(Expired),
            Some(Filled),
            Some(Partial),
            None,
            None,
        ];
        let order_queries = [9, 10, 11, 17, 18];
        for (index, expected) in order_states.into_iter().enumerate() {
            let value = index as i32 + 1;
            let code = OrderCode::try_from(value).ok();
            assert!(code.is_some(), "order code {value}");
            assert_eq!(project(code, Partial, true), expected, "order code {value}");
            assert_eq!(
                order_query(code),
                order_queries.contains(&value),
                "order code {value}"
            );
        }
        let query_codes = [7, 10, 12, 16, 17, 18, 20, 21, 22, 28, 29, 30, 31, 32];
        for value in 1..=32 {
            let code = TxCode::try_from(value).ok();
            assert!(code.is_some(), "transaction code {value}");
            let expected_action = match value {
                5 | 8 => Some(true),
                2 | 3 | 4 | 6 | 7 | 9 | 10 => Some(false),
                _ => None,
            };
            assert_eq!(
                action_state(code),
                expected_action,
                "transaction code {value}"
            );
            assert_eq!(
                transaction_query(code),
                query_codes.contains(&value),
                "transaction code {value}"
            );
        }
        assert!(order_query(None));
        assert!(transaction_query(None));
    }

    #[test]
    fn bust_waits_for_out_of_order_reference_and_keeps_terminal_rules() {
        let mut orders = Orders::new(1);
        let status = |code: OrderCode, transactions: Vec<TransactionStatus>| OrderStatus {
            status: code as u32,
            account_id: 1,
            order_id: "chain".into(),
            chain_order_id: "chain".into(),
            exec_order_id: Some(format!("exec-{}", code as u32)),
            transaction_statuses: transactions,
            ..Default::default()
        };
        let trans = |code: TxCode, trans_id| TransactionStatus {
            status: code as u32,
            trans_id,
            ..Default::default()
        };
        let bust = TransactionStatus {
            ref_trans_id: Some(1),
            cl_order_id: "bust-cl".into(),
            fill_commission: Some(crate::proto::order_2::Commission {
                commission_currency: "USD".into(),
                commission: -0.25,
            }),
            ..trans(TxCode::FillCancel, 2)
        };
        let out = orders
            .merge(status(OrderCode::Working, vec![bust]), true, |_| None)
            .unwrap();
        assert!(out.fills.is_empty());
        assert!(orders.chains["chain"].needs_query);
        let fill = TransactionStatus {
            trades: vec![Trade {
                trade_id: "fill".into(),
                price_correct: 9.0,
                qty: Some(
                    DecimalValue {
                        significand: 1,
                        exponent: 0,
                    }
                    .to_proto(),
                ),
                ..Default::default()
            }],
            ..trans(TxCode::Fill, 1)
        };
        let out = orders
            .merge(status(OrderCode::Filled, vec![fill]), true, |_| None)
            .unwrap();
        assert_eq!(out.fills.len(), 2);
        assert_eq!(out.fills[0].reversal, None);
        assert_eq!(out.fills[1].reversal, Some(2));
        assert_eq!(out.fills[1].evidence.cl_order_id, "bust-cl");
        assert_eq!(
            out.fills[1].evidence.order.status,
            OrderCode::Working as u32
        );
        assert_eq!(
            out.fills[1].evidence.order.exec_order_id,
            Some(format!("exec-{}", OrderCode::Working as u32))
        );
        assert_eq!(out.fills[1].ref_trade_id.as_deref(), Some("fill"));
        assert_eq!(out.fills[1].commission, Some(("USD".into(), -0.25)));
        assert_eq!(orders.chains["chain"].lifecycle, Some(Lifecycle::New));
        assert_eq!(orders.chains["chain"].filled, 0);
        assert!(!orders.chains["chain"].needs_query);
    }

    #[test]
    fn replacement_keeps_exact_quantity_and_reference_with_unknown_liquidity() {
        let mut orders = Orders::new(1);
        let status = |tx| OrderStatus {
            status: OrderCode::Working as u32,
            account_id: 1,
            order_id: "order".into(),
            chain_order_id: "chain".into(),
            transaction_statuses: vec![tx],
            ..Default::default()
        };
        let qty = |significand, exponent| {
            Some(
                DecimalValue {
                    significand,
                    exponent,
                }
                .to_proto(),
            )
        };
        let scale = |_: u32| Some(PriceScale::new(0.01).unwrap());
        let fill = TransactionStatus {
            status: TxCode::Fill as u32,
            trans_id: 1,
            trades: vec![Trade {
                trade_id: "original".into(),
                price_correct: -1.0,
                scaled_price: -100,
                qty: qty(1, 0),
                is_aggressive: Some(false),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            orders.merge(status(fill), true, scale).unwrap().fills[0]
                .fill
                .maker,
            Some(true)
        );
        let correction = TransactionStatus {
            status: TxCode::FillCorrect as u32,
            trans_id: 2,
            ref_trans_id: Some(1),
            fill_qty: qty(200, -2),
            scaled_fill_price: Some(-25),
            ..Default::default()
        };
        let merged = orders.merge(status(correction), true, scale).unwrap();
        let [reversal, replacement] = merged.fills.as_slice() else {
            panic!("expected reversal followed by replacement");
        };
        assert_eq!(reversal.reversal, Some(2));
        assert_eq!(replacement.reversal, None);
        assert_eq!(replacement.evidence.ref_trans_id, Some(1));
        assert_eq!(replacement.ref_trade_id.as_deref(), Some("original"));
        assert_eq!(
            DecimalValue::from_optional(replacement.fill.trade.qty.as_ref()),
            Some(DecimalValue {
                significand: 200,
                exponent: -2
            })
        );
        assert_eq!(replacement.fill.trade.scaled_price, -25);
        assert_eq!(replacement.fill.trade.price_correct, -0.25);
        assert_eq!(replacement.fill.maker, None);
    }
}
