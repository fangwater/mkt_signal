//! Publish the CQG adapter's checked projections through the shared market-data IPC contracts.

use crate::{
    depth_pub::{depth_msg::DepthMsg, publisher::DepthMsgPublisher},
    spread_pbs::publisher::{
        PayloadLevel, SpreadIncrementalPublisher, SpreadPbsPublisherPool, SpreadPublisher,
        SpreadTradePublisher, DEFAULT_DAT_SERVICE_ROOT, DEFAULT_SPREAD_SERVICE_ROOT,
        INCREMENTAL_PAYLOAD_BYTES,
    },
};
use anyhow::{ensure, Context, Result};
use cqg::{
    contract::ContractKey,
    market_data::{BookUpdate, FeedStatus, Level, Reason, SubscriptionSpec, Update},
};
use iceoryx2::{port::publisher::Publisher, prelude::*, service::ipc};
use mkt_parsers::msg::{
    cqg_market_data_msg::{
        self as control, cqg_bbo_digest, CqgMarketDataMsg, CqgStreamSequences,
        CQG_MD_CONTROL_BYTES, CQG_MD_SYMBOL_BYTES,
    },
    mkt_msg::{AskBidSpreadMsg, TradeMsg},
};
use std::collections::{HashMap, HashSet};
use symbol_utils::TradingVenue;

pub struct CqgPublisher {
    epoch: u64,
    venues: HashMap<TradingVenue, Venue>,
    contracts: HashMap<ContractKey, Published>,
}

struct Venue {
    control: Publisher<ipc::Service, [u8; CQG_MD_CONTROL_BYTES], ()>,
    bbo: SpreadPublisher,
    trades: SpreadTradePublisher,
    incremental: SpreadIncrementalPublisher,
    depth25: DepthMsgPublisher,
}

#[derive(Default)]
struct Published {
    generation: Option<u64>,
    seq: CqgStreamSequences,
    bbo_digest: [u8; 16],
}

/// Default roots are the existing public services. Tests inject names and a separate IPC root.
struct Roots<'a> {
    spread: &'a str,
    data: &'a str,
    depth: &'a str,
}

impl CqgPublisher {
    pub fn new(specs: &[SubscriptionSpec]) -> Result<Self> {
        Self::with_roots(
            specs,
            Roots {
                spread: DEFAULT_SPREAD_SERVICE_ROOT,
                data: DEFAULT_DAT_SERVICE_ROOT,
                depth: "depth_pubs",
            },
            SpreadPbsPublisherPool::default(),
            None,
        )
    }

    fn with_roots(
        specs: &[SubscriptionSpec],
        roots: Roots<'_>,
        pool: SpreadPbsPublisherPool,
        config: Option<&iceoryx2::config::Config>,
    ) -> Result<Self> {
        let mut contracts = HashMap::new();
        let mut listings = HashSet::new();
        for spec in specs {
            ensure!(
                spec.key.symbol().len() <= CQG_MD_SYMBOL_BYTES,
                "CQG contract {} exceeds the IPC symbol limit",
                spec.key
            );
            ensure!(
                contracts
                    .insert(spec.key.clone(), Published::default())
                    .is_none(),
                "duplicate CQG contract {}",
                spec.key
            );
            listings.insert(spec.key.venue());
        }
        ensure!(!listings.is_empty(), "no CQG publishers configured");
        let mut venues = HashMap::new();
        for venue in listings {
            let slug = venue.market_data_pub_slug();
            let name = format!("{}/{slug}/cqg_market_state", roots.data);
            let mut builder = NodeBuilder::new().name(&NodeName::new(&format!("cqg_md_{slug}"))?);
            if let Some(config) = config {
                builder = builder.config(config);
            }
            let node = builder.create::<ipc::Service>()?;
            let control = node
                .service_builder(&ServiceName::new(&name)?)
                .publish_subscribe::<[u8; CQG_MD_CONTROL_BYTES]>()
                .max_publishers(1)
                .max_subscribers(10)
                .subscriber_max_buffer_size(1024)
                .history_size(512)
                .open_or_create()?
                .publisher_builder()
                .create()?;
            venues.insert(
                venue,
                Venue {
                    control,
                    bbo: pool.bbo_for(slug, roots.spread)?,
                    trades: pool.trade_for(slug, roots.data)?,
                    incremental: pool.incremental_for(slug, roots.data)?,
                    depth25: DepthMsgPublisher::with_root(slug, roots.depth, config)?,
                },
            );
        }
        Ok(Self {
            epoch: uuid::Uuid::new_v4().as_u64_pair().1,
            venues,
            contracts,
        })
    }

    pub fn publish(&mut self, update: Update<'_>) -> Result<()> {
        let published = self
            .contracts
            .get_mut(update.key)
            .context("unconfigured CQG publication key")?;
        let venue = self
            .venues
            .get_mut(&update.key.venue())
            .context("unconfigured CQG publication venue")?;
        let symbol = update.key.symbol();
        let status = update.status;
        let has_data = update.bbo.is_some() || update.book.is_some() || !update.trades.is_empty();
        if published.generation != Some(status.generation) {
            published.bbo_digest = [0; 16];
            if has_data {
                venue.publish_control(symbol, self.epoch, status, published, true)?;
            }
            published.generation = Some(status.generation);
        }
        if let Some(bbo) = update.bbo {
            let bytes = AskBidSpreadMsg::create(
                symbol.into(),
                bbo.source_us.unwrap_or(0),
                bbo.bid.price,
                bbo.bid.amount,
                bbo.ask.price,
                bbo.ask.amount,
            )
            .to_bytes();
            venue.bbo.publish(&bytes)?;
            published.bbo_digest = cqg_bbo_digest(&bytes);
            published.seq.bbo += 1;
        }
        if let Some(book) = update.book {
            let seq = published.seq.incremental + 1;
            venue.publish_book(symbol, seq.try_into()?, book)?;
            published.seq.incremental = seq;
            published.seq.depth25 += 1;
        }
        for trade in update.trades {
            let seq = published.seq.trade + 1;
            let mut msg = TradeMsg::create(
                symbol.into(),
                seq.try_into()?,
                trade.source_us,
                trade.side,
                trade.level.price,
                trade.level.amount,
            );
            msg.padding[0] = u8::from(trade.native_match_id);
            venue.trades.publish(&msg.to_bytes())?;
            published.seq.trade = seq;
        }
        venue.publish_control(symbol, self.epoch, status, published, false)
    }
}

impl Venue {
    fn publish_book(&mut self, symbol: &str, seq: i64, book: BookUpdate) -> Result<()> {
        let capacity = (INCREMENTAL_PAYLOAD_BYTES - 48 - symbol.len()) / 16;
        let bids = &book.changes.bids;
        let asks = &book.changes.asks;
        let total = (bids.len() + asks.len()).div_ceil(capacity).max(1);
        ensure!(
            total <= 256,
            "CQG book for {symbol} exceeds the incremental chunk index range"
        );
        let mut bid_start = 0;
        let mut ask_start = 0;
        let time = book.source_us.unwrap_or(0);
        for index in 0..total {
            let bid_count = (bids.len() - bid_start).min(capacity);
            let ask_count = (asks.len() - ask_start).min(capacity - bid_count);
            self.incremental.publish_chunk_from_levels(
                symbol,
                seq,
                seq,
                time,
                book.snapshot,
                bids,
                bid_start,
                bid_count,
                asks,
                ask_start,
                ask_count,
                index,
                total,
            )?;
            bid_start += bid_count;
            ask_start += ask_count;
        }
        let snapshot = DepthMsg::depth25(
            symbol.into(),
            time,
            book.top25
                .bids
                .into_iter()
                .map(|level| (level.price, level.amount))
                .collect(),
            book.top25
                .asks
                .into_iter()
                .map(|level| (level.price, level.amount))
                .collect(),
        );
        ensure!(
            self.depth25.publish_depth25(&snapshot),
            "CQG depth25 publish failed for {symbol}"
        );
        Ok(())
    }

    fn publish_control(
        &self,
        symbol: &str,
        epoch: u64,
        status: FeedStatus,
        published: &mut Published,
        barrier: bool,
    ) -> Result<()> {
        let mut flags = 0;
        for (present, bit) in [
            (status.bbo_valid, control::BBO_VALID),
            (status.dom_valid, control::DOM_VALID),
            (status.implied_valid, control::IMPLIED_VALID),
            (status.trades_ready, control::TRADES_READY),
            (status.bbo_continuous, control::BBO_CONTINUOUS),
            (status.dom_continuous, control::DOM_CONTINUOUS),
            (status.trade_gap, control::TRADE_GAP),
            (status.downgraded, control::DOWNGRADED),
            (status.reason == Reason::Delayed, control::DELAYED),
        ] {
            if present {
                flags |= bit;
            }
        }
        let mut actions_known = 0;
        let mut actions_allowed = 0;
        if let Some(actions) = status
            .trading
            .filter(|_| !barrier && status.reason != Reason::Delayed)
        {
            for (value, bit) in [
                (actions.place, control::PLACE),
                (actions.cancel, control::CANCEL),
                (actions.modify, control::MODIFY),
                (actions.matching, control::MATCHING),
            ] {
                if let Some(allowed) = value {
                    actions_known |= bit;
                    if allowed {
                        actions_allowed |= bit;
                    }
                }
            }
        }
        let seq = CqgStreamSequences {
            control: published.seq.control + 1,
            ..published.seq
        };
        let msg = CqgMarketDataMsg {
            symbol,
            reason: if barrier {
                Reason::AwaitingSnapshot as u8
            } else {
                status.reason as u8
            },
            flags: if barrier {
                flags & !control::DATA_FLAGS
            } else {
                flags
            },
            actions_known,
            actions_allowed,
            subscription_level: status.subscription_level,
            dom_type: status.dom_type,
            collapsing_level: status.collapsing_level,
            exchange_state: status
                .trading
                .filter(|_| !barrier)
                .and_then(|state| state.exchange_state),
            epoch,
            generation: status.generation,
            rules_generation: status.rules_generation,
            seq,
            last_source_us: status.last_source_us,
            liveness_us: status.liveness_us,
            bbo_receive_us: status.bbo_receive_us,
            dom_receive_us: status.dom_receive_us,
            trade_gap_from_us: status.trade_gap_from_us,
            bbo_digest: published.bbo_digest,
            price_scale_bits: status
                .price_scale
                .map(|scale| scale.correct_price_scale().map(f64::to_bits))
                .transpose()?,
        };
        self.control
            .loan_uninit()?
            .write_payload(msg.to_bytes()?)
            .send()?;
        published.seq.control = seq.control;
        Ok(())
    }
}

impl PayloadLevel for Level {
    fn price(&self) -> f64 {
        self.price
    }

    fn amount(&self) -> f64 {
        self.amount
    }
}

#[cfg(test)]
mod tests;
