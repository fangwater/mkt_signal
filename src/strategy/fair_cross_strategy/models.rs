//! 执行层绑定。拒绝候选发生在预留之前，未发出的候选没有 from_key。
use super::*;
use fair_cross::execution_models::{Advice, Context, Model, Profile, WAIT_US};
use fair_cross::spread::{Calendar, PairCosts, Schedule};

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Recommendation {
    pub time_us: i64,
    pub asset: usize,
    pub side: i8,
    pub review: bool,
    pub score: Score,
}
#[derive(Clone, Copy, Default, Debug, Serialize)]
pub struct ModelStats {
    pub build: u64,
    pub review: u64,
    pub unwind: u64,
    pub missing: u64,
    pub transmission_ready: u64,
    pub gmm_supported: u64,
    pub holding_ready: u64,
    pub adverse_touch: u64,
    pub poor_coverage: u64,
    pub defer_unwind: u64,
    pub vetoed: u64,
    pub spread_known: u64,
    pub spread_preferred: u64,
    pub priority_changes: u64,
    pub round_trip_checked: u64,
    pub round_trip_extra: u64,
    pub round_trip_passed: u64,
    pub last_recommendation: Option<Recommendation>,
}
pub(super) struct Models {
    pub tables: Option<Tables>,
    pub actions: ActionStats,
    pub venues: [Model; 2],
    pub apply: bool,
    pub stats: [ModelStats; 2],
    pub calendar: Option<Calendar>,
    pub costs: Vec<PairCosts>,
    pub centers: Vec<[fair_cross::spread::Center; 2]>,
    pub discovery: Vec<[Option<fair_cross::discovery::Signal>; 2]>,
}
impl FairPortfolio {
    /// 只允许在首次注册策略前加载。热路径不读文件，不解析 JSON。
    pub fn configure_execution(&self, profile: Profile, apply: bool) -> Result<()> {
        let mut x = self.0.borrow_mut();
        ensure!(
            x.models.is_none() && x.owners.iter().all(Option::is_none) && x.seq == 0,
            "execution profile already bound"
        );
        let start = (0..x.owners.len())
            .filter_map(|i| x.book.spec(i).map(|a| a.valid_from_us))
            .min()
            .ok_or_else(|| anyhow::anyhow!("empty plan"))?;
        x.models = Some(Box::new(Models {
            venues: profile.prepare(start)?,
            tables: None,
            actions: Default::default(),
            apply,
            calendar: None,
            costs: vec![PairCosts::default(); x.owners.len()],
            centers: vec![Default::default(); x.owners.len()],
            discovery: vec![[None; 2]; x.owners.len()],
            stats: Default::default(),
        }));
        Ok(())
    }
    pub fn configure_spread(&self, schedule: Schedule) -> Result<()> {
        let mut x = self.0.borrow_mut();
        ensure!(
            x.seq == 0
                && x.owners.iter().all(Option::is_none)
                && x.models.as_ref().is_some_and(|m| m.calendar.is_none()),
            "invalid spread binding"
        );
        let specs: Vec<_> = (0..x.owners.len())
            .map(|i| x.book.spec(i).expect("registered asset"))
            .collect();
        let start = specs
            .iter()
            .map(|s| s.valid_from_us)
            .min()
            .ok_or_else(|| anyhow::anyhow!("empty plan"))?;
        let symbols: Vec<_> = specs.iter().map(|s| s.symbol.as_str()).collect();
        let calendar = schedule.prepare(&symbols, start)?;
        x.models.as_mut().expect("models configured").calendar = Some(calendar);
        Ok(())
    }
    pub fn execution_stats(&self) -> Option<[ModelStats; 2]> {
        self.0.borrow().models.as_ref().map(|m| m.stats)
    }
}

impl Shared {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execution_score(
        &mut self,
        asset: usize,
        v: usize,
        side: i8,
        lots: u32,
        quotes: [Option<Quote>; 3],
        state: State,
        test: Test,
        pair: PairDecision,
        review: bool,
    ) -> Option<Score> {
        let m = self.models.as_mut()?;
        let model = m.venues.get(v)?;
        if lots == 0 || !matches!(pair.action, PairAction::Build | PairAction::Unwind) {
            return None;
        }
        let sat = quotes[v]?.top;
        let bn = quotes[BINANCE]?;
        let spec = self.book.spec(asset)?;
        let end = self.now.saturating_add(WAIT_US);
        let due = |i: usize| match spec.contracts[i].funding {
            None => None,
            Some(f) if f.next_us <= self.now => None,
            Some(f) if f.next_us <= end => Some(f.rate_bp),
            _ => Some(0.),
        };
        let funding_bp = due(v)
            .zip(due(BINANCE))
            .map(|(f, b)| f64::from(side) * (f * sat.mid() / bn.top.mid() - b));
        let unwind = pair.action == PairAction::Unwind;
        let may_defer = unwind
            && !review
            && !self.stopped
            && !self.broken
            && self.unresolved == 0
            && !pair.open_lock.blocked()
            && !self.book.hedge_risk_breached()
            && pair.positions.iter().sum::<i64>() == 0
            && pair.utilization < 1.
            && self.trial.is_none_or(|t| t.until_us > end)
            && spec.valid_until_us > end;
        let input = Context {
            now_us: self.now,
            side,
            sat,
            bn: bn.top,
            qty: f64::from(lots) * spec.base_atoms_per_lot as f64 / ATOMS as f64,
            binance_bp: 1e4 * (bn.buy / bn.top.mid() - 1.),
            test,
            taker_bp: spec.contracts[v].taker_fee_bp,
            funding_bp,
            unwind,
            may_defer,
        };
        let stats = &mut m.stats[v];
        let Some(mut score) = model.score(state, input) else {
            stats.missing += 1;
            return None;
        };
        if review {
            stats.review += 1;
        } else if unwind {
            stats.unwind += 1;
        } else {
            stats.build += 1;
        }
        stats.transmission_ready += u64::from(score.transmission.is_some());
        stats.gmm_supported +=
            u64::from(score.protection.is_some_and(|p| p.optimistic_bp.is_some()));
        stats.holding_ready += u64::from(score.waiting.is_some_and(|w| w.value_bp.is_some()));
        match score.advice {
            Advice::Pass => return Some(score),
            Advice::AdverseTouch => stats.adverse_touch += 1,
            Advice::PoorCoverage => stats.poor_coverage += 1,
            Advice::DeferUnwind => stats.defer_unwind += 1,
        }
        score.applied = m.apply;
        stats.vetoed += u64::from(m.apply);
        stats.last_recommendation = Some(Recommendation {
            time_us: self.now,
            asset,
            side,
            review,
            score,
        });
        Some(score)
    }
}
