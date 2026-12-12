//! One physical order, one immutable lot partition. Each fill carries an explicit
//! increment for every owner. Never look up targets when replaying a fill.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const PREFIX: &[u8] = b"paced_exec:";
// Leave room for the fixed header, normalized contract name and BBO in 4096-byte IPC.
pub const MAX_KEY: usize = 3584;

/// Original BatchExec key, target generation (us), authorized lots, event lots.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Leg(pub String, pub i64, pub i64, pub i64);

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Partition(pub Vec<Leg>);

impl Partition {
    pub fn total(&self) -> i64 {
        self.0.iter().map(|l| l.2).sum()
    }

    pub fn validate(&self) -> Result<()> {
        let mut keys = BTreeSet::new();
        let mut total = 0_i128;
        ensure!(self.0.len() >= 2, "expected a shared order");
        for Leg(key, generation, lots, filled) in &self.0 {
            let name = key
                .strip_prefix("batch_exec:")
                .context("invalid paced owner")?;
            ensure!(
                !name.eq_ignore_ascii_case("SYSTEM_POSITION_CLOSE")
                    && name
                        .as_bytes()
                        .first()
                        .is_some_and(u8::is_ascii_alphanumeric)
                    && name.len() <= 256
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
                    && keys.insert(key),
                "invalid or duplicate paced owner"
            );
            ensure!(
                *generation > 0 && *lots > 0 && (0..=*lots).contains(filled),
                "invalid paced leg"
            );
            total += i128::from(*lots);
        }
        ensure!(total <= 1_i128 << 52, "paced lot overflow");
        Ok(())
    }

    pub fn parse(key: &[u8]) -> Result<Self> {
        ensure!(key.len() <= MAX_KEY, "oversized paced partition");
        let mut plan: Self =
            serde_json::from_slice(key.strip_prefix(PREFIX).context("missing paced prefix")?)?;
        plan.validate()?;
        for leg in &mut plan.0 {
            leg.3 = 0;
        }
        Ok(plan)
    }

    pub fn key(&self) -> Result<Vec<u8>> {
        let mut key = PREFIX.to_vec();
        serde_json::to_writer(&mut key, self)?;
        ensure!(key.len() <= MAX_KEY, "oversized paced partition");
        Ok(key)
    }

    pub fn lots(&self, quantity: f64, order_qty: f64) -> Result<i64> {
        let raw = quantity / order_qty * self.total() as f64;
        ensure!(
            raw.is_finite()
                && order_qty.is_finite()
                && order_qty > 0.
                && quantity >= 0.
                && raw.round() <= self.total() as f64
                && (raw - raw.round()).abs() <= 1e-6_f64.max(8. * f64::EPSILON * raw).min(0.25),
            "paced quantity not on frozen lot grid"
        );
        Ok(raw.round() as i64)
    }

    /// Balanced binary splits have monotone cumulative allocations (unlike
    /// largest-remainder rounding), conserve every lot and take O(owners), not O(lots).
    pub fn cumulative(&self, lots: i64) -> Vec<i64> {
        fn divide(legs: &[Leg], prefix: &[i64], out: &mut [i64], lots: i64) {
            if legs.len() == 1 {
                out[0] = lots;
                return;
            }
            let mid = legs.len() / 2;
            let total = i128::from(prefix[legs.len()] - prefix[0]);
            let left = ((i128::from(lots) * i128::from(prefix[mid] - prefix[0]) + total / 2)
                / total) as i64;
            divide(&legs[..mid], prefix, &mut out[..mid], left);
            divide(&legs[mid..], &prefix[mid..], &mut out[mid..], lots - left);
        }
        let mut prefix = vec![0];
        for leg in &self.0 {
            prefix.push(prefix.last().unwrap() + leg.2);
        }
        let mut out = vec![0; self.0.len()];
        divide(&self.0, &prefix, &mut out, lots);
        out
    }

    pub fn fill_key(&self, previous: i64, next: i64) -> Result<Vec<u8>> {
        ensure!(
            0 <= previous && previous <= next && next <= self.total(),
            "invalid paced progress"
        );
        let mut event = self.clone();
        for ((leg, before), after) in event
            .0
            .iter_mut()
            .zip(self.cumulative(previous))
            .zip(self.cumulative(next))
        {
            leg.3 = after - before;
        }
        event.key()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn monotone_for_every_partial_and_irregular_partition() {
        for weights in [
            vec![20, 10],
            vec![3, 11, 2, 5, 7, 1],
            vec![1500, 1500, 900, 500, 500, 200],
        ] {
            let plan = Partition(
                weights
                    .iter()
                    .enumerate()
                    .map(|(i, &w)| Leg(format!("batch_exec:s{i}"), 123, w, 0))
                    .collect(),
            );
            let mut prev = plan.cumulative(0);
            for q in 1..=plan.total() {
                let next = plan.cumulative(q);
                assert_eq!(next.iter().sum::<i64>(), q);
                assert!(next.iter().zip(&prev).all(|(n, p)| n >= p));
                prev = next;
            }
            assert_eq!(prev, weights);
            assert_eq!(
                Partition::parse(&plan.fill_key(0, 1).unwrap()).unwrap(),
                plan
            );
        }
    }
}
