//! Allocation-free latency histograms: 32 linear buckets per power of two (<= 3.2% error).

const SUB: u32 = 5;
const BUCKETS: usize = 40 << SUB;

pub struct Hist {
    counts: Box<[u32; BUCKETS]>,
    n: u64,
    sum: i128,
    negative: u64,
    max: i64,
}

impl Default for Hist {
    fn default() -> Self {
        Self {
            counts: Box::new([0; BUCKETS]),
            n: 0,
            sum: 0,
            negative: 0,
            max: i64::MIN,
        }
    }
}

fn bucket(v: u64) -> usize {
    if v < 1 << SUB {
        return v as usize;
    }
    let shift = 63 - v.leading_zeros() - SUB;
    ((((shift + 1) << SUB) as usize) + ((v >> shift) as usize & ((1 << SUB) - 1))).min(BUCKETS - 1)
}

/// Upper edge of a bucket.
fn edge(b: usize) -> u64 {
    if b < 1 << SUB {
        return b as u64;
    }
    let shift = (b >> SUB) as u32 - 1;
    ((((1 << SUB) + (b & ((1 << SUB) - 1))) as u64 + 1) << shift) - 1
}

impl Hist {
    pub fn add(&mut self, v: i64) {
        self.n += 1;
        self.sum += i128::from(v);
        self.negative += u64::from(v < 0);
        self.max = self.max.max(v);
        self.counts[bucket(v.max(0) as u64)] += 1;
    }

    pub fn quantile(&self, q: f64) -> i64 {
        let target = ((self.n as f64 * q).ceil() as u64).clamp(1, self.n.max(1));
        let mut seen = 0;
        for (b, &c) in self.counts.iter().enumerate() {
            seen += u64::from(c);
            if seen >= target {
                return (edge(b) as i64).min(self.max);
            }
        }
        self.max
    }

    pub fn sum(&self) -> i128 {
        self.sum
    }

    pub fn json_and_reset(&mut self) -> serde_json::Value {
        if self.n == 0 {
            return serde_json::Value::Null;
        }
        let out = serde_json::json!({
            "n": self.n, "mean": self.sum as f64 / self.n as f64, "neg": self.negative,
            "p50": self.quantile(0.5), "p90": self.quantile(0.9), "p99": self.quantile(0.99),
            "p999": self.quantile(0.999), "max": self.max,
        });
        self.counts.fill(0);
        (self.n, self.sum, self.negative, self.max) = (0, 0, 0, i64::MIN);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantiles_stay_within_one_bucket() {
        let mut h = Hist::default();
        for v in 1..=100_000 {
            h.add(v);
        }
        for q in [0.5, 0.9, 0.99, 0.999] {
            let want = 100_000.0 * q;
            assert!((h.quantile(q) as f64 / want - 1.0).abs() < 0.032, "{q}");
        }
        h.add(-5);
        let out = h.json_and_reset();
        assert_eq!((&out["neg"], &out["max"]), (&1.into(), &100_000.into()));
        assert!(h.json_and_reset().is_null());
    }

    #[test]
    fn buckets_are_ordered_and_contain_their_values() {
        let mut last = 0;
        for v in (0..5000).chain((1..40).map(|s| 1u64 << s)) {
            let b = bucket(v);
            assert!(edge(b) >= v && (v < 5000 || b >= last));
            last = b;
        }
    }
}
