//! Per-channel continuity of the live tick stream.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Continuity {
    InOrder,
    /// Inclusive range that has to be rebuilt.
    Gap {
        begin: u64,
        end: u64,
    },
    /// Already passed: an A/B copy or a late packet.
    Old,
}
/// Both exchanges number a channel from 1, so a late start is a gap as well.
#[derive(Clone, Copy, Debug)]
pub struct Sequence {
    next: u64,
}
impl Default for Sequence {
    fn default() -> Self {
        Self { next: 1 }
    }
}
impl Sequence {
    pub fn observe(&mut self, seq: u64) -> Continuity {
        if seq < self.next {
            return Continuity::Old;
        }
        let begin = self.next;
        self.next = seq.saturating_add(1);
        if seq == begin {
            Continuity::InOrder
        } else {
            Continuity::Gap {
                begin,
                end: seq - 1,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_late_start_gap_and_duplicates() {
        let mut sequence = Sequence::default();
        assert_eq!(sequence.observe(3), Continuity::Gap { begin: 1, end: 2 });
        assert_eq!(sequence.observe(4), Continuity::InOrder);
        assert_eq!(sequence.observe(4), Continuity::Old);
        assert_eq!(sequence.observe(7), Continuity::Gap { begin: 5, end: 6 });
        assert_eq!(sequence.observe(5), Continuity::Old);
        assert_eq!(sequence.observe(8), Continuity::InOrder);
    }
}
