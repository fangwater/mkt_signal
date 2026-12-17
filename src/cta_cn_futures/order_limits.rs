//! Exchange minimum opening orders above one lot, by product. CTP reports a
//! MinLimitOrderVolume of 1 for these contracts, so the exchange rules are
//! kept here; a product's lots must be at least its minimum.

const MINIMUM_OPEN: [(&str, i32); 2] = [
    // GFEX lithium carbonate, LC2610–LC2709 from 2026-09-22 (verified in
    // the market_replay reference order-limit rules).
    ("LC", 2),
    // GFEX polysilicon: 5 lots, as given by the desk on 2026-12-16.
    ("PS", 5),
];

/// The fewest lots one opening order may carry for `product`.
pub fn minimum_open(product: &str) -> i32 {
    MINIMUM_OPEN
        .iter()
        .find(|(code, _)| code.eq_ignore_ascii_case(product))
        .map_or(1, |&(_, lots)| lots)
}

#[cfg(test)]
mod tests {
    #[test]
    fn minimums_default_to_one_lot() {
        assert_eq!(super::minimum_open("PS"), 5);
        assert_eq!(super::minimum_open("lc"), 2);
        assert_eq!(super::minimum_open("SI"), 1);
    }
}
