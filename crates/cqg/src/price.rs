//! Exact conversion between CQG wire prices and the contract's price grid.

use crate::proto::metadata_2::TickSizeByPrice;
use anyhow::{ensure, Context, Result};

/// A reduced rational with a positive denominator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExactPrice {
    numerator: i128,
    denominator: i128,
}

impl ExactPrice {
    pub fn from_ratio(numerator: i128, denominator: i128) -> Result<Self> {
        ensure!(denominator > 0, "price denominator must be positive");
        let divisor = gcd(numerator.unsigned_abs(), denominator as u128) as i128;
        Ok(Self {
            numerator: numerator / divisor,
            denominator: denominator / divisor,
        })
    }

    /// Read an exact decimal rule without accepting a lossy double projection.
    pub fn parse_roundtrip_decimal(value: &str) -> Result<f64> {
        let exact = Self::from_decimal(value)?;
        let projected = value.parse()?;
        ensure!(
            RoundTripDecimal::from_f64(projected)?.exact()? == exact,
            "decimal rule cannot round-trip through CQG metadata representation"
        );
        Ok(projected)
    }

    pub fn from_decimal(value: &str) -> Result<Self> {
        let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
        let digits = whole.strip_prefix('-').unwrap_or(whole);
        ensure!(
            !digits.is_empty()
                && digits.bytes().all(|byte| byte.is_ascii_digit())
                && fraction.bytes().all(|byte| byte.is_ascii_digit()),
            "invalid decimal rule"
        );
        let significand = format!("{whole}{fraction}").parse()?;
        let exponent = -i32::try_from(fraction.len())?;
        RoundTripDecimal {
            significand,
            exponent,
        }
        .exact()
    }

    pub fn ratio(self) -> (i128, i128) {
        (self.numerator, self.denominator)
    }

    fn checked_div(self, divisor: Self) -> Result<Self> {
        // The only divisor here is the strictly positive price scale.
        let common_numerator =
            gcd(self.numerator.unsigned_abs(), divisor.numerator as u128) as i128;
        let common_denominator = gcd(self.denominator as u128, divisor.denominator as u128) as i128;
        let numerator = (self.numerator / common_numerator)
            .checked_mul(divisor.denominator / common_denominator)
            .context("price numerator overflow")?;
        let denominator = (self.denominator / common_denominator)
            .checked_mul(divisor.numerator / common_numerator)
            .context("price denominator overflow")?;
        Ok(Self {
            numerator,
            denominator,
        })
    }

    fn wire_integer(self) -> Result<i64> {
        ensure!(
            self.denominator == 1,
            "price is not a multiple of the CQG scale"
        );
        i64::try_from(self.numerator).context("CQG scaled price overflow")
    }
}

fn gcd(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

/// Shortest decimal that round-trips through the original double.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RoundTripDecimal {
    significand: i128,
    exponent: i32,
}

impl RoundTripDecimal {
    fn from_f64(value: f64) -> Result<Self> {
        ensure!(value.is_finite(), "CQG price or rule is not finite");
        let scientific = format!("{value:e}");
        let (mantissa, exponent) = scientific
            .split_once('e')
            .context("missing decimal exponent")?;
        let fractional_digits = mantissa
            .split_once('.')
            .map_or(0, |(_, fraction)| fraction.len());
        Ok(Self {
            significand: mantissa.replace('.', "").parse()?,
            exponent: exponent.parse::<i32>()? - fractional_digits as i32,
        })
    }

    fn exact(self) -> Result<ExactPrice> {
        if self.significand == 0 {
            return ExactPrice::from_ratio(0, 1);
        }
        if self.exponent >= 0 {
            let scale = 10_i128
                .checked_pow(self.exponent as u32)
                .context("decimal scale overflow")?;
            ExactPrice::from_ratio(
                self.significand
                    .checked_mul(scale)
                    .context("decimal price overflow")?,
                1,
            )
        } else {
            // Reduce factors of 2 and 5 before constructing the denominator.
            let mut numerator = self.significand;
            let (mut twos, mut fives) =
                (self.exponent.unsigned_abs(), self.exponent.unsigned_abs());
            while twos > 0 && numerator % 2 == 0 {
                numerator /= 2;
                twos -= 1;
            }
            while fives > 0 && numerator % 5 == 0 {
                numerator /= 5;
                fives -= 1;
            }
            let denominator = 2_i128
                .checked_pow(twos)
                .zip(5_i128.checked_pow(fives))
                .and_then(|(a, b)| a.checked_mul(b))
                .context("decimal denominator overflow")?;
            Ok(ExactPrice {
                numerator,
                denominator,
            })
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriceScale(RoundTripDecimal);

impl PriceScale {
    pub fn new(correct_price_scale: f64) -> Result<Self> {
        ensure!(
            correct_price_scale > 0.0,
            "CQG price scale must be positive"
        );
        let decimal = RoundTripDecimal::from_f64(correct_price_scale)?;
        decimal.exact()?;
        Ok(Self(decimal))
    }

    pub fn correct_price_scale(self) -> Result<f64> {
        self.scaled_to_f64(1)
    }

    pub fn decimal_parts(self) -> Result<(i64, i32)> {
        Ok((i64::try_from(self.0.significand)?, self.0.exponent))
    }

    pub fn scaled_to_correct(self, scaled_price: i64) -> Result<ExactPrice> {
        let scale = self.0.exact()?;
        let scaled = i128::from(scaled_price);
        let divisor = gcd(scaled.unsigned_abs(), scale.denominator as u128) as i128;
        let numerator = (scaled / divisor)
            .checked_mul(scale.numerator)
            .context("CQG correct price overflow")?;
        Ok(ExactPrice {
            numerator,
            denominator: scale.denominator / divisor,
        })
    }

    /// Project only when the f64 still identifies the same exact CQG grid point.
    pub fn project(self, scaled_price: i64) -> Result<f64> {
        let exact = self.scaled_to_correct(scaled_price)?;
        let projected = self.scaled_to_f64(scaled_price)?;
        ensure!(
            RoundTripDecimal::from_f64(projected)?.exact()? == exact,
            "CQG grid price cannot round-trip through f64"
        );
        Ok(projected)
    }

    pub fn correct_to_scaled(self, price: ExactPrice) -> Result<i64> {
        price.checked_div(self.0.exact()?)?.wire_integer()
    }

    fn scaled_to_f64(self, scaled_price: i64) -> Result<f64> {
        let coefficient = i128::from(scaled_price)
            .checked_mul(self.0.significand)
            .context("CQG correct price overflow")?;
        // Parsing the exact decimal rounds once, including at IEEE-754 ties.
        Ok(format!("{coefficient}e{}", self.0.exponent).parse()?)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// Round toward lower prices, including for negative buy prices.
    Down,
    /// Round toward higher prices, including for negative sell prices.
    Up,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TickBand {
    lower: i128,
    upper: i128,
    step: i128,
    value: ExactPrice,
}

impl TickBand {
    fn contains(self, price: i128) -> bool {
        self.lower <= price && price <= self.upper
    }

    fn nearest(self, limit: i128, direction: Direction) -> Option<i64> {
        let price = match direction {
            Direction::Down => {
                let limit = limit.min(self.upper);
                limit - limit.rem_euclid(self.step)
            }
            Direction::Up => {
                let limit = limit.max(self.lower);
                limit + (self.step - limit.rem_euclid(self.step)) % self.step
            }
        };
        self.contains(price)
            .then(|| i64::try_from(price).ok())
            .flatten()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriceGrid {
    scale: PriceScale,
    bands: Vec<TickBand>,
    // If the variable table omits a zero band, the region around zero is unspecified.
    gap: Option<(Option<i64>, Option<i64>)>,
    minimum_tick_size: ExactPrice,
    minimum_tick_value: ExactPrice,
}

impl PriceGrid {
    pub fn new(
        scale: PriceScale,
        tick_size: f64,
        tick_value: f64,
        variable: &[TickSizeByPrice],
    ) -> Result<Self> {
        let minimum_tick_size = RoundTripDecimal::from_f64(tick_size)?.exact()?;
        let minimum_step = scale.correct_to_scaled(minimum_tick_size)?;
        ensure!(minimum_step > 0, "CQG tick size must be positive");
        let minimum_tick_value = Self::money_value(tick_value)?;
        let wire_min = i128::from(i64::MIN);
        let wire_max = i128::from(i64::MAX);
        if variable.is_empty() {
            return Ok(Self {
                scale,
                bands: vec![TickBand {
                    lower: wire_min,
                    upper: wire_max,
                    step: i128::from(minimum_step),
                    value: minimum_tick_value,
                }],
                gap: None,
                minimum_tick_size,
                minimum_tick_value,
            });
        }

        let mut entries = Vec::with_capacity(variable.len());
        for tick in variable {
            let boundary = scale
                .correct_to_scaled(RoundTripDecimal::from_f64(tick.boundary_price)?.exact()?)?;
            let step =
                scale.correct_to_scaled(RoundTripDecimal::from_f64(tick.tick_size)?.exact()?)?;
            ensure!(
                step >= minimum_step,
                "variable CQG tick is smaller than the minimum tick"
            );
            ensure!(
                tick.tick_value >= tick_value,
                "variable CQG tick value is smaller than the minimum tick value"
            );
            entries.push((
                boundary,
                i128::from(step),
                Self::money_value(tick.tick_value)?,
            ));
        }
        entries.sort_unstable_by_key(|entry| entry.0);
        ensure!(
            entries.windows(2).all(|w| w[0].0 != w[1].0),
            "duplicate CQG tick boundary"
        );
        let nonnegative = entries.partition_point(|entry| entry.0 < 0);
        let positive = entries.partition_point(|entry| entry.0 <= 0);
        let last_negative = entries
            .get(..nonnegative)
            .and_then(|negative| negative.last())
            .map(|entry| entry.0);
        let first_positive = entries.get(positive).map(|entry| entry.0);
        let bands = entries
            .iter()
            .enumerate()
            .map(|(index, &(boundary, step, value))| {
                let previous = || {
                    index
                        .checked_sub(1)
                        .map_or(wire_min, |prev| i128::from(entries[prev].0) + 1)
                };
                let next = || {
                    entries
                        .get(index + 1)
                        .map_or(wire_max, |entry| i128::from(entry.0) - 1)
                };
                let (lower, upper) = match boundary.cmp(&0) {
                    std::cmp::Ordering::Less => (previous(), i128::from(boundary)),
                    std::cmp::Ordering::Equal => (previous(), next()),
                    std::cmp::Ordering::Greater => (i128::from(boundary), next()),
                };
                TickBand {
                    lower,
                    upper,
                    step,
                    value,
                }
            })
            .collect();

        Ok(Self {
            scale,
            bands,
            gap: (positive == nonnegative).then_some((last_negative, first_positive)),
            minimum_tick_size,
            minimum_tick_value,
        })
    }

    fn money_value(value: f64) -> Result<ExactPrice> {
        ensure!(value >= 0.0, "CQG tick value must be nonnegative");
        RoundTripDecimal::from_f64(value)?.exact()
    }

    pub fn scale(&self) -> PriceScale {
        self.scale
    }

    pub fn minimum_tick_size(&self) -> ExactPrice {
        self.minimum_tick_size
    }

    pub fn minimum_tick_value(&self) -> ExactPrice {
        self.minimum_tick_value
    }

    pub fn validates_amount_multiplier(&self, multiplier: f64) -> Result<bool> {
        let expected = RoundTripDecimal::from_f64(multiplier)?.exact()?;
        if self
            .minimum_tick_value
            .checked_div(self.minimum_tick_size)?
            != expected
        {
            return Ok(false);
        }
        for band in &self.bands {
            let tick = self.scale.scaled_to_correct(i64::try_from(band.step)?)?;
            if band.value.checked_div(tick)? != expected {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub fn validate_scaled(&self, scaled: i64) -> Result<()> {
        self.tick_value_at(scaled).map(|_| ())
    }

    pub fn exact_tick(&self, price: f64) -> Result<i64> {
        let scaled = self.snap(price, Direction::Down)?;
        ensure!(
            self.scale.project(scaled)? == price,
            "CQG price is off grid"
        );
        Ok(scaled)
    }

    /// Find the most aggressive legal tick in a bounded, marketable interval.
    pub fn marketable_tick(&self, lower: i64, upper: i64, direction: Direction) -> Result<i64> {
        let bound = match direction {
            Direction::Down => upper,
            Direction::Up => lower,
        };
        Self::nearest(&self.bands, i128::from(bound), direction)
            .filter(|price| (lower..=upper).contains(price))
            .context("CQG price band and slippage leave no marketable tick")
    }

    pub fn tick_value_at(&self, scaled: i64) -> Result<ExactPrice> {
        let scaled = i128::from(scaled);
        let band = self
            .bands
            .iter()
            .find(|band| band.contains(scaled))
            .context("CQG price has no tick rule")?;
        ensure!(scaled % band.step == 0, "CQG price is off tick");
        Ok(band.value)
    }

    fn nearest(bands: &[TickBand], limit: i128, direction: Direction) -> Option<i64> {
        match direction {
            Direction::Down => bands
                .iter()
                .rev()
                .find_map(|band| band.nearest(limit, direction)),
            Direction::Up => bands.iter().find_map(|band| band.nearest(limit, direction)),
        }
    }

    /// Snap a double candidate to a legal wire price. If the double is the rounded
    /// representation of a legal price, recover that price only when it is unique.
    /// Otherwise apply the direction to the candidate's round-trip decimal.
    pub fn snap(&self, candidate: f64, direction: Direction) -> Result<i64> {
        let price = RoundTripDecimal::from_f64(candidate)?
            .exact()?
            .checked_div(self.scale.0.exact()?)?;
        let floor = price.numerator.div_euclid(price.denominator);
        let ceil = floor + i128::from(price.numerator.rem_euclid(price.denominator) != 0);
        let wire_min = i128::from(i64::MIN);
        let wire_max = i128::from(i64::MAX);

        // Only the nearest legal price in each direction can be a first match.
        let below = Self::nearest(
            &self.bands,
            floor.clamp(wire_min - 1, wire_max),
            Direction::Down,
        );
        let above = Self::nearest(
            &self.bands,
            ceil.clamp(wire_min, wire_max + 1),
            Direction::Up,
        );
        for scaled in [below, above].into_iter().flatten() {
            if self.scale.scaled_to_f64(scaled)? == candidate {
                let scaled_wide = i128::from(scaled);
                for neighbor in [
                    Self::nearest(&self.bands, scaled_wide - 1, Direction::Down),
                    Self::nearest(&self.bands, scaled_wide + 1, Direction::Up),
                ]
                .into_iter()
                .flatten()
                {
                    ensure!(
                        self.scale.scaled_to_f64(neighbor)? != candidate,
                        "CQG candidate represents multiple legal prices"
                    );
                }
                return Ok(scaled);
            }
        }

        ensure!(
            floor >= wire_min && ceil <= wire_max,
            "CQG scaled price overflow"
        );
        if let Some((negative, positive)) = self.gap {
            // A direction may not cross into the unknown interval around zero.
            if negative.is_some_and(|boundary| ceil <= i128::from(boundary)) {
                return match direction {
                    Direction::Down => below,
                    Direction::Up => above.filter(|&price| price < 0),
                }
                .context("no CQG tick in requested direction");
            }
            ensure!(
                positive.is_some_and(|boundary| floor >= i128::from(boundary)),
                "CQG price has no tick rule"
            );
            return match direction {
                Direction::Down => below.filter(|&price| price > 0),
                Direction::Up => above,
            }
            .context("no CQG tick in requested direction");
        }

        match direction {
            Direction::Down => below,
            Direction::Up => above,
        }
        .context("no CQG tick in requested direction")
    }
}
