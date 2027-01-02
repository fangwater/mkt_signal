//! New-library factors (`factor_library.cn_futures`) computed on HFQ bars of
//! their own frequency (minute and hourly bars of the engine, daily bars of
//! the day files), with the shared operators and the close-based NQ of the
//! research formula documents (2026-12-15; the index 1-minute list of
//! 2026-12-21).
//!
//! Every window counts bars of its own frequency and includes the current
//! bar. A window with any missing input yields no value. Variances and
//! correlations divide by the window length.
use formula::Formula;
use session::Kind as Old;
use std::collections::VecDeque;

mod formula;
mod session;

/// Population moments below this are treated as zero.
const TINY: f64 = 1e-18;
/// Bars of input kept: the longest reach (`fl_vol_amt_acfslow1440`: 1440
/// bars and a 120-bar lag) plus slack for the bar before a window.
const KEPT_BARS: usize = 1600;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Level {
    pub price: f64,
    pub qty: f64,
}

/// One HFQ bar. Missing values are NaN.
#[derive(Clone, Debug, PartialEq)]
pub struct Input {
    /// Start of the bar, in seconds; 0 when the source has none.
    pub time: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub amount: f64,
    pub count: f64,
    pub buy_count: f64,
    pub sell_count: f64,
    pub buy_amount: f64,
    pub sell_amount: f64,
    pub buy_volume: f64,
    pub sell_volume: f64,
    pub large_order: f64,
    pub medium_order: f64,
    pub small_order: f64,
    pub large_buy: f64,
    pub large_sell: f64,
    pub medium_buy: f64,
    pub medium_sell: f64,
    pub small_buy: f64,
    pub small_sell: f64,
    pub net_buy_large: f64,
    pub net_buy_medium: f64,
    pub net_buy_small: f64,
    pub avg_amount: f64,
    pub vwap: f64,
    pub buy_vwap: f64,
    pub sell_vwap: f64,
    pub twap: f64,
    pub mid: f64,
    /// Level 0 is the best bid / ask, level 4 the fifth.
    pub bids: [Level; 5],
    pub asks: [Level; 5],
}
impl Default for Input {
    fn default() -> Self {
        let nan = Level {
            price: f64::NAN,
            qty: f64::NAN,
        };
        Self {
            time: 0,
            open: f64::NAN,
            high: f64::NAN,
            low: f64::NAN,
            close: f64::NAN,
            volume: f64::NAN,
            amount: f64::NAN,
            count: f64::NAN,
            buy_count: f64::NAN,
            sell_count: f64::NAN,
            buy_amount: f64::NAN,
            sell_amount: f64::NAN,
            buy_volume: f64::NAN,
            sell_volume: f64::NAN,
            large_order: f64::NAN,
            medium_order: f64::NAN,
            small_order: f64::NAN,
            large_buy: f64::NAN,
            large_sell: f64::NAN,
            medium_buy: f64::NAN,
            medium_sell: f64::NAN,
            small_buy: f64::NAN,
            small_sell: f64::NAN,
            net_buy_large: f64::NAN,
            net_buy_medium: f64::NAN,
            net_buy_small: f64::NAN,
            avg_amount: f64::NAN,
            vwap: f64::NAN,
            buy_vwap: f64::NAN,
            sell_vwap: f64::NAN,
            twap: f64::NAN,
            mid: f64::NAN,
            bids: [nan; 5],
            asks: [nan; 5],
        }
    }
}

/// The per-bar quantity a factor rolls over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Atom {
    /// ln(C_t / C_{t-1}).
    CloseReturn,
    ShadowFlow,
    OpenClose,
    NotionalImbalance,
    FifthLevelSkew,
    TwapReturn,
    MidDeviation,
    LargeNetShare,
    SlopeDifference,
    AmountImbalance,
    TwapDeviation,
    LargeSmallShare,
    LargeBookImbalance,
    CountAmountImbalance,
    LogAverage,
    VwapReturn,
    LargeSmallImbalance,
    UpperShadow,
    // cn-02 (deployment document 2026-12-16).
    /// imb(medium) - imb(small).
    MediumSmallImbalance,
    /// imb(large) - imb(medium).
    LargeMediumImbalance,
    /// C / L - 1.
    LowDeviation,
    /// (C - L) / (H - L).
    CloseLocation,
    /// Spread over the book mid times C / VWAP - 1.
    SpreadVwap,
    /// |VWAP / TWAP - 1|.
    VwapTwapGap,
    /// imb(large) - imb(small) - (bid slope - ask slope).
    LargeSmallSlope,
    /// Normalised entropy of the five combined bid + ask levels.
    BookEntropy,
    /// Ask quantity-weighted level minus bid quantity-weighted level.
    BookDistance,
    /// imb(level 0) - imb(levels 1..=4), by quantity.
    NearFar,
    /// True range / C.
    TrueRange,
    /// imb(fifth bid quantity, fifth ask quantity).
    FifthLevelImbalance,
    /// O / C_{t-1} - 1.
    GapReturn,
    /// imb(five-level bid quantity, five-level ask quantity).
    QuantityImbalance,
    /// imb(small) - five-level quantity imbalance.
    SmallQuantity,
    /// Small net buy / amount.
    SmallNetShare,
    Sr2a6f599dd6,
    Sr27d9b3f6f1,
    Sr3bb3a5cd63,
    Sr3688a59eea,
    /// The previous bar's small order amount / amount (the old library's
    /// stored daily `cn_features_factor_trades_018` column).
    PreviousSmallShare,
    // Index 1-minute list (2026-12-21).
    /// Upper shadow ratio minus lower shadow ratio (`px_shadow`).
    ShadowDifference,
    /// (min(O, C) - L) / (H - L) (`px_lower`).
    LowerShadow,
    /// C / VWAP - 1 (`px_vwap`).
    VwapDeviation,
    /// VWAP / TWAP - 1, signed (`px_vwaptwap`).
    VwapTwap,
    /// Buy VWAP / sell VWAP - 1 (`px_bsvwap`).
    BuySellVwap,
    /// imb(small buy, small sell) (`fl_small`).
    SmallImbalance,
    /// imb(buy volume, sell volume) - imb(buy amount, sell amount) (`fl_vol_amt`).
    VolumeAmountImbalance,
    /// Bid cost below the mid minus ask cost above it (`bk5_cost`).
    BookCost,
    /// ln(five-level bid + ask quantity) (`bk5_log`).
    BookLog,
    /// Microprice / mid - 1 on the best levels (`bk_micro`).
    Micro,
    /// `bk_micro` - `px_vwap` (`x_mic_vw`).
    MicroVwap,
    /// (`x_lrg_b5` / `fl_small`) / `px_shadow`.
    SrC186bc4347,
    // Index 1-minute list of 2026-12-24.
    /// Buy volume minus sell volume, in lots.
    NetVolume,
    /// `FifthLevelSkew` on the best level: mathematically 0, so its sign is
    /// the rounding residue of the prices.
    BestLevelSkew,
    /// Mid of high and low over the close, minus 1.
    RangeMidDeviation,
    /// (close - open) / (high - low).
    Body,
    CountImbalance,
    // Bond 1-minute list of 2026-12-25.
    /// imb(medium buy, medium sell) (`fl_med`).
    MediumImbalance,
    /// Signed length, up to and including the bar, of the run of equal
    /// `MediumImbalance` signs; 0 on a zero imbalance.
    MediumRun,
    // Chemical and rubber 1-minute list of 2026-12-28.
    /// imb(amount) - five-level quantity imbalance (`x_amt_b20`).
    AmountQuantity,
    Sr168a5649e1,
    Sr497a159b3e,
    Sr5660d133e7,
    Sr67a77f05f3,
    Sr736c5f258b,
    Sr75ca964e39,
    Sr8e82a1335a,
    Sr97c73747f4,
    SrB93c4ab982,
    SrD2e15d6cb5,
    SrD381398298,
    SrD3d903ad4d,
    // Chemical, black and rubber 1-minute list of 2026-12-30.
    Open,
    High,
    Low,
    Close,
    Volume,
    Amount,
    Vwap,
    /// Medium order amount / amount (`fl_mshare`).
    MediumShare,
    /// ln(1 + trades) (`fl_logcnt`).
    LogCount,
    /// H / C - 1 (`px_high`).
    HighDeviation,
    Sr0acedfaabc,
    // Rubber, black and bond 1-minute list of 2026-12-31.
    Sr410928effe,
    Sr5af874513a,
    Sr804f2242eb,
    Sr83a6dcf3ec,
    Sr9e0f78eea0,
    // Seven-sector 1-minute list of 2026-12-31.
    /// (ask - bid) / mid (`bk_spread`).
    Spread,
    /// imb(fifth quantities) needing only that level (`lv4_imb`).
    FifthLevelQuantity,
    /// `Micro` on a qualified five-level book (`bk_micro`).
    BookMicro,
    Sr3c66c1769e,
    Sr51405c18a8,
    Sr685673cdd0,
    SrCd0fcb8261,
    SrCfb6987df5,
    SrF06219fd08,
    SrFd52a2061a,
}

impl Atom {
    /// Every atom, in declaration order (the per-bar cache index).
    const ALL: [Atom; 97] = [
        Self::CloseReturn,
        Self::ShadowFlow,
        Self::OpenClose,
        Self::NotionalImbalance,
        Self::FifthLevelSkew,
        Self::TwapReturn,
        Self::MidDeviation,
        Self::LargeNetShare,
        Self::SlopeDifference,
        Self::AmountImbalance,
        Self::TwapDeviation,
        Self::LargeSmallShare,
        Self::LargeBookImbalance,
        Self::CountAmountImbalance,
        Self::LogAverage,
        Self::VwapReturn,
        Self::LargeSmallImbalance,
        Self::UpperShadow,
        Self::MediumSmallImbalance,
        Self::LargeMediumImbalance,
        Self::LowDeviation,
        Self::CloseLocation,
        Self::SpreadVwap,
        Self::VwapTwapGap,
        Self::LargeSmallSlope,
        Self::BookEntropy,
        Self::BookDistance,
        Self::NearFar,
        Self::TrueRange,
        Self::FifthLevelImbalance,
        Self::GapReturn,
        Self::QuantityImbalance,
        Self::SmallQuantity,
        Self::SmallNetShare,
        Self::Sr2a6f599dd6,
        Self::Sr27d9b3f6f1,
        Self::Sr3bb3a5cd63,
        Self::Sr3688a59eea,
        Self::PreviousSmallShare,
        Self::ShadowDifference,
        Self::LowerShadow,
        Self::VwapDeviation,
        Self::VwapTwap,
        Self::BuySellVwap,
        Self::SmallImbalance,
        Self::VolumeAmountImbalance,
        Self::BookCost,
        Self::BookLog,
        Self::Micro,
        Self::MicroVwap,
        Self::SrC186bc4347,
        Self::NetVolume,
        Self::BestLevelSkew,
        Self::RangeMidDeviation,
        Self::Body,
        Self::CountImbalance,
        Self::MediumImbalance,
        Self::MediumRun,
        Self::AmountQuantity,
        Self::Sr168a5649e1,
        Self::Sr497a159b3e,
        Self::Sr5660d133e7,
        Self::Sr67a77f05f3,
        Self::Sr736c5f258b,
        Self::Sr75ca964e39,
        Self::Sr8e82a1335a,
        Self::Sr97c73747f4,
        Self::SrB93c4ab982,
        Self::SrD2e15d6cb5,
        Self::SrD381398298,
        Self::SrD3d903ad4d,
        Self::Open,
        Self::High,
        Self::Low,
        Self::Close,
        Self::Volume,
        Self::Amount,
        Self::Vwap,
        Self::MediumShare,
        Self::LogCount,
        Self::HighDeviation,
        Self::Sr0acedfaabc,
        Self::Sr410928effe,
        Self::Sr5af874513a,
        Self::Sr804f2242eb,
        Self::Sr83a6dcf3ec,
        Self::Sr9e0f78eea0,
        Self::Spread,
        Self::FifthLevelQuantity,
        Self::BookMicro,
        Self::Sr3c66c1769e,
        Self::Sr51405c18a8,
        Self::Sr685673cdd0,
        Self::SrCd0fcb8261,
        Self::SrCfb6987df5,
        Self::SrF06219fd08,
        Self::SrFd52a2061a,
    ];
}

impl Atom {
    /// Whether the atom reads the bar before its own.
    fn lagged(self) -> bool {
        matches!(
            self,
            Self::TwapReturn
                | Self::VwapReturn
                | Self::CloseReturn
                | Self::TrueRange
                | Self::GapReturn
                | Self::Sr27d9b3f6f1
                | Self::PreviousSmallShare
                | Self::Sr736c5f258b
                | Self::Sr75ca964e39
                | Self::Sr8e82a1335a
                | Self::Sr97c73747f4
                | Self::SrB93c4ab982
                | Self::SrD2e15d6cb5
                | Self::Sr0acedfaabc
                | Self::Sr83a6dcf3ec
                | Self::Sr9e0f78eea0
                | Self::SrCfb6987df5
                | Self::SrFd52a2061a
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    /// The atom of the current bar.
    Current,
    Mean(usize),
    Skew(usize),
    Acf(usize),
    Trend(usize),
    /// Correlation with the close log return.
    CorrReturn(usize),
    /// Correlation of the atom's sign with the close log return.
    SignCorr(usize),
    Turn(usize),
    Positive(usize),
    StdTerm(usize, usize),
    Tail(usize),
    Persist(usize),
    /// The atom lagged one bar, correlated with the close log return.
    Lead(usize),
    /// Correlation with the atom `lag` bars earlier.
    AcfLag(usize, usize),
    /// Population standard deviation.
    Std(usize),
    /// Mean on rising bars minus mean on falling bars.
    UpDown(usize),
    /// Correlation with another atom.
    CorrWith(Atom, usize),
    /// (positive sum - negative magnitude) / (positive sum + negative magnitude).
    Burst(usize),
    /// Mean positive square over mean negative square.
    Semivar(usize),
    /// Mean sign.
    SignMean(usize),
    /// Covariance of the close log return with the atom over the atom's variance.
    Impact(usize),
    /// Mean length of the positive runs minus that of the negative runs, over
    /// the bars of a signed run length atom; a side without a bar counts 0.
    Run(usize),
    /// Excess kurtosis.
    Kurt(usize),
    /// The atom minus its value that many bars earlier.
    Delta(usize),
    /// The atom's deviation from its window mean in population standard
    /// deviations; 0 on a flat window.
    Surprise(usize),
    /// `Surprise` of the atom minus that of another atom.
    SurpriseGap(Atom, usize),
    /// The cumulative sum below its highest point of the window.
    SumDrawdown(usize),
    /// Population standard deviation over the mean.
    Cv(usize),
    /// The atom over its window maximum, minus 1.
    Drawdown(usize),
    /// Share of the squares beyond two standard deviations, each bar judged
    /// against the window ending on it.
    RunningTail(usize),
    /// A price and volume formula of its own; the atom is not read.
    Formula(Formula),
    /// An old-library factor of the running session; the atom is not read.
    Session(Old),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Factor {
    // Daily.
    SrCb388dfcc7,
    PxOcSigncorr15,
    Bk20NtlMean15,
    // Hourly.
    Lv4PskewSkew5,
    PxTwapretAcf60,
    PxMidTrend240,
    PxMidCorr60,
    FlLnetTurn5,
    Bk5SlopeAcf60,
    FlAmtSigncorr240,
    PxTwapAcf60,
    FlLsShareStdterm15_240,
    XLrgB5Pos90,
    FlCntAmtSigncorr15,
    FlLogavgAcf15,
    PxVwapretPersist15,
    FlLsTail240,
    PxUpperMean30,
    // cn-02.
    FlLnetTurn15,
    Sr2a6f599dd6,
    Bk20DistLead5,
    FlMsPos5,
    PxLowAcf5,
    FlLmUpdown15,
    PxClocCorr5,
    Sr27d9b3f6f1,
    Bk5DistAcf60,
    PBkSpreadPxVwapW60,
    SrE79941736f,
    XLsSlSkew5,
    Bk5EntAcf15,
    Bk5SlopeSkew60,
    Sr3bb3a5cd63,
    Sr3688a59eea,
    Bk5DistCorr15,
    FlLsShareSkew60,
    PxMidCorr240,
    PxMidAcfslow240,
    FlLogavgStd15,
    Bk20NearTurn30,
    PxTrSkew15,
    FlLnetSigncorr15,
    Lv4ImbTurn90,
    CPxGapBk20QtyW240,
    XSmlB20Skew60,
    FlSnetTail60,
    CnFeaturesFactorTrades018,
    // Index 1-minute list (2026-12-21).
    XSmlB20Acfslow240,
    Lv4PskewSkew240,
    PxTwapretSemivar240,
    Bk5SlopeTurn720,
    BkMicroUpdown1440,
    XMicVwTrend720,
    PxTwapretPersist240,
    PxVwaptwapTail240,
    PxShadowUpdown240,
    XLrgB5Acf15,
    PxVwapretAcf1440,
    SrC186bc4347,
    PxMidTail1440,
    CPxGapBk20SlopeW1440,
    PxGapBurst240,
    FlVolAmtAcfslow1440,
    PxLowerCorr1440,
    PxBsvwapAcf240,
    FlSnetAcfslow240,
    Bk5LogCorr1440,
    Bk5CostSkew240,
    Bk20DistTurn360,
    PxShadowTrend720,
    PxVwaptwapCorr1440,
    Bk20CostSigncorr1440,
    PxGapStdterm60_1440,
    // Index 1-minute list of 2026-12-24.
    RawVolImpact1440,
    PxVwapretTurn90,
    PxHlPos1440,
    Lv0PskewTurn360,
    PxMidSigncorr240,
    CPxBodyFlCntW240,
    Lv4PskewSignmean360,
    // Bond 1-minute list of 2026-12-25.
    PxClocTrend720,
    FlMedSkew1440,
    FlMedRun1440,
    // Chemical and rubber 1-minute list of 2026-12-28.
    Bk5DistKurt240,
    Bk5EntTrend90,
    FlAmtCdd5,
    FlMedTurn90,
    FlSnetTrend90,
    FlVolAmtAcf1440,
    PxShadowAcfslow240,
    PxShadowTrend15,
    PxTwapretD1440,
    PxVwapretSurprise1440,
    Sr168a5649e1,
    Sr497a159b3e,
    Sr5660d133e7,
    Sr67a77f05f3,
    Sr736c5f258b,
    Sr75ca964e39,
    Sr8e82a1335a,
    Sr97c73747f4,
    SrB93c4ab982,
    SrD2e15d6cb5,
    SrD381398298,
    SrD3d903ad4d,
    XAmtB20D1440,
    XAmtB20D60,
    XAmtB20Surprise15,
    XSmlB20Acf240,
    ZPxRetBk5QtyW1440,
    // Chemical, black and rubber 1-minute list of 2026-12-30.
    FlMshareTrend720,
    FlLogcntLead1440,
    XLrgB5Signmean30,
    Bk5EntD60,
    PxHlSurprise5,
    PxClocD240,
    Sr0acedfaabc,
    PxGapLead5,
    PxHighLead60,
    Bk20EntStd5,
    FlSmallTrend720,
    XAmtB5Mean5,
    PxTwapretSurprise5,
    Bk20NtlTail240,
    PxShadowD240,
    Qlib158Min5,
    Qlib158Min10,
    Qlib158Rsv5,
    Qlib158Rsv10,
    Qlib158Qtlu5,
    Qlib158Qtld5,
    Qlib360High1,
    Qlib360Low1,
    Qlib360Vwap2,
    Qlib158Resi10,
    Qlib158Resi20,
    Qlib158Rank5,
    Qlib158Ksft,
    Wq101005,
    Wq101009,
    Wq101010,
    Wq101017,
    Wq101018,
    Wq101028,
    Wq101032,
    Wq101035,
    Wq101038,
    Wq101051,
    Gtja191045,
    Gtja191163,
    Gtja191178,
    CnFeaturesTdTi033,
    CnFeaturesFactor010,
    CnFeaturesBaseline123,
    CnFeaturesTrades032,
    CnFeaturesTdMt020,
    CnFeaturesTrades005,
    CnFeaturesTrades008,
    CnFeaturesFactor177,
    CnFeaturesTrades038,
    CnFeaturesBaseline191,
    CnFeaturesFactor004,
    CnFeaturesBaseline194,
    CnFeaturesTrades022,
    CnFeaturesTdPr016,
    CnFeaturesTrades020,
    CnFeaturesBaseline137,
    // Rubber, black and bond 1-minute list of 2026-12-31.
    Bk20EntTrend60,
    FlCntAmtPos1440,
    Lv4PskewSurprise15,
    Lv4PskewTrend720,
    Sr410928effe,
    Sr5af874513a,
    Sr804f2242eb,
    Sr83a6dcf3ec,
    Sr9e0f78eea0,
    Gtja191191,
    Wq101025,
    Wq101095,
    CnFeaturesBaseline136,
    CnFeaturesFactor161,
    CnFeaturesTrades045,
    // Seven-sector 1-minute list of 2026-12-31.
    Bk20CostMean1440,
    Bk20QtyAcf240,
    Bk5QtyTail240,
    BkMicroSkew1440,
    BkSpreadCv1440,
    CPxVwapBk20QtyW60,
    CnFeaturesBaseline027,
    CnFeaturesBaseline110,
    CnFeaturesBaseline160,
    CnFeaturesFactor098,
    CnFeaturesFactor124,
    FlCntAmtSignmean360,
    FlCntAmtTrend360,
    FlCntTurn360,
    FlLnetStdterm601440,
    FlLnetTrend360,
    FlMshareMean90,
    FlMshareTrend1440,
    Lv4ImbAcfslow240,
    Lv4ImbPos15,
    Lv4PskewSigncorr240,
    Lv4PskewTrend1440,
    Lv4PskewTrend240,
    Lv4PskewTrend360,
    Lv4PskewUpdown240,
    PxCloseDd60,
    PxGapTrend720,
    PxHlTrend90,
    PxLowerTrend240,
    PxLowerTrend720,
    PxShadowMean90,
    PxShadowTail240,
    PxTwapretKurt60,
    PxVwapretCorr240,
    Qlib158Kup2,
    Sr3c66c1769e,
    Sr51405c18a8,
    Sr685673cdd0,
    SrCd0fcb8261,
    SrCfb6987df5,
    SrF06219fd08,
    SrFd52a2061a,
}

impl Factor {
    pub const ALL: [Factor; 224] = [
        Self::SrCb388dfcc7,
        Self::PxOcSigncorr15,
        Self::Bk20NtlMean15,
        Self::Lv4PskewSkew5,
        Self::PxTwapretAcf60,
        Self::PxMidTrend240,
        Self::PxMidCorr60,
        Self::FlLnetTurn5,
        Self::Bk5SlopeAcf60,
        Self::FlAmtSigncorr240,
        Self::PxTwapAcf60,
        Self::FlLsShareStdterm15_240,
        Self::XLrgB5Pos90,
        Self::FlCntAmtSigncorr15,
        Self::FlLogavgAcf15,
        Self::PxVwapretPersist15,
        Self::FlLsTail240,
        Self::PxUpperMean30,
        Self::FlLnetTurn15,
        Self::Sr2a6f599dd6,
        Self::Bk20DistLead5,
        Self::FlMsPos5,
        Self::PxLowAcf5,
        Self::FlLmUpdown15,
        Self::PxClocCorr5,
        Self::Sr27d9b3f6f1,
        Self::Bk5DistAcf60,
        Self::PBkSpreadPxVwapW60,
        Self::SrE79941736f,
        Self::XLsSlSkew5,
        Self::Bk5EntAcf15,
        Self::Bk5SlopeSkew60,
        Self::Sr3bb3a5cd63,
        Self::Sr3688a59eea,
        Self::Bk5DistCorr15,
        Self::FlLsShareSkew60,
        Self::PxMidCorr240,
        Self::PxMidAcfslow240,
        Self::FlLogavgStd15,
        Self::Bk20NearTurn30,
        Self::PxTrSkew15,
        Self::FlLnetSigncorr15,
        Self::Lv4ImbTurn90,
        Self::CPxGapBk20QtyW240,
        Self::XSmlB20Skew60,
        Self::FlSnetTail60,
        Self::CnFeaturesFactorTrades018,
        Self::XSmlB20Acfslow240,
        Self::Lv4PskewSkew240,
        Self::PxTwapretSemivar240,
        Self::Bk5SlopeTurn720,
        Self::BkMicroUpdown1440,
        Self::XMicVwTrend720,
        Self::PxTwapretPersist240,
        Self::PxVwaptwapTail240,
        Self::PxShadowUpdown240,
        Self::XLrgB5Acf15,
        Self::PxVwapretAcf1440,
        Self::SrC186bc4347,
        Self::PxMidTail1440,
        Self::CPxGapBk20SlopeW1440,
        Self::PxGapBurst240,
        Self::FlVolAmtAcfslow1440,
        Self::PxLowerCorr1440,
        Self::PxBsvwapAcf240,
        Self::FlSnetAcfslow240,
        Self::Bk5LogCorr1440,
        Self::Bk5CostSkew240,
        Self::Bk20DistTurn360,
        Self::PxShadowTrend720,
        Self::PxVwaptwapCorr1440,
        Self::Bk20CostSigncorr1440,
        Self::PxGapStdterm60_1440,
        Self::RawVolImpact1440,
        Self::PxVwapretTurn90,
        Self::PxHlPos1440,
        Self::Lv0PskewTurn360,
        Self::PxMidSigncorr240,
        Self::CPxBodyFlCntW240,
        Self::Lv4PskewSignmean360,
        Self::PxClocTrend720,
        Self::FlMedSkew1440,
        Self::FlMedRun1440,
        Self::Bk5DistKurt240,
        Self::Bk5EntTrend90,
        Self::FlAmtCdd5,
        Self::FlMedTurn90,
        Self::FlSnetTrend90,
        Self::FlVolAmtAcf1440,
        Self::PxShadowAcfslow240,
        Self::PxShadowTrend15,
        Self::PxTwapretD1440,
        Self::PxVwapretSurprise1440,
        Self::Sr168a5649e1,
        Self::Sr497a159b3e,
        Self::Sr5660d133e7,
        Self::Sr67a77f05f3,
        Self::Sr736c5f258b,
        Self::Sr75ca964e39,
        Self::Sr8e82a1335a,
        Self::Sr97c73747f4,
        Self::SrB93c4ab982,
        Self::SrD2e15d6cb5,
        Self::SrD381398298,
        Self::SrD3d903ad4d,
        Self::XAmtB20D1440,
        Self::XAmtB20D60,
        Self::XAmtB20Surprise15,
        Self::XSmlB20Acf240,
        Self::ZPxRetBk5QtyW1440,
        Self::FlMshareTrend720,
        Self::FlLogcntLead1440,
        Self::XLrgB5Signmean30,
        Self::Bk5EntD60,
        Self::PxHlSurprise5,
        Self::PxClocD240,
        Self::Sr0acedfaabc,
        Self::PxGapLead5,
        Self::PxHighLead60,
        Self::Bk20EntStd5,
        Self::FlSmallTrend720,
        Self::XAmtB5Mean5,
        Self::PxTwapretSurprise5,
        Self::Bk20NtlTail240,
        Self::PxShadowD240,
        Self::Qlib158Min5,
        Self::Qlib158Min10,
        Self::Qlib158Rsv5,
        Self::Qlib158Rsv10,
        Self::Qlib158Qtlu5,
        Self::Qlib158Qtld5,
        Self::Qlib360High1,
        Self::Qlib360Low1,
        Self::Qlib360Vwap2,
        Self::Qlib158Resi10,
        Self::Qlib158Resi20,
        Self::Qlib158Rank5,
        Self::Qlib158Ksft,
        Self::Wq101005,
        Self::Wq101009,
        Self::Wq101010,
        Self::Wq101017,
        Self::Wq101018,
        Self::Wq101028,
        Self::Wq101032,
        Self::Wq101035,
        Self::Wq101038,
        Self::Wq101051,
        Self::Gtja191045,
        Self::Gtja191163,
        Self::Gtja191178,
        Self::CnFeaturesTdTi033,
        Self::CnFeaturesFactor010,
        Self::CnFeaturesBaseline123,
        Self::CnFeaturesTrades032,
        Self::CnFeaturesTdMt020,
        Self::CnFeaturesTrades005,
        Self::CnFeaturesTrades008,
        Self::CnFeaturesFactor177,
        Self::CnFeaturesTrades038,
        Self::CnFeaturesBaseline191,
        Self::CnFeaturesFactor004,
        Self::CnFeaturesBaseline194,
        Self::CnFeaturesTrades022,
        Self::CnFeaturesTdPr016,
        Self::CnFeaturesTrades020,
        Self::CnFeaturesBaseline137,
        Self::Bk20EntTrend60,
        Self::FlCntAmtPos1440,
        Self::Lv4PskewSurprise15,
        Self::Lv4PskewTrend720,
        Self::Sr410928effe,
        Self::Sr5af874513a,
        Self::Sr804f2242eb,
        Self::Sr83a6dcf3ec,
        Self::Sr9e0f78eea0,
        Self::Gtja191191,
        Self::Wq101025,
        Self::Wq101095,
        Self::CnFeaturesBaseline136,
        Self::CnFeaturesFactor161,
        Self::CnFeaturesTrades045,
        Self::Bk20CostMean1440,
        Self::Bk20QtyAcf240,
        Self::Bk5QtyTail240,
        Self::BkMicroSkew1440,
        Self::BkSpreadCv1440,
        Self::CPxVwapBk20QtyW60,
        Self::CnFeaturesBaseline027,
        Self::CnFeaturesBaseline110,
        Self::CnFeaturesBaseline160,
        Self::CnFeaturesFactor098,
        Self::CnFeaturesFactor124,
        Self::FlCntAmtSignmean360,
        Self::FlCntAmtTrend360,
        Self::FlCntTurn360,
        Self::FlLnetStdterm601440,
        Self::FlLnetTrend360,
        Self::FlMshareMean90,
        Self::FlMshareTrend1440,
        Self::Lv4ImbAcfslow240,
        Self::Lv4ImbPos15,
        Self::Lv4PskewSigncorr240,
        Self::Lv4PskewTrend1440,
        Self::Lv4PskewTrend240,
        Self::Lv4PskewTrend360,
        Self::Lv4PskewUpdown240,
        Self::PxCloseDd60,
        Self::PxGapTrend720,
        Self::PxHlTrend90,
        Self::PxLowerTrend240,
        Self::PxLowerTrend720,
        Self::PxShadowMean90,
        Self::PxShadowTail240,
        Self::PxTwapretKurt60,
        Self::PxVwapretCorr240,
        Self::Qlib158Kup2,
        Self::Sr3c66c1769e,
        Self::Sr51405c18a8,
        Self::Sr685673cdd0,
        Self::SrCd0fcb8261,
        Self::SrCfb6987df5,
        Self::SrF06219fd08,
        Self::SrFd52a2061a,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::SrCb388dfcc7 => "sr_cb388dfcc7",
            Self::PxOcSigncorr15 => "px_oc_signcorr15",
            Self::Bk20NtlMean15 => "bk20_ntl_mean15",
            Self::Lv4PskewSkew5 => "lv4_pskew_skew5",
            Self::PxTwapretAcf60 => "px_twapret_acf60",
            Self::PxMidTrend240 => "px_mid_trend240",
            Self::PxMidCorr60 => "px_mid_corr60",
            Self::FlLnetTurn5 => "fl_lnet_turn5",
            Self::Bk5SlopeAcf60 => "bk5_slope_acf60",
            Self::FlAmtSigncorr240 => "fl_amt_signcorr240",
            Self::PxTwapAcf60 => "px_twap_acf60",
            Self::FlLsShareStdterm15_240 => "fl_ls_share_stdterm_15_240",
            Self::XLrgB5Pos90 => "x_lrg_b5_pos90",
            Self::FlCntAmtSigncorr15 => "fl_cnt_amt_signcorr15",
            Self::FlLogavgAcf15 => "fl_logavg_acf15",
            Self::PxVwapretPersist15 => "px_vwapret_persist15",
            Self::FlLsTail240 => "fl_ls_tail240",
            Self::PxUpperMean30 => "px_upper_mean30",
            Self::FlLnetTurn15 => "fl_lnet_turn15",
            Self::Sr2a6f599dd6 => "sr_2a6f599dd6",
            Self::Bk20DistLead5 => "bk20_dist_lead5",
            Self::FlMsPos5 => "fl_ms_pos5",
            Self::PxLowAcf5 => "px_low_acf5",
            Self::FlLmUpdown15 => "fl_lm_updown15",
            Self::PxClocCorr5 => "px_cloc_corr5",
            Self::Sr27d9b3f6f1 => "sr_27d9b3f6f1",
            Self::Bk5DistAcf60 => "bk5_dist_acf60",
            Self::PBkSpreadPxVwapW60 => "p_bk_spread_px_vwap_w60",
            Self::SrE79941736f => "sr_e79941736f",
            Self::XLsSlSkew5 => "x_ls_sl_skew5",
            Self::Bk5EntAcf15 => "bk5_ent_acf15",
            Self::Bk5SlopeSkew60 => "bk5_slope_skew60",
            Self::Sr3bb3a5cd63 => "sr_3bb3a5cd63",
            Self::Sr3688a59eea => "sr_3688a59eea",
            Self::Bk5DistCorr15 => "bk5_dist_corr15",
            Self::FlLsShareSkew60 => "fl_ls_share_skew60",
            Self::PxMidCorr240 => "px_mid_corr240",
            Self::PxMidAcfslow240 => "px_mid_acfslow240",
            Self::FlLogavgStd15 => "fl_logavg_std15",
            Self::Bk20NearTurn30 => "bk20_near_turn30",
            Self::PxTrSkew15 => "px_tr_skew15",
            Self::FlLnetSigncorr15 => "fl_lnet_signcorr15",
            Self::Lv4ImbTurn90 => "lv4_imb_turn90",
            Self::CPxGapBk20QtyW240 => "c_px_gap_bk20_qty_w240",
            Self::XSmlB20Skew60 => "x_sml_b20_skew60",
            Self::FlSnetTail60 => "fl_snet_tail60",
            Self::CnFeaturesFactorTrades018 => "cn_features_factor_trades_018",
            Self::XSmlB20Acfslow240 => "x_sml_b20_acfslow240",
            Self::Lv4PskewSkew240 => "lv4_pskew_skew240",
            Self::PxTwapretSemivar240 => "px_twapret_semivar240",
            Self::Bk5SlopeTurn720 => "bk5_slope_turn720",
            Self::BkMicroUpdown1440 => "bk_micro_updown1440",
            Self::XMicVwTrend720 => "x_mic_vw_trend720",
            Self::PxTwapretPersist240 => "px_twapret_persist240",
            Self::PxVwaptwapTail240 => "px_vwaptwap_tail240",
            Self::PxShadowUpdown240 => "px_shadow_updown240",
            Self::XLrgB5Acf15 => "x_lrg_b5_acf15",
            Self::PxVwapretAcf1440 => "px_vwapret_acf1440",
            Self::SrC186bc4347 => "sr_c186bc4347",
            Self::PxMidTail1440 => "px_mid_tail1440",
            Self::CPxGapBk20SlopeW1440 => "c_px_gap_bk20_slope_w1440",
            Self::PxGapBurst240 => "px_gap_burst240",
            Self::FlVolAmtAcfslow1440 => "fl_vol_amt_acfslow1440",
            Self::PxLowerCorr1440 => "px_lower_corr1440",
            Self::PxBsvwapAcf240 => "px_bsvwap_acf240",
            Self::FlSnetAcfslow240 => "fl_snet_acfslow240",
            Self::Bk5LogCorr1440 => "bk5_log_corr1440",
            Self::Bk5CostSkew240 => "bk5_cost_skew240",
            Self::Bk20DistTurn360 => "bk20_dist_turn360",
            Self::PxShadowTrend720 => "px_shadow_trend720",
            Self::PxVwaptwapCorr1440 => "px_vwaptwap_corr1440",
            Self::Bk20CostSigncorr1440 => "bk20_cost_signcorr1440",
            Self::PxGapStdterm60_1440 => "px_gap_stdterm_60_1440",
            Self::RawVolImpact1440 => "raw_vol_impact1440",
            Self::PxVwapretTurn90 => "px_vwapret_turn90",
            Self::PxHlPos1440 => "px_hl_pos1440",
            Self::Lv0PskewTurn360 => "lv0_pskew_turn360",
            Self::PxMidSigncorr240 => "px_mid_signcorr240",
            Self::CPxBodyFlCntW240 => "c_px_body_fl_cnt_w240",
            Self::Lv4PskewSignmean360 => "lv4_pskew_signmean360",
            Self::PxClocTrend720 => "px_cloc_trend720",
            Self::FlMedSkew1440 => "fl_med_skew1440",
            Self::FlMedRun1440 => "fl_med_run1440",
            Self::Bk5DistKurt240 => "bk5_dist_kurt240",
            Self::Bk5EntTrend90 => "bk5_ent_trend90",
            Self::FlAmtCdd5 => "fl_amt_cdd5",
            Self::FlMedTurn90 => "fl_med_turn90",
            Self::FlSnetTrend90 => "fl_snet_trend90",
            Self::FlVolAmtAcf1440 => "fl_vol_amt_acf1440",
            Self::PxShadowAcfslow240 => "px_shadow_acfslow240",
            Self::PxShadowTrend15 => "px_shadow_trend15",
            Self::PxTwapretD1440 => "px_twapret_d1440",
            Self::PxVwapretSurprise1440 => "px_vwapret_surprise1440",
            Self::Sr168a5649e1 => "sr_168a5649e1",
            Self::Sr497a159b3e => "sr_497a159b3e",
            Self::Sr5660d133e7 => "sr_5660d133e7",
            Self::Sr67a77f05f3 => "sr_67a77f05f3",
            Self::Sr736c5f258b => "sr_736c5f258b",
            Self::Sr75ca964e39 => "sr_75ca964e39",
            Self::Sr8e82a1335a => "sr_8e82a1335a",
            Self::Sr97c73747f4 => "sr_97c73747f4",
            Self::SrB93c4ab982 => "sr_b93c4ab982",
            Self::SrD2e15d6cb5 => "sr_d2e15d6cb5",
            Self::SrD381398298 => "sr_d381398298",
            Self::SrD3d903ad4d => "sr_d3d903ad4d",
            Self::XAmtB20D1440 => "x_amt_b20_d1440",
            Self::XAmtB20D60 => "x_amt_b20_d60",
            Self::XAmtB20Surprise15 => "x_amt_b20_surprise15",
            Self::XSmlB20Acf240 => "x_sml_b20_acf240",
            Self::ZPxRetBk5QtyW1440 => "z_px_ret_bk5_qty_w1440",
            Self::FlMshareTrend720 => "fl_mshare_trend720",
            Self::FlLogcntLead1440 => "fl_logcnt_lead1440",
            Self::XLrgB5Signmean30 => "x_lrg_b5_signmean30",
            Self::Bk5EntD60 => "bk5_ent_d60",
            Self::PxHlSurprise5 => "px_hl_surprise5",
            Self::PxClocD240 => "px_cloc_d240",
            Self::Sr0acedfaabc => "sr_0acedfaabc",
            Self::PxGapLead5 => "px_gap_lead5",
            Self::PxHighLead60 => "px_high_lead60",
            Self::Bk20EntStd5 => "bk20_ent_std5",
            Self::FlSmallTrend720 => "fl_small_trend720",
            Self::XAmtB5Mean5 => "x_amt_b5_mean5",
            Self::PxTwapretSurprise5 => "px_twapret_surprise5",
            Self::Bk20NtlTail240 => "bk20_ntl_tail240",
            Self::PxShadowD240 => "px_shadow_d240",
            Self::Qlib158Min5 => "qlib158_MIN5",
            Self::Qlib158Min10 => "qlib158_MIN10",
            Self::Qlib158Rsv5 => "qlib158_RSV5",
            Self::Qlib158Rsv10 => "qlib158_RSV10",
            Self::Qlib158Qtlu5 => "qlib158_QTLU5",
            Self::Qlib158Qtld5 => "qlib158_QTLD5",
            Self::Qlib360High1 => "qlib360_HIGH1",
            Self::Qlib360Low1 => "qlib360_LOW1",
            Self::Qlib360Vwap2 => "qlib360_VWAP2",
            Self::Qlib158Resi10 => "qlib158_RESI10",
            Self::Qlib158Resi20 => "qlib158_RESI20",
            Self::Qlib158Rank5 => "qlib158_RANK5",
            Self::Qlib158Ksft => "qlib158_KSFT",
            Self::Wq101005 => "wq101_005",
            Self::Wq101009 => "wq101_009",
            Self::Wq101010 => "wq101_010",
            Self::Wq101017 => "wq101_017",
            Self::Wq101018 => "wq101_018",
            Self::Wq101028 => "wq101_028",
            Self::Wq101032 => "wq101_032",
            Self::Wq101035 => "wq101_035",
            Self::Wq101038 => "wq101_038",
            Self::Wq101051 => "wq101_051",
            Self::Gtja191045 => "gtja191_045",
            Self::Gtja191163 => "gtja191_163",
            Self::Gtja191178 => "gtja191_178",
            Self::CnFeaturesTdTi033 => "cn_features_td_ti_033",
            Self::CnFeaturesFactor010 => "cn_features_factor_010",
            Self::CnFeaturesBaseline123 => "cn_features_baseline_123",
            Self::CnFeaturesTrades032 => "cn_features_factor_trades_032",
            Self::CnFeaturesTdMt020 => "cn_features_td_mt_020",
            Self::CnFeaturesTrades005 => "cn_features_factor_trades_005",
            Self::CnFeaturesTrades008 => "cn_features_factor_trades_008",
            Self::CnFeaturesFactor177 => "cn_features_factor_177",
            Self::CnFeaturesTrades038 => "cn_features_factor_trades_038",
            Self::CnFeaturesBaseline191 => "cn_features_baseline_191",
            Self::CnFeaturesFactor004 => "cn_features_factor_004",
            Self::CnFeaturesBaseline194 => "cn_features_baseline_194",
            Self::CnFeaturesTrades022 => "cn_features_factor_trades_022",
            Self::CnFeaturesTdPr016 => "cn_features_td_pr_016",
            Self::CnFeaturesTrades020 => "cn_features_factor_trades_020",
            Self::CnFeaturesBaseline137 => "cn_features_baseline_137",
            Self::Bk20EntTrend60 => "bk20_ent_trend60",
            Self::FlCntAmtPos1440 => "fl_cnt_amt_pos1440",
            Self::Lv4PskewSurprise15 => "lv4_pskew_surprise15",
            Self::Lv4PskewTrend720 => "lv4_pskew_trend720",
            Self::Sr410928effe => "sr_410928effe",
            Self::Sr5af874513a => "sr_5af874513a",
            Self::Sr804f2242eb => "sr_804f2242eb",
            Self::Sr83a6dcf3ec => "sr_83a6dcf3ec",
            Self::Sr9e0f78eea0 => "sr_9e0f78eea0",
            Self::Gtja191191 => "gtja191_191",
            Self::Wq101025 => "wq101_025",
            Self::Wq101095 => "wq101_095",
            Self::CnFeaturesBaseline136 => "cn_features_baseline_136",
            Self::CnFeaturesFactor161 => "cn_features_factor_161",
            Self::CnFeaturesTrades045 => "cn_features_factor_trades_045",
            Self::Bk20CostMean1440 => "bk20_cost_mean1440",
            Self::Bk20QtyAcf240 => "bk20_qty_acf240",
            Self::Bk5QtyTail240 => "bk5_qty_tail240",
            Self::BkMicroSkew1440 => "bk_micro_skew1440",
            Self::BkSpreadCv1440 => "bk_spread_cv1440",
            Self::CPxVwapBk20QtyW60 => "c_px_vwap_bk20_qty_w60",
            Self::CnFeaturesBaseline027 => "cn_features_baseline_027",
            Self::CnFeaturesBaseline110 => "cn_features_baseline_110",
            Self::CnFeaturesBaseline160 => "cn_features_baseline_160",
            Self::CnFeaturesFactor098 => "cn_features_factor_098",
            Self::CnFeaturesFactor124 => "cn_features_factor_124",
            Self::FlCntAmtSignmean360 => "fl_cnt_amt_signmean360",
            Self::FlCntAmtTrend360 => "fl_cnt_amt_trend360",
            Self::FlCntTurn360 => "fl_cnt_turn360",
            Self::FlLnetStdterm601440 => "fl_lnet_stdterm_60_1440",
            Self::FlLnetTrend360 => "fl_lnet_trend360",
            Self::FlMshareMean90 => "fl_mshare_mean90",
            Self::FlMshareTrend1440 => "fl_mshare_trend1440",
            Self::Lv4ImbAcfslow240 => "lv4_imb_acfslow240",
            Self::Lv4ImbPos15 => "lv4_imb_pos15",
            Self::Lv4PskewSigncorr240 => "lv4_pskew_signcorr240",
            Self::Lv4PskewTrend1440 => "lv4_pskew_trend1440",
            Self::Lv4PskewTrend240 => "lv4_pskew_trend240",
            Self::Lv4PskewTrend360 => "lv4_pskew_trend360",
            Self::Lv4PskewUpdown240 => "lv4_pskew_updown240",
            Self::PxCloseDd60 => "px_close_dd60",
            Self::PxGapTrend720 => "px_gap_trend720",
            Self::PxHlTrend90 => "px_hl_trend90",
            Self::PxLowerTrend240 => "px_lower_trend240",
            Self::PxLowerTrend720 => "px_lower_trend720",
            Self::PxShadowMean90 => "px_shadow_mean90",
            Self::PxShadowTail240 => "px_shadow_tail240",
            Self::PxTwapretKurt60 => "px_twapret_kurt60",
            Self::PxVwapretCorr240 => "px_vwapret_corr240",
            Self::Qlib158Kup2 => "qlib158_KUP2",
            Self::Sr3c66c1769e => "sr_3c66c1769e",
            Self::Sr51405c18a8 => "sr_51405c18a8",
            Self::Sr685673cdd0 => "sr_685673cdd0",
            Self::SrCd0fcb8261 => "sr_cd0fcb8261",
            Self::SrCfb6987df5 => "sr_cfb6987df5",
            Self::SrF06219fd08 => "sr_f06219fd08",
            Self::SrFd52a2061a => "sr_fd52a2061a",
        }
    }

    /// A new-library factor of the day frequency.
    pub fn daily(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|factor| factor.name() == name)
    }

    /// A new-library factor of an intraday frequency; daily-only factors
    /// (the previous day's stored column) are not.
    pub fn intraday(name: &str) -> Option<Self> {
        Self::daily(name).filter(|factor| *factor != Self::CnFeaturesFactorTrades018)
    }

    /// Bars of history the first value needs (window, plus the bar before
    /// it for lags and returns).
    pub fn bars(self) -> usize {
        let (kind, op) = self.formula();
        let lagged = usize::from(kind.lagged());
        match op {
            Op::Current => 1 + lagged,
            Op::Mean(w)
            | Op::Skew(w)
            | Op::Trend(w)
            | Op::Positive(w)
            | Op::Tail(w)
            | Op::Std(w)
            | Op::Burst(w)
            | Op::Cv(w)
            | Op::Drawdown(w)
            | Op::SignMean(w)
            | Op::Run(w)
            | Op::Kurt(w)
            | Op::Surprise(w)
            | Op::SumDrawdown(w)
            | Op::Semivar(w) => w + lagged,
            Op::Delta(lag) => lag + 1 + lagged,
            Op::Acf(w) | Op::Turn(w) | Op::Persist(w) | Op::Lead(w) => w + 1 + lagged,
            Op::AcfLag(w, lag) => w + lag + lagged,
            // The close return reaches the bar before the window.
            Op::CorrReturn(w) | Op::SignCorr(w) | Op::UpDown(w) | Op::Impact(w) => {
                w + lagged.max(1)
            }
            Op::CorrWith(other, w) | Op::SurpriseGap(other, w) => {
                w + lagged.max(usize::from(other.lagged()))
            }
            Op::StdTerm(_, long) => long + lagged,
            Op::RunningTail(w) => 2 * w - 1 + lagged,
            Op::Formula(formula) => formula.bars(),
            Op::Session(_) => session::LONGEST,
        }
    }

    /// Calendar days of hourly history that fill the factor window and the
    /// full z-score (120) and quantile (48) windows, at the four hourly bars
    /// a day of a product without night session, with room for holidays.
    pub fn hourly_history_days(self) -> i64 {
        ((self.bars() + 120 + 48) as f64 / 4.0 * 1.6).ceil() as i64
    }

    /// Calendar days of minute history that fill the factor window, a
    /// 60-bar smoothing and the full z-score and quantile windows, at the
    /// 240 minutes a day of an index future, with room for holidays.
    pub fn minute_history_days(self) -> i64 {
        let windows = Windows::MINUTE;
        let bars = self.bars() + 60 + windows.z_window + windows.rank_window;
        (bars as f64 / 240.0 * 1.6).ceil() as i64
    }

    fn formula(self) -> (Atom, Op) {
        use Atom::*;
        match self {
            Self::SrCb388dfcc7 => (ShadowFlow, Op::Current),
            Self::PxOcSigncorr15 => (OpenClose, Op::SignCorr(15)),
            Self::Bk20NtlMean15 => (NotionalImbalance, Op::Mean(15)),
            Self::Lv4PskewSkew5 => (FifthLevelSkew, Op::Skew(5)),
            Self::PxTwapretAcf60 => (TwapReturn, Op::Acf(60)),
            Self::PxMidTrend240 => (MidDeviation, Op::Trend(240)),
            Self::PxMidCorr60 => (MidDeviation, Op::CorrReturn(60)),
            Self::FlLnetTurn5 => (LargeNetShare, Op::Turn(5)),
            Self::Bk5SlopeAcf60 => (SlopeDifference, Op::Acf(60)),
            Self::FlAmtSigncorr240 => (AmountImbalance, Op::SignCorr(240)),
            Self::PxTwapAcf60 => (TwapDeviation, Op::Acf(60)),
            Self::FlLsShareStdterm15_240 => (LargeSmallShare, Op::StdTerm(15, 240)),
            Self::XLrgB5Pos90 => (LargeBookImbalance, Op::Positive(90)),
            Self::FlCntAmtSigncorr15 => (CountAmountImbalance, Op::SignCorr(15)),
            Self::FlLogavgAcf15 => (LogAverage, Op::Acf(15)),
            Self::PxVwapretPersist15 => (VwapReturn, Op::Persist(15)),
            Self::FlLsTail240 => (LargeSmallImbalance, Op::Tail(240)),
            Self::PxUpperMean30 => (UpperShadow, Op::Mean(30)),
            Self::FlLnetTurn15 => (LargeNetShare, Op::Turn(15)),
            Self::Sr2a6f599dd6 => (Sr2a6f599dd6, Op::Current),
            Self::Bk20DistLead5 => (BookDistance, Op::Lead(5)),
            Self::FlMsPos5 => (MediumSmallImbalance, Op::Positive(5)),
            Self::PxLowAcf5 => (LowDeviation, Op::Acf(5)),
            Self::FlLmUpdown15 => (LargeMediumImbalance, Op::UpDown(15)),
            Self::PxClocCorr5 => (CloseLocation, Op::CorrReturn(5)),
            Self::Sr27d9b3f6f1 => (Sr27d9b3f6f1, Op::Current),
            Self::Bk5DistAcf60 => (BookDistance, Op::Acf(60)),
            Self::PBkSpreadPxVwapW60 => (SpreadVwap, Op::Mean(60)),
            Self::SrE79941736f => (VwapTwapGap, Op::Current),
            Self::XLsSlSkew5 => (LargeSmallSlope, Op::Skew(5)),
            Self::Bk5EntAcf15 => (BookEntropy, Op::Acf(15)),
            Self::Bk5SlopeSkew60 => (SlopeDifference, Op::Skew(60)),
            Self::Sr3bb3a5cd63 => (Sr3bb3a5cd63, Op::Current),
            Self::Sr3688a59eea => (Sr3688a59eea, Op::Current),
            Self::Bk5DistCorr15 => (BookDistance, Op::CorrReturn(15)),
            Self::FlLsShareSkew60 => (LargeSmallShare, Op::Skew(60)),
            Self::PxMidCorr240 => (MidDeviation, Op::CorrReturn(240)),
            Self::PxMidAcfslow240 => (MidDeviation, Op::AcfLag(240, 20)),
            Self::FlLogavgStd15 => (LogAverage, Op::Std(15)),
            Self::Bk20NearTurn30 => (NearFar, Op::Turn(30)),
            Self::PxTrSkew15 => (TrueRange, Op::Skew(15)),
            Self::FlLnetSigncorr15 => (LargeNetShare, Op::SignCorr(15)),
            Self::Lv4ImbTurn90 => (FifthLevelImbalance, Op::Turn(90)),
            Self::CPxGapBk20QtyW240 => (GapReturn, Op::CorrWith(QuantityImbalance, 240)),
            Self::XSmlB20Skew60 => (SmallQuantity, Op::Skew(60)),
            Self::FlSnetTail60 => (SmallNetShare, Op::Tail(60)),
            Self::CnFeaturesFactorTrades018 => (PreviousSmallShare, Op::Current),
            Self::XSmlB20Acfslow240 => (SmallQuantity, Op::AcfLag(240, 20)),
            Self::Lv4PskewSkew240 => (FifthLevelSkew, Op::Skew(240)),
            Self::PxTwapretSemivar240 => (TwapReturn, Op::Semivar(240)),
            Self::Bk5SlopeTurn720 => (SlopeDifference, Op::Turn(720)),
            Self::BkMicroUpdown1440 => (Micro, Op::UpDown(1440)),
            Self::XMicVwTrend720 => (MicroVwap, Op::Trend(720)),
            Self::PxTwapretPersist240 => (TwapReturn, Op::Persist(240)),
            Self::PxVwaptwapTail240 => (VwapTwap, Op::Tail(240)),
            Self::PxShadowUpdown240 => (ShadowDifference, Op::UpDown(240)),
            Self::XLrgB5Acf15 => (LargeBookImbalance, Op::Acf(15)),
            Self::PxVwapretAcf1440 => (VwapReturn, Op::Acf(1440)),
            Self::SrC186bc4347 => (SrC186bc4347, Op::Current),
            Self::PxMidTail1440 => (MidDeviation, Op::Tail(1440)),
            Self::CPxGapBk20SlopeW1440 => (GapReturn, Op::CorrWith(SlopeDifference, 1440)),
            Self::PxGapBurst240 => (GapReturn, Op::Burst(240)),
            Self::FlVolAmtAcfslow1440 => (VolumeAmountImbalance, Op::AcfLag(1440, 120)),
            Self::PxLowerCorr1440 => (LowerShadow, Op::CorrReturn(1440)),
            Self::PxBsvwapAcf240 => (BuySellVwap, Op::Acf(240)),
            Self::FlSnetAcfslow240 => (SmallNetShare, Op::AcfLag(240, 20)),
            Self::Bk5LogCorr1440 => (BookLog, Op::CorrReturn(1440)),
            Self::Bk5CostSkew240 => (BookCost, Op::Skew(240)),
            Self::Bk20DistTurn360 => (BookDistance, Op::Turn(360)),
            Self::PxShadowTrend720 => (ShadowDifference, Op::Trend(720)),
            Self::PxVwaptwapCorr1440 => (VwapTwap, Op::CorrReturn(1440)),
            Self::Bk20CostSigncorr1440 => (BookCost, Op::SignCorr(1440)),
            Self::PxGapStdterm60_1440 => (GapReturn, Op::StdTerm(60, 1440)),
            Self::RawVolImpact1440 => (NetVolume, Op::Impact(1440)),
            Self::PxVwapretTurn90 => (VwapReturn, Op::Turn(90)),
            Self::PxHlPos1440 => (RangeMidDeviation, Op::Positive(1440)),
            Self::Lv0PskewTurn360 => (BestLevelSkew, Op::Turn(360)),
            Self::PxMidSigncorr240 => (MidDeviation, Op::SignCorr(240)),
            Self::CPxBodyFlCntW240 => (Body, Op::CorrWith(CountImbalance, 240)),
            Self::Lv4PskewSignmean360 => (FifthLevelSkew, Op::SignMean(360)),
            Self::PxClocTrend720 => (CloseLocation, Op::Trend(720)),
            Self::FlMedSkew1440 => (MediumImbalance, Op::Skew(1440)),
            Self::FlMedRun1440 => (MediumRun, Op::Run(1440)),
            Self::Bk5DistKurt240 => (BookDistance, Op::Kurt(240)),
            Self::Bk5EntTrend90 => (BookEntropy, Op::Trend(90)),
            Self::FlAmtCdd5 => (AmountImbalance, Op::SumDrawdown(5)),
            Self::FlMedTurn90 => (MediumImbalance, Op::Turn(90)),
            Self::FlSnetTrend90 => (SmallNetShare, Op::Trend(90)),
            Self::FlVolAmtAcf1440 => (VolumeAmountImbalance, Op::Acf(1440)),
            Self::PxShadowAcfslow240 => (ShadowDifference, Op::AcfLag(240, 20)),
            Self::PxShadowTrend15 => (ShadowDifference, Op::Trend(15)),
            Self::PxTwapretD1440 => (TwapReturn, Op::Delta(1440)),
            Self::PxVwapretSurprise1440 => (VwapReturn, Op::Surprise(1440)),
            Self::Sr168a5649e1 => (Sr168a5649e1, Op::Current),
            Self::Sr497a159b3e => (Sr497a159b3e, Op::Current),
            Self::Sr5660d133e7 => (Sr5660d133e7, Op::Current),
            Self::Sr67a77f05f3 => (Sr67a77f05f3, Op::Current),
            Self::Sr736c5f258b => (Sr736c5f258b, Op::Current),
            Self::Sr75ca964e39 => (Sr75ca964e39, Op::Current),
            Self::Sr8e82a1335a => (Sr8e82a1335a, Op::Current),
            Self::Sr97c73747f4 => (Sr97c73747f4, Op::Current),
            Self::SrB93c4ab982 => (SrB93c4ab982, Op::Current),
            Self::SrD2e15d6cb5 => (SrD2e15d6cb5, Op::Current),
            Self::SrD381398298 => (SrD381398298, Op::Current),
            Self::SrD3d903ad4d => (SrD3d903ad4d, Op::Current),
            Self::XAmtB20D1440 => (AmountQuantity, Op::Delta(1440)),
            Self::XAmtB20D60 => (AmountQuantity, Op::Delta(60)),
            Self::XAmtB20Surprise15 => (AmountQuantity, Op::Surprise(15)),
            Self::XSmlB20Acf240 => (SmallQuantity, Op::Acf(240)),
            Self::ZPxRetBk5QtyW1440 => (CloseReturn, Op::SurpriseGap(QuantityImbalance, 1440)),
            Self::FlMshareTrend720 => (MediumShare, Op::Trend(720)),
            Self::FlLogcntLead1440 => (LogCount, Op::Lead(1440)),
            Self::XLrgB5Signmean30 => (LargeBookImbalance, Op::SignMean(30)),
            Self::Bk5EntD60 => (BookEntropy, Op::Delta(60)),
            Self::PxHlSurprise5 => (RangeMidDeviation, Op::Surprise(5)),
            Self::PxClocD240 => (CloseLocation, Op::Delta(240)),
            Self::Sr0acedfaabc => (Sr0acedfaabc, Op::Current),
            Self::PxGapLead5 => (GapReturn, Op::Lead(5)),
            Self::PxHighLead60 => (HighDeviation, Op::Lead(60)),
            Self::Bk20EntStd5 => (BookEntropy, Op::Std(5)),
            Self::FlSmallTrend720 => (SmallImbalance, Op::Trend(720)),
            Self::XAmtB5Mean5 => (AmountQuantity, Op::Mean(5)),
            Self::PxTwapretSurprise5 => (TwapReturn, Op::Surprise(5)),
            Self::Bk20NtlTail240 => (NotionalImbalance, Op::RunningTail(240)),
            Self::PxShadowD240 => (ShadowDifference, Op::Delta(240)),
            Self::Qlib158Min5 => (Close, Op::Formula(Formula::LowMin(5))),
            Self::Qlib158Min10 => (Close, Op::Formula(Formula::LowMin(10))),
            Self::Qlib158Rsv5 => (Close, Op::Formula(Formula::Rsv(5))),
            Self::Qlib158Rsv10 => (Close, Op::Formula(Formula::Rsv(10))),
            Self::Qlib158Qtlu5 => (Close, Op::Formula(Formula::CloseQuantile(8))),
            Self::Qlib158Qtld5 => (Close, Op::Formula(Formula::CloseQuantile(2))),
            Self::Qlib360High1 => (Close, Op::Formula(Formula::PreviousHigh)),
            Self::Qlib360Low1 => (Close, Op::Formula(Formula::PreviousLow)),
            Self::Qlib360Vwap2 => (Close, Op::Formula(Formula::SecondVwap)),
            Self::Qlib158Resi10 => (Close, Op::Formula(Formula::Residual(10))),
            Self::Qlib158Resi20 => (Close, Op::Formula(Formula::Residual(20))),
            Self::Qlib158Rank5 => (Close, Op::Formula(Formula::CloseRank5)),
            Self::Qlib158Ksft => (Close, Op::Formula(Formula::CloseShift)),
            Self::Wq101005 => (Close, Op::Formula(Formula::Wq005)),
            Self::Wq101009 => (Close, Op::Formula(Formula::Wq009)),
            Self::Wq101010 => (Close, Op::Formula(Formula::Wq010)),
            Self::Wq101017 => (Close, Op::Formula(Formula::Wq017)),
            Self::Wq101018 => (Close, Op::Formula(Formula::Wq018)),
            Self::Wq101028 => (Close, Op::Formula(Formula::Wq028)),
            Self::Wq101032 => (Close, Op::Formula(Formula::Wq032)),
            Self::Wq101035 => (Close, Op::Formula(Formula::Wq035)),
            Self::Wq101038 => (Close, Op::Formula(Formula::Wq038)),
            Self::Wq101051 => (Close, Op::Formula(Formula::Wq051)),
            Self::Gtja191045 => (Close, Op::Formula(Formula::Gtja045)),
            Self::Gtja191163 => (Close, Op::Formula(Formula::Gtja163)),
            Self::Gtja191178 => (Close, Op::Formula(Formula::Gtja178)),
            Self::CnFeaturesTdTi033 => (Close, Op::Session(Old::TdTi033)),
            Self::CnFeaturesFactor010 => (Close, Op::Session(Old::Factor010)),
            Self::CnFeaturesBaseline123 => (Close, Op::Session(Old::Baseline123)),
            Self::CnFeaturesTrades032 => (Close, Op::Session(Old::Trades032)),
            Self::CnFeaturesTdMt020 => (Close, Op::Session(Old::TdMt020)),
            Self::CnFeaturesTrades005 => (Close, Op::Session(Old::Trades005)),
            Self::CnFeaturesTrades008 => (Close, Op::Session(Old::Trades008)),
            Self::CnFeaturesFactor177 => (Close, Op::Session(Old::Factor177)),
            Self::CnFeaturesTrades038 => (Close, Op::Session(Old::Trades038)),
            Self::CnFeaturesBaseline191 => (Close, Op::Session(Old::Baseline191)),
            Self::CnFeaturesFactor004 => (Close, Op::Session(Old::Factor004)),
            Self::CnFeaturesBaseline194 => (Close, Op::Session(Old::Baseline194)),
            Self::CnFeaturesTrades022 => (Close, Op::Session(Old::Trades022)),
            Self::CnFeaturesTdPr016 => (Close, Op::Session(Old::TdPr016)),
            Self::CnFeaturesTrades020 => (Close, Op::Session(Old::Trades020)),
            Self::CnFeaturesBaseline137 => (Close, Op::Session(Old::Baseline137)),
            Self::Bk20EntTrend60 => (BookEntropy, Op::Trend(60)),
            Self::FlCntAmtPos1440 => (CountAmountImbalance, Op::Positive(1440)),
            Self::Lv4PskewSurprise15 => (FifthLevelSkew, Op::Surprise(15)),
            Self::Lv4PskewTrend720 => (FifthLevelSkew, Op::Trend(720)),
            Self::Sr410928effe => (Sr410928effe, Op::Current),
            Self::Sr5af874513a => (Sr5af874513a, Op::Current),
            Self::Sr804f2242eb => (Sr804f2242eb, Op::Current),
            Self::Sr83a6dcf3ec => (Sr83a6dcf3ec, Op::Current),
            Self::Sr9e0f78eea0 => (Sr9e0f78eea0, Op::Current),
            Self::Gtja191191 => (Close, Op::Formula(Formula::Gtja191)),
            Self::Wq101025 => (Close, Op::Formula(Formula::Wq025)),
            Self::Wq101095 => (Close, Op::Formula(Formula::Wq095)),
            Self::CnFeaturesBaseline136 => (Close, Op::Session(Old::Baseline136)),
            Self::CnFeaturesFactor161 => (Close, Op::Session(Old::Factor161)),
            Self::CnFeaturesTrades045 => (Close, Op::Session(Old::Trades045)),
            Self::Bk20CostMean1440 => (BookCost, Op::Mean(1440)),
            Self::Bk20QtyAcf240 => (QuantityImbalance, Op::Acf(240)),
            Self::Bk5QtyTail240 => (QuantityImbalance, Op::RunningTail(240)),
            Self::BkMicroSkew1440 => (BookMicro, Op::Skew(1440)),
            Self::BkSpreadCv1440 => (Spread, Op::Cv(1440)),
            Self::CPxVwapBk20QtyW60 => (VwapDeviation, Op::CorrWith(QuantityImbalance, 60)),
            Self::CnFeaturesBaseline027 => (Close, Op::Session(Old::Baseline027)),
            Self::CnFeaturesBaseline110 => (Close, Op::Session(Old::Baseline110)),
            Self::CnFeaturesBaseline160 => (Close, Op::Session(Old::Baseline160)),
            Self::CnFeaturesFactor098 => (Close, Op::Session(Old::Factor098)),
            Self::CnFeaturesFactor124 => (Close, Op::Session(Old::Factor124)),
            Self::FlCntAmtSignmean360 => (CountAmountImbalance, Op::SignMean(360)),
            Self::FlCntAmtTrend360 => (CountAmountImbalance, Op::Trend(360)),
            Self::FlCntTurn360 => (CountImbalance, Op::Turn(360)),
            Self::FlLnetStdterm601440 => (LargeNetShare, Op::StdTerm(60, 1440)),
            Self::FlLnetTrend360 => (LargeNetShare, Op::Trend(360)),
            Self::FlMshareMean90 => (MediumShare, Op::Mean(90)),
            Self::FlMshareTrend1440 => (MediumShare, Op::Trend(1440)),
            Self::Lv4ImbAcfslow240 => (FifthLevelQuantity, Op::AcfLag(240, 20)),
            Self::Lv4ImbPos15 => (FifthLevelQuantity, Op::Positive(15)),
            Self::Lv4PskewSigncorr240 => (FifthLevelSkew, Op::SignCorr(240)),
            Self::Lv4PskewTrend1440 => (FifthLevelSkew, Op::Trend(1440)),
            Self::Lv4PskewTrend240 => (FifthLevelSkew, Op::Trend(240)),
            Self::Lv4PskewTrend360 => (FifthLevelSkew, Op::Trend(360)),
            Self::Lv4PskewUpdown240 => (FifthLevelSkew, Op::UpDown(240)),
            Self::PxCloseDd60 => (Close, Op::Drawdown(60)),
            Self::PxGapTrend720 => (GapReturn, Op::Trend(720)),
            Self::PxHlTrend90 => (RangeMidDeviation, Op::Trend(90)),
            Self::PxLowerTrend240 => (LowerShadow, Op::Trend(240)),
            Self::PxLowerTrend720 => (LowerShadow, Op::Trend(720)),
            Self::PxShadowMean90 => (ShadowDifference, Op::Mean(90)),
            Self::PxShadowTail240 => (ShadowDifference, Op::RunningTail(240)),
            Self::PxTwapretKurt60 => (TwapReturn, Op::Kurt(60)),
            Self::PxVwapretCorr240 => (VwapReturn, Op::CorrReturn(240)),
            Self::Qlib158Kup2 => (Close, Op::Formula(Formula::Kup2)),
            Self::Sr3c66c1769e => (Sr3c66c1769e, Op::Current),
            Self::Sr51405c18a8 => (Sr51405c18a8, Op::Current),
            Self::Sr685673cdd0 => (Sr685673cdd0, Op::Current),
            Self::SrCd0fcb8261 => (SrCd0fcb8261, Op::Current),
            Self::SrCfb6987df5 => (SrCfb6987df5, Op::Current),
            Self::SrF06219fd08 => (SrF06219fd08, Op::Current),
            Self::SrFd52a2061a => (SrFd52a2061a, Op::Current),
        }
    }
}

/// `value > bound`, false for NaN.
fn exceeds(value: f64, bound: f64) -> bool {
    value > bound
}

fn finite(value: f64) -> Option<f64> {
    value.is_finite().then_some(value)
}

/// (a - b) / (a + b); empty unless both and the sum are finite and the sum is not 0.
pub fn imbalance(a: f64, b: f64) -> Option<f64> {
    let sum = a + b;
    (a.is_finite() && b.is_finite() && sum.is_finite() && sum != 0.0)
        .then(|| (a - b) / sum)
        .and_then(finite)
}

fn log_ratio(numerator: f64, denominator: f64) -> Option<f64> {
    (numerator.is_finite() && denominator.is_finite() && numerator > 0.0 && denominator > 0.0)
        .then(|| (numerator / denominator).ln())
        .and_then(finite)
}

fn share(part: f64, amount: f64) -> Option<f64> {
    (part.is_finite() && amount.is_finite() && amount != 0.0)
        .then(|| part / amount)
        .and_then(finite)
}

fn deviation(price: f64, reference: f64) -> Option<f64> {
    (price.is_finite() && reference.is_finite() && price > 0.0 && reference > 0.0)
        .then(|| price / reference - 1.0)
        .and_then(finite)
}

/// (upper, lower) shadow ratios; empty when high equals low or a price is not finite.
fn shadows(bar: &Input) -> Option<(f64, f64)> {
    let (open, high, low, close) = (bar.open, bar.high, bar.low, bar.close);
    if ![open, high, low, close].iter().all(|v| v.is_finite()) || high == low {
        return None;
    }
    let range = high - low;
    let upper = finite((high - open.max(close)) / range)?;
    let lower = finite((open.min(close) - low) / range)?;
    Some((upper, lower))
}

/// All five levels on both sides: price finite and positive, quantity finite
/// and non-negative, best ask not below best bid.
fn book_qualified(bar: &Input) -> bool {
    bar.bids.iter().chain(&bar.asks).all(|level| {
        level.price.is_finite() && level.price > 0.0 && level.qty.is_finite() && level.qty >= 0.0
    }) && bar.asks[0].price >= bar.bids[0].price
}

/// Distance of the level's ask above the best mid minus that of its bid below
/// it, both over the mid.
fn level_skew(bar: &Input, level: usize) -> Option<f64> {
    let (bid0, ask0) = (bar.bids[0].price, bar.asks[0].price);
    let (bid, ask) = (bar.bids[level].price, bar.asks[level].price);
    if ![bid0, ask0, bid, ask].iter().all(|p| p.is_finite())
        || bid <= 0.0
        || ask <= 0.0
        || ask0 < bid0
    {
        return None;
    }
    let mid = (bid0 + ask0) / 2.0;
    if !exceeds(mid, 0.0) {
        return None;
    }
    finite((ask - mid) / mid - (mid - bid) / mid)
}

/// Slope of ln(quantity) on the level number over the levels with quantity.
fn depth_slope(levels: &[Level; 5]) -> Option<f64> {
    let points: Vec<(f64, f64)> = levels
        .iter()
        .enumerate()
        .filter(|(_, level)| level.qty.is_finite() && level.qty > 0.0)
        .map(|(x, level)| (x as f64, level.qty.ln()))
        .collect();
    if points.len() < 2 {
        return None;
    }
    let n = points.len() as f64;
    let (sx, sy, sxy, sxx) = points.iter().fold((0.0, 0.0, 0.0, 0.0), |acc, (x, y)| {
        (acc.0 + x, acc.1 + y, acc.2 + x * y, acc.3 + x * x)
    });
    let denominator = n * sxx - sx * sx;
    (denominator != 0.0)
        .then(|| (n * sxy - sx * sy) / denominator)
        .and_then(finite)
}

/// `numerator / denominator`; empty unless both are finite and the
/// denominator is not 0 (the deployment's `safe_div`).
fn safe_div(numerator: f64, denominator: f64) -> Option<f64> {
    (numerator.is_finite() && denominator.is_finite() && denominator != 0.0)
        .then(|| numerator / denominator)
        .and_then(finite)
}

/// `log(1 + |x|)`; `logabs(0) = 0`.
fn logabs(value: f64) -> Option<f64> {
    value
        .is_finite()
        .then(|| value.abs().ln_1p())
        .and_then(finite)
}

/// Spread over the mid of the best bid and ask, on a qualified book.
fn book_spread(bar: &Input) -> Option<f64> {
    if !book_qualified(bar) {
        return None;
    }
    let (bid, ask) = (bar.bids[0].price, bar.asks[0].price);
    safe_div(ask - bid, (bid + ask) / 2.0)
}

/// Quantity imbalance of the five bid and ask levels, on a qualified book.
fn quantity_imbalance(bar: &Input) -> Option<f64> {
    if !book_qualified(bar) {
        return None;
    }
    let total = |levels: &[Level; 5]| levels.iter().map(|l| l.qty).sum::<f64>();
    imbalance(total(&bar.bids), total(&bar.asks))
}

/// Quantity imbalance of one level. Unlike the whole-book atoms it needs only
/// that level's prices and an uncrossed best level.
fn level_imbalance(bar: &Input, level: usize) -> Option<f64> {
    let (bid, ask) = (bar.bids[level], bar.asks[level]);
    if ![bid.price, ask.price]
        .iter()
        .all(|price| price.is_finite() && *price > 0.0)
        || bar.asks[0].price.is_nan()
        || bar.bids[0].price.is_nan()
        || bar.asks[0].price < bar.bids[0].price
    {
        return None;
    }
    imbalance(bid.qty, ask.qty)
}

/// Share of the best levels in the five-level quantity (`bk5_top`).
fn top_share(bar: &Input) -> Option<f64> {
    if !book_qualified(bar) {
        return None;
    }
    let total = |levels: &[Level; 5]| levels.iter().map(|l| l.qty).sum::<f64>();
    safe_div(
        bar.bids[0].qty + bar.asks[0].qty,
        total(&bar.bids) + total(&bar.asks),
    )
}

/// Quantity-weighted level number (0..=4) of one side; empty without quantity.
fn weighted_level(levels: &[Level; 5]) -> Option<f64> {
    let total = levels.iter().map(|l| l.qty).sum::<f64>();
    let weighted = levels
        .iter()
        .enumerate()
        .map(|(i, l)| i as f64 * l.qty)
        .sum::<f64>();
    safe_div(weighted, total)
}

/// (upper, lower) shadow ratios of a bar whose high is above its low.
fn ranged_shadows(bar: &Input) -> Option<(f64, f64)> {
    (bar.high - bar.low > 0.0).then(|| shadows(bar)).flatten()
}

/// Quantity-weighted mean price of one side; empty without quantity.
fn side_price(levels: &[Level; 5]) -> Option<f64> {
    let quantity = levels.iter().map(|l| l.qty).sum::<f64>();
    if !exceeds(quantity, 0.0) {
        return None;
    }
    finite(levels.iter().map(|l| l.price * l.qty).sum::<f64>() / quantity)
}

/// Microprice over the best mid, minus 1, from the best levels alone.
fn micro(bar: &Input) -> Option<f64> {
    let (bid, ask) = (bar.bids[0], bar.asks[0]);
    if ![bid.price, ask.price, bid.qty, ask.qty]
        .iter()
        .all(|v| v.is_finite())
        || bid.price <= 0.0
        || ask.price <= 0.0
        || bid.qty < 0.0
        || ask.qty < 0.0
        || ask.price < bid.price
    {
        return None;
    }
    let mid = (bid.price + ask.price) / 2.0;
    let quantity = bid.qty + ask.qty;
    if !exceeds(mid, 0.0) || !exceeds(quantity, 0.0) {
        return None;
    }
    let price = (ask.price * bid.qty + bid.price * ask.qty) / quantity;
    finite(price / mid - 1.0)
}

fn atom(kind: Atom, bars: &VecDeque<Input>, i: usize) -> Option<f64> {
    let bar = &bars[i];
    let previous = || i.checked_sub(1).map(|j| &bars[j]);
    let value = |kind| atom(kind, bars, i);
    match kind {
        Atom::CloseReturn => log_ratio(bar.close, previous()?.close),
        Atom::ShadowFlow => {
            let (upper, lower) = shadows(bar)?;
            let flow = imbalance(bar.medium_buy, bar.medium_sell)?
                - imbalance(bar.small_buy, bar.small_sell)?;
            finite(-((upper - lower) * flow).powi(2))
        }
        Atom::OpenClose => log_ratio(bar.close, bar.open),
        Atom::NotionalImbalance => {
            if !book_qualified(bar) {
                return None;
            }
            let notional =
                |levels: &[Level; 5]| levels.iter().map(|l| l.price * l.qty).sum::<f64>();
            let (bid, ask) = (notional(&bar.bids), notional(&bar.asks));
            if !exceeds(bid + ask, 0.0) {
                return None;
            }
            imbalance(bid, ask)
        }
        Atom::FifthLevelSkew => level_skew(bar, 4),
        Atom::BestLevelSkew => level_skew(bar, 0),
        Atom::TwapReturn => log_ratio(bar.twap, previous()?.twap),
        Atom::MidDeviation => deviation(bar.close, bar.mid),
        Atom::LargeNetShare => share(bar.net_buy_large, bar.amount),
        Atom::NetVolume => finite(bar.buy_volume - bar.sell_volume),
        Atom::RangeMidDeviation => deviation(0.5 * (bar.high + bar.low), bar.close),
        Atom::Body => {
            let range = bar.high - bar.low;
            exceeds(range, 0.0)
                .then(|| safe_div(bar.close - bar.open, range))
                .flatten()
        }
        Atom::CountImbalance => imbalance(bar.buy_count, bar.sell_count),
        Atom::MediumImbalance => imbalance(bar.medium_buy, bar.medium_sell),
        Atom::MediumRun => (0..=i)
            .map(|j| atom(Atom::MediumImbalance, bars, j))
            .fold(None, next_run),
        Atom::SlopeDifference => {
            if !book_qualified(bar) {
                return None;
            }
            finite(depth_slope(&bar.bids)? - depth_slope(&bar.asks)?)
        }
        Atom::AmountImbalance => imbalance(bar.buy_amount, bar.sell_amount),
        Atom::TwapDeviation => deviation(bar.close, bar.twap),
        Atom::LargeSmallShare => {
            finite(share(bar.large_order, bar.amount)? - share(bar.small_order, bar.amount)?)
        }
        Atom::LargeBookImbalance => {
            let large = imbalance(bar.large_buy, bar.large_sell)?;
            if !book_qualified(bar) {
                return None;
            }
            let quantity = |levels: &[Level; 5]| levels.iter().map(|l| l.qty).sum::<f64>();
            finite(large - imbalance(quantity(&bar.bids), quantity(&bar.asks))?)
        }
        Atom::CountAmountImbalance => finite(
            imbalance(bar.buy_count, bar.sell_count)? - imbalance(bar.buy_amount, bar.sell_amount)?,
        ),
        Atom::LogAverage => {
            let average = bar.avg_amount;
            (average.is_finite() && average > 0.0)
                .then(|| average.ln_1p())
                .and_then(finite)
        }
        Atom::VwapReturn => log_ratio(bar.vwap, previous()?.vwap),
        Atom::LargeSmallImbalance => finite(
            imbalance(bar.large_buy, bar.large_sell)? - imbalance(bar.small_buy, bar.small_sell)?,
        ),
        Atom::UpperShadow => shadows(bar).map(|(upper, _)| upper),
        Atom::MediumSmallImbalance => finite(
            imbalance(bar.medium_buy, bar.medium_sell)? - imbalance(bar.small_buy, bar.small_sell)?,
        ),
        Atom::LargeMediumImbalance => finite(
            imbalance(bar.large_buy, bar.large_sell)? - imbalance(bar.medium_buy, bar.medium_sell)?,
        ),
        Atom::LowDeviation => deviation(bar.close, bar.low),
        Atom::CloseLocation => {
            if ![bar.high, bar.low, bar.close].iter().all(|v| v.is_finite()) {
                return None;
            }
            safe_div(bar.close - bar.low, bar.high - bar.low)
        }
        Atom::SpreadVwap => finite(book_spread(bar)? * deviation(bar.close, bar.vwap)?),
        Atom::VwapTwapGap => finite((safe_div(bar.vwap, bar.twap)? - 1.0).abs()),
        Atom::LargeSmallSlope => {
            let flow = imbalance(bar.large_buy, bar.large_sell)?
                - imbalance(bar.small_buy, bar.small_sell)?;
            if !book_qualified(bar) {
                return None;
            }
            finite(flow - (depth_slope(&bar.bids)? - depth_slope(&bar.asks)?))
        }
        Atom::BookEntropy => {
            if !book_qualified(bar) {
                return None;
            }
            let weights: [f64; 5] = std::array::from_fn(|i| bar.bids[i].qty + bar.asks[i].qty);
            let total = weights.iter().sum::<f64>();
            if !exceeds(total, 0.0) {
                return None;
            }
            let entropy = weights
                .iter()
                .map(|w| w / total)
                .filter(|share| *share > 0.0)
                .map(|share| -share * share.ln())
                .sum::<f64>();
            finite(entropy / 5f64.ln())
        }
        Atom::BookDistance => {
            if !book_qualified(bar) {
                return None;
            }
            finite(weighted_level(&bar.asks)? - weighted_level(&bar.bids)?)
        }
        Atom::NearFar => {
            if !book_qualified(bar) {
                return None;
            }
            let far = |levels: &[Level; 5]| levels[1..].iter().map(|l| l.qty).sum::<f64>();
            let (near_bid, near_ask) = (bar.bids[0].qty, bar.asks[0].qty);
            let (far_bid, far_ask) = (far(&bar.bids), far(&bar.asks));
            if !exceeds(near_bid + near_ask, 0.0) || !exceeds(far_bid + far_ask, 0.0) {
                return None;
            }
            finite(imbalance(near_bid, near_ask)? - imbalance(far_bid, far_ask)?)
        }
        Atom::TrueRange => {
            let previous = previous()?.close;
            if ![bar.high, bar.low, previous].iter().all(|v| v.is_finite()) {
                return None;
            }
            let range = (bar.high - bar.low)
                .max((bar.high - previous).abs())
                .max((bar.low - previous).abs());
            safe_div(range, bar.close)
        }
        Atom::FifthLevelImbalance => {
            if !book_qualified(bar) {
                return None;
            }
            imbalance(bar.bids[4].qty, bar.asks[4].qty)
        }
        Atom::GapReturn => deviation(bar.open, previous()?.close),
        Atom::QuantityImbalance => quantity_imbalance(bar),
        Atom::SmallQuantity => {
            finite(imbalance(bar.small_buy, bar.small_sell)? - quantity_imbalance(bar)?)
        }
        Atom::SmallNetShare => share(bar.net_buy_small, bar.amount),
        Atom::PreviousSmallShare => {
            let previous = previous()?;
            share(previous.small_order, previous.amount)
        }
        Atom::Sr2a6f599dd6 => {
            let vwap = deviation(bar.close, bar.vwap)?;
            let notional = atom(Atom::NotionalImbalance, bars, i)?;
            let large = share(bar.net_buy_large, bar.amount)?;
            let fifth = atom(Atom::FifthLevelSkew, bars, i)?;
            logabs((vwap * notional * large.max(fifth)).powi(2))
        }
        Atom::Sr27d9b3f6f1 => {
            let ratio = safe_div(
                imbalance(bar.large_buy, bar.large_sell)?,
                imbalance(bar.small_buy, bar.small_sell)?,
            )?;
            let distance = atom(Atom::BookDistance, bars, i)?;
            let medium = share(bar.medium_order, bar.amount)?;
            let twap = log_ratio(bar.twap, previous()?.twap)?;
            let value = safe_div(ratio, distance.abs())? * logabs(medium + twap)?;
            value.is_finite().then(|| sign(value))
        }
        Atom::Sr3bb3a5cd63 => {
            let volume = bar.volume;
            let log_volume = (volume.is_finite() && volume > 0.0)
                .then(|| volume.ln_1p())
                .and_then(finite)?;
            let quantity = quantity_imbalance(bar)?;
            safe_div(logabs(log_volume)?.abs().min(quantity), quantity.abs())
        }
        Atom::Sr3688a59eea => {
            let amount = imbalance(bar.buy_amount, bar.sell_amount)?;
            let crossed = amount - quantity_imbalance(bar)?;
            let ratio = safe_div(crossed, share(bar.net_buy_large, bar.amount)?)?;
            let flow = imbalance(bar.large_buy, bar.large_sell)?
                - imbalance(bar.medium_buy, bar.medium_sell)?;
            let value = ratio - flow * book_spread(bar)?;
            value.is_finite().then(|| sign(value).tanh())
        }
        Atom::ShadowDifference => {
            let (upper, lower) = ranged_shadows(bar)?;
            finite(upper - lower)
        }
        Atom::LowerShadow => ranged_shadows(bar).map(|(_, lower)| lower),
        Atom::VwapDeviation => deviation(bar.close, bar.vwap),
        Atom::VwapTwap => deviation(bar.vwap, bar.twap),
        Atom::BuySellVwap => deviation(bar.buy_vwap, bar.sell_vwap),
        Atom::SmallImbalance => imbalance(bar.small_buy, bar.small_sell),
        Atom::VolumeAmountImbalance => finite(
            imbalance(bar.buy_volume, bar.sell_volume)?
                - imbalance(bar.buy_amount, bar.sell_amount)?,
        ),
        Atom::BookCost => {
            if !book_qualified(bar) {
                return None;
            }
            let mid = (bar.bids[0].price + bar.asks[0].price) / 2.0;
            if !exceeds(mid, 0.0) {
                return None;
            }
            let (bid, ask) = (side_price(&bar.bids)?, side_price(&bar.asks)?);
            finite((1.0 - bid / mid) - (ask / mid - 1.0))
        }
        Atom::BookLog => {
            if !book_qualified(bar) {
                return None;
            }
            let total = bar.bids.iter().chain(&bar.asks).map(|l| l.qty).sum::<f64>();
            exceeds(total, 0.0).then(|| total.ln()).and_then(finite)
        }
        Atom::Micro => micro(bar),
        Atom::MicroVwap => finite(micro(bar)? - deviation(bar.close, bar.vwap)?),
        Atom::SrC186bc4347 => {
            let large = atom(Atom::LargeBookImbalance, bars, i)?;
            let small = imbalance(bar.small_buy, bar.small_sell)?;
            let shadow = atom(Atom::ShadowDifference, bars, i)?;
            safe_div(safe_div(large, small)?, shadow)
        }
        Atom::AmountQuantity => {
            finite(imbalance(bar.buy_amount, bar.sell_amount)? - quantity_imbalance(bar)?)
        }
        Atom::Sr168a5649e1 => {
            let cost = value(Atom::BookCost)? - value(Atom::CountImbalance)?;
            let lead = level_imbalance(bar, 0)?.max(share(bar.large_order, bar.amount)?);
            let lead = safe_div(lead, sign(value(Atom::BookEntropy)?))?;
            safe_div(safe_div(-cost, lead)?, value(Atom::LowerShadow)?)
        }
        Atom::Sr497a159b3e => {
            let volume = imbalance(bar.buy_volume, bar.sell_volume)?;
            let book = value(Atom::AmountQuantity)? + value(Atom::BookEntropy)?;
            finite(volume.tanh() - sign(book))
        }
        Atom::Sr5660d133e7 => {
            let edge = level_imbalance(bar, 4)?.min(top_share(bar)?);
            finite(value(Atom::AmountImbalance)? * edge.powi(2))
        }
        Atom::Sr67a77f05f3 => {
            let flow = value(Atom::LargeNetShare)? * imbalance(bar.buy_volume, bar.sell_volume)?;
            let bound = value(Atom::AmountQuantity)?.max(share(bar.net_buy_medium, bar.amount)?);
            let depth = (-top_share(bar)?).min(value(Atom::LowerShadow)?);
            finite(sign(flow - bound).min(depth.powi(2)))
        }
        Atom::Sr736c5f258b => {
            let volume = imbalance(bar.buy_volume, bar.sell_volume)?;
            let range = bar.high - bar.low;
            if !(exceeds(bar.close, 0.0) && range >= 0.0) {
                return None;
            }
            let large = value(Atom::LargeBookImbalance)? + value(Atom::TwapReturn)?;
            let ratio = safe_div(large, logabs(range / bar.close)?)?;
            finite(volume.tanh().min(ratio) * value(Atom::SlopeDifference)?)
        }
        Atom::Sr75ca964e39 => {
            let high = value(Atom::GapReturn)?.max(value(Atom::MediumSmallImbalance)?);
            let low = share(bar.net_buy_medium, bar.amount)?.min(value(Atom::LowerShadow)?);
            finite((high - low) * value(Atom::TwapReturn)?)
        }
        Atom::Sr8e82a1335a => {
            let skew = value(Atom::BestLevelSkew)? - value(Atom::TwapReturn)?;
            finite((-skew).min(value(Atom::TwapDeviation)?))
        }
        Atom::Sr97c73747f4 => {
            if !exceeds(bar.close, 0.0) {
                return None;
            }
            let log_volume = exceeds(bar.volume, 0.0).then(|| bar.volume.ln_1p())?;
            let large = value(Atom::LargeBookImbalance)?.min(finite(log_volume)?);
            finite(value(Atom::BuySellVwap)? - large * value(Atom::TrueRange)?)
        }
        Atom::SrB93c4ab982 => {
            let count = value(Atom::CountAmountImbalance)?.tanh();
            let level = count
                .min(value(Atom::BookLog)?)
                .max(share(bar.small_order, bar.amount)?);
            finite(level * value(Atom::VwapReturn)?)
        }
        Atom::SrD2e15d6cb5 => {
            let flow = value(Atom::AmountImbalance)? - value(Atom::VwapReturn)?;
            let bound = flow.max(value(Atom::BuySellVwap)?);
            finite((value(Atom::BookEntropy)? - bound).powi(2))
        }
        Atom::SrD381398298 => {
            let side = logabs(sign(value(Atom::BuySellVwap)?.tanh()))?;
            let flow = share(bar.medium_order, bar.amount)? + value(Atom::SmallImbalance)?;
            let quantity = quantity_imbalance(bar)?;
            finite(side * (flow * value(Atom::AmountQuantity)? - quantity.powi(2).powi(2)))
        }
        Atom::SrD3d903ad4d => finite(logabs(top_share(bar)?)?.max(value(Atom::AmountQuantity)?)),
        Atom::Open => finite(bar.open),
        Atom::High => finite(bar.high),
        Atom::Low => finite(bar.low),
        Atom::Close => finite(bar.close),
        Atom::Volume => finite(bar.volume),
        Atom::Amount => finite(bar.amount),
        Atom::Vwap => finite(bar.vwap),
        Atom::MediumShare => share(bar.medium_order, bar.amount),
        Atom::LogCount => exceeds(bar.count, 0.0)
            .then(|| bar.count.ln_1p())
            .and_then(finite),
        Atom::HighDeviation => (bar.high >= bar.close)
            .then(|| deviation(bar.high, bar.close))
            .flatten(),
        Atom::Sr0acedfaabc => {
            let large = imbalance(bar.large_buy, bar.large_sell)?;
            let shadow = value(Atom::UpperShadow)? * value(Atom::LargeSmallImbalance)?;
            let calm = large.tanh() - safe_div(value(Atom::TrueRange)?, value(Atom::LogCount)?)?;
            let low = (bar.close >= bar.low).then(|| deviation(bar.close, bar.low))??;
            finite((safe_div(shadow, sign(large))? - calm) * low)
        }
        Atom::Sr410928effe => {
            let large = imbalance(bar.large_buy, bar.large_sell)?;
            logabs((large * value(Atom::FifthLevelSkew)?).tanh())
        }
        Atom::Sr5af874513a => {
            finite((value(Atom::FifthLevelSkew)? * value(Atom::NotionalImbalance)?).abs())
        }
        Atom::Sr804f2242eb => {
            let lead = value(Atom::LargeMediumImbalance)?.max(value(Atom::UpperShadow)?);
            finite(lead * (top_share(bar)? - value(Atom::NotionalImbalance)?).tanh())
        }
        Atom::Sr83a6dcf3ec => {
            let lead = value(Atom::BookEntropy)?.max(value(Atom::GapReturn)?);
            finite(logabs(safe_div(lead, value(Atom::TrueRange)?)?)?.tanh())
        }
        Atom::Sr9e0f78eea0 => {
            let micro = value(Atom::BookMicro)? - value(Atom::VwapDeviation)?;
            let drift = micro + value(Atom::VwapReturn)?;
            let flow = share(bar.net_buy_medium, bar.amount)?.max(drift);
            let side = logabs(value(Atom::BuySellVwap)?.tanh())?;
            safe_div(side, flow).map(|ratio| -ratio)
        }
        Atom::Spread => book_spread(bar),
        Atom::FifthLevelQuantity => level_imbalance(bar, 4),
        Atom::BookMicro => book_qualified(bar).then(|| micro(bar)).flatten(),
        Atom::Sr3c66c1769e => {
            let flow = imbalance(bar.buy_volume, bar.sell_volume)?.max(quantity_imbalance(bar)?);
            safe_div(-value(Atom::SmallImbalance)?, flow).map(sign)
        }
        Atom::Sr51405c18a8 => {
            let near = value(Atom::NearFar)? - value(Atom::BestLevelSkew)?;
            let side = sign(near - value(Atom::LargeSmallImbalance)?);
            finite(side - sign(logabs(value(Atom::SmallQuantity)?)?))
        }
        Atom::Sr685673cdd0 => {
            let entropy = value(Atom::BookEntropy)?;
            let least = value(Atom::BuySellVwap)?.min(value(Atom::BookLog)?);
            finite(least + safe_div(entropy, logabs(entropy)?)?)
        }
        Atom::SrCd0fcb8261 => finite(value(Atom::ShadowDifference)?.max(quantity_imbalance(bar)?)),
        Atom::SrCfb6987df5 => {
            let volume = exceeds(bar.volume, 0.0).then(|| bar.volume.ln_1p())?;
            let gap = value(Atom::CountImbalance)? - value(Atom::ShadowDifference)?;
            let flow = value(Atom::LogCount)? * value(Atom::LargeMediumImbalance)?;
            let pace = (value(Atom::TrueRange)? + value(Atom::SmallImbalance)?).tanh();
            safe_div(
                -value(Atom::BuySellVwap)? + logabs(volume * volume)?,
                gap.min(flow) * pace,
            )
        }
        Atom::SrF06219fd08 => {
            let medium = share(bar.net_buy_medium, bar.amount)?;
            finite(quantity_imbalance(bar)? * (medium - value(Atom::LargeMediumImbalance)?))
        }
        Atom::SrFd52a2061a => finite(sign(value(Atom::VwapReturn)?) * value(Atom::FifthLevelSkew)?),
    }
}

/// The signed run length after a bar of `value`, from that of the bar before
/// it: a zero or missing value ends the run.
fn next_run(previous: Option<f64>, value: Option<f64>) -> Option<f64> {
    let side = sign(value?);
    let previous = previous.filter(|run| sign(*run) == side).unwrap_or(0.0);
    Some(previous + side)
}

/// Per-bar atom values of a bar history, oldest first.
trait Atoms {
    fn count(&self) -> usize;
    fn value(&self, kind: Atom, i: usize) -> Option<f64>;
    /// An old-library factor on the newest bar.
    fn session(&self, kind: Old) -> Option<f64>;
}
impl Atoms for VecDeque<Input> {
    fn count(&self) -> usize {
        self.len()
    }
    fn value(&self, kind: Atom, i: usize) -> Option<f64> {
        atom(kind, self, i)
    }
    fn session(&self, kind: Old) -> Option<f64> {
        let mut session = session::Session::default();
        self.iter().for_each(|bar| session.push(bar));
        session.value(kind)
    }
}

/// The atom over the `length` bars ending `lag` bars before the newest one,
/// oldest first; `None` when the history is shorter or any value is missing.
fn window(kind: Atom, bars: &impl Atoms, length: usize, lag: usize) -> Option<Vec<f64>> {
    let end = bars.count().checked_sub(lag)?;
    let start = end.checked_sub(length)?;
    (start..end).map(|i| bars.value(kind, i)).collect()
}

fn sign(value: f64) -> f64 {
    if value > 0.0 {
        1.0
    } else if value < 0.0 {
        -1.0
    } else {
        0.0
    }
}

pub fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

/// Population variance through raw moments, floored at 0.
fn variance(values: &[f64]) -> f64 {
    let m = mean(values);
    (values.iter().map(|v| v * v).sum::<f64>() / values.len() as f64 - m * m).max(0.0)
}

pub fn correlation(x: &[f64], z: &[f64]) -> Option<f64> {
    let n = x.len() as f64;
    let (mx, mz) = (mean(x), mean(z));
    let vx = x.iter().map(|v| v * v).sum::<f64>() / n - mx * mx;
    let vz = z.iter().map(|v| v * v).sum::<f64>() / n - mz * mz;
    if !(exceeds(vx, TINY) && exceeds(vz, TINY)) {
        return None;
    }
    let cov = x.iter().zip(z).map(|(a, b)| a * b).sum::<f64>() / n - mx * mz;
    finite(cov / (vx * vz).sqrt())
}

/// Covariance of the two over the variance of `flow`.
fn impact(returns: &[f64], flow: &[f64]) -> Option<f64> {
    let n = flow.len() as f64;
    let spread = variance(flow);
    if !exceeds(spread, TINY) {
        return None;
    }
    let cov =
        returns.iter().zip(flow).map(|(r, f)| r * f).sum::<f64>() / n - mean(returns) * mean(flow);
    safe_div(cov, spread)
}

pub fn skew(values: &[f64]) -> Option<f64> {
    let n = values.len() as f64;
    let m1 = mean(values);
    let s2 = values.iter().map(|v| v * v).sum::<f64>() / n;
    let s3 = values.iter().map(|v| v * v * v).sum::<f64>() / n;
    let m2 = s2 - m1 * m1;
    if !exceeds(m2, TINY) {
        return None;
    }
    let m3 = s3 - 3.0 * m1 * s2 + 2.0 * m1.powi(3);
    finite(m3 / m2.powf(1.5))
}

/// Excess kurtosis; empty on a flat window and beyond 1e6.
fn kurtosis(values: &[f64]) -> Option<f64> {
    let n = values.len() as f64;
    let m = mean(values);
    let power = |k: i32| values.iter().map(|v| v.powi(k)).sum::<f64>() / n;
    let m2 = power(2) - m * m;
    if !exceeds(m2, TINY) {
        return None;
    }
    let m4 = power(4) - 4.0 * m * power(3) + 6.0 * m * m * power(2) - 3.0 * m.powi(4);
    finite(m4 / (m2 * m2) - 3.0).filter(|k| k.abs() <= 1e6)
}

/// The newest value's distance from the window mean in population standard
/// deviations; 0 on a flat window.
fn surprise(values: &[f64]) -> Option<f64> {
    let spread = variance(values);
    if !exceeds(spread, TINY) {
        return Some(0.0);
    }
    safe_div(values.last()? - mean(values), spread.sqrt())
}

pub fn trend(values: &[f64]) -> Option<f64> {
    let w = values.len() as f64;
    let centre = (w - 1.0) / 2.0;
    let numerator = values
        .iter()
        .enumerate()
        .map(|(k, y)| (k as f64 - centre) * y)
        .sum::<f64>();
    finite(numerator / (w * (w * w - 1.0) / 12.0))
}

pub fn tail(values: &[f64]) -> Option<f64> {
    let n = values.len() as f64;
    let m = mean(values);
    let m2 = values.iter().map(|v| v * v).sum::<f64>() / n - m * m;
    if !exceeds(m2, TINY) {
        return None;
    }
    let std = m2.sqrt();
    let total = values.iter().map(|v| v * v).sum::<f64>();
    if total == 0.0 {
        return Some(0.0);
    }
    let extreme = values
        .iter()
        .filter(|v| (**v - m).abs() > 2.0 * std)
        .map(|v| v * v)
        .sum::<f64>();
    finite(extreme / total)
}

/// `tail` with every bar held against its own trailing window; a bar whose
/// window is incomplete or flat counts as ordinary.
fn running_tail(kind: Atom, bars: &impl Atoms, w: usize) -> Option<f64> {
    let current = window(kind, bars, w, 0)?;
    if !exceeds(variance(&current), TINY) {
        return None;
    }
    let count = bars.count();
    let start = count.saturating_sub(2 * w - 1);
    let values: Vec<_> = (start..count).map(|i| bars.value(kind, i)).collect();
    let n = w as f64;
    // Rolling count, sum and sum of squares of the finite values.
    let (mut held, mut sum, mut square) = (0usize, 0.0, 0.0);
    let (mut extreme, mut total) = (0.0, 0.0);
    for (i, value) in values.iter().enumerate() {
        if let Some(v) = value {
            held += 1;
            sum += v;
            square += v * v;
        }
        if let Some(v) = i.checked_sub(w).and_then(|j| values[j]) {
            held -= 1;
            sum -= v;
            square -= v * v;
        }
        let Some(v) = value.filter(|_| i + w >= values.len()) else {
            continue;
        };
        total += v * v;
        let m = sum / n;
        let spread = square / n - m * m;
        if held == w && spread > 0.0 && (v - m).abs() > 2.0 * spread.sqrt() {
            extreme += v * v;
        }
    }
    if total == 0.0 {
        return Some(0.0);
    }
    finite(extreme / total)
}

fn evaluate(factor: Factor, bars: &impl Atoms) -> Option<f64> {
    let (kind, op) = factor.formula();
    match op {
        Op::Current => bars.value(kind, bars.count().checked_sub(1)?),
        Op::Mean(w) => finite(mean(&window(kind, bars, w, 0)?)),
        Op::Skew(w) => skew(&window(kind, bars, w, 0)?),
        Op::Acf(w) => {
            // y_t and y_{t-1} both finite on every bar: W + 1 consecutive values.
            let values = window(kind, bars, w + 1, 0)?;
            correlation(&values[1..], &values[..w])
        }
        Op::Trend(w) => trend(&window(kind, bars, w, 0)?),
        Op::CorrReturn(w) => correlation(
            &window(kind, bars, w, 0)?,
            &window(Atom::CloseReturn, bars, w, 0)?,
        ),
        Op::SignCorr(w) => {
            let signs: Vec<f64> = window(kind, bars, w, 0)?.into_iter().map(sign).collect();
            correlation(&signs, &window(Atom::CloseReturn, bars, w, 0)?)
        }
        Op::Turn(w) => {
            let values = window(kind, bars, w + 1, 0)?;
            let flips = values
                .windows(2)
                .filter(|pair| sign(pair[1]) != sign(pair[0]))
                .count();
            Some(flips as f64 / w as f64)
        }
        Op::Positive(w) => {
            let values = window(kind, bars, w, 0)?;
            Some(values.iter().filter(|v| **v > 0.0).count() as f64 / w as f64)
        }
        Op::StdTerm(short, long) => {
            let values = window(kind, bars, long, 0)?;
            let long_std = variance(&values).sqrt();
            if !exceeds(long_std, TINY) {
                return None;
            }
            finite(variance(&values[long - short..]).sqrt() / long_std)
        }
        Op::Tail(w) => tail(&window(kind, bars, w, 0)?),
        Op::RunningTail(w) => running_tail(kind, bars, w),
        Op::Lead(w) => correlation(
            &window(kind, bars, w, 1)?,
            &window(Atom::CloseReturn, bars, w, 0)?,
        ),
        Op::AcfLag(w, lag) => {
            let values = window(kind, bars, w + lag, 0)?;
            correlation(&values[lag..], &values[..w])
        }
        Op::Std(w) => finite(variance(&window(kind, bars, w, 0)?).sqrt()),
        Op::UpDown(w) => {
            let values = window(kind, bars, w, 0)?;
            let start = bars.count() - w;
            let (mut up, mut down) = (Vec::new(), Vec::new());
            for (k, value) in values.into_iter().enumerate() {
                // A zero or missing return takes its slot on neither side.
                match bars.value(Atom::CloseReturn, start + k) {
                    Some(r) if r > 0.0 => up.push(value),
                    Some(r) if r < 0.0 => down.push(value),
                    _ => {}
                }
            }
            let least = 3.max(w / 10);
            if up.len() < least || down.len() < least {
                return None;
            }
            finite(mean(&up) - mean(&down))
        }
        Op::CorrWith(other, w) => {
            correlation(&window(kind, bars, w, 0)?, &window(other, bars, w, 0)?)
        }
        Op::Persist(w) => {
            let values = window(kind, bars, w, 0)?;
            // The leftmost pair reaches the bar before the window, which may be missing.
            let before = bars
                .count()
                .checked_sub(w + 1)
                .and_then(|i| bars.value(kind, i));
            let (mut same, mut pairs) = (0usize, 0usize);
            for (k, value) in values.iter().enumerate() {
                let earlier = if k == 0 { before } else { Some(values[k - 1]) };
                let Some(earlier) = earlier else { continue };
                let (a, b) = (sign(*value), sign(earlier));
                if a != 0.0 && b != 0.0 {
                    pairs += 1;
                    same += usize::from(a == b);
                }
            }
            if pairs < 3.max(w / 5) {
                return None;
            }
            Some(same as f64 / pairs as f64)
        }
        Op::SignMean(w) => {
            let values = window(kind, bars, w, 0)?;
            Some(values.into_iter().map(sign).sum::<f64>() / w as f64)
        }
        Op::Run(w) => {
            let runs = window(kind, bars, w, 0)?;
            let side = |sign: f64| {
                let lengths = runs.iter().map(|run| run * sign).filter(|run| *run > 0.0);
                let (count, sum) = lengths.fold((0usize, 0.0), |(n, s), run| (n + 1, s + run));
                (count > 0).then(|| sum / count as f64)
            };
            let (buy, sell) = (side(1.0), side(-1.0));
            if buy.is_none() && sell.is_none() {
                return None;
            }
            finite(buy.unwrap_or(0.0) - sell.unwrap_or(0.0))
        }
        Op::Kurt(w) => kurtosis(&window(kind, bars, w, 0)?),
        Op::Delta(lag) => {
            let last = bars.count().checked_sub(1)?;
            finite(bars.value(kind, last)? - bars.value(kind, last.checked_sub(lag)?)?)
        }
        Op::Surprise(w) => surprise(&window(kind, bars, w, 0)?),
        Op::Cv(w) => {
            let values = window(kind, bars, w, 0)?;
            let m = mean(&values);
            (m.abs() > 1e-12)
                .then(|| variance(&values).sqrt() / m)
                .and_then(finite)
        }
        Op::Drawdown(w) => {
            let values = window(kind, bars, w, 0)?;
            let peak = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
            exceeds(peak, 0.0)
                .then(|| values[w - 1] / peak - 1.0)
                .and_then(finite)
        }
        Op::SurpriseGap(other, w) => {
            finite(surprise(&window(kind, bars, w, 0)?)? - surprise(&window(other, bars, w, 0)?)?)
        }
        Op::SumDrawdown(w) => {
            // The sum's fall from each earlier bar of the window to the newest.
            let falls = window(kind, bars, w, 0)?;
            let (_, lowest) = falls[1..].iter().rev().fold((0.0, 0.0f64), |acc, v| {
                let sum: f64 = acc.0 + v;
                (sum, acc.1.min(sum))
            });
            finite(lowest)
        }
        Op::Impact(w) => impact(
            &window(Atom::CloseReturn, bars, w, 0)?,
            &window(kind, bars, w, 0)?,
        ),
        Op::Formula(formula) => formula::evaluate(formula, bars),
        Op::Session(kind) => bars.session(kind),
        Op::Burst(w) => {
            let values = window(kind, bars, w, 0)?;
            let rising = values.iter().filter(|v| **v > 0.0).sum::<f64>();
            let falling = values.iter().filter(|v| **v < 0.0).map(|v| -v).sum::<f64>();
            safe_div(rising - falling, rising + falling)
        }
        Op::Semivar(w) => {
            let values = window(kind, bars, w, 0)?;
            let n = values.len() as f64;
            let square = |keep: fn(f64) -> bool| {
                values
                    .iter()
                    .map(|&v| if keep(v) { v * v } else { 0.0 })
                    .sum::<f64>()
                    / n
            };
            safe_div(square(|v| v > 0.0), square(|v| v < 0.0))
        }
    }
}

/// The bar history of one product at one frequency, as every atom's value
/// per bar. Each bar's atoms are computed once, when it arrives (with the
/// bar before it still at hand), so long windows only read stored values.
#[derive(Clone, Default)]
pub struct Series {
    atoms: VecDeque<[Option<f64>; Atom::ALL.len()]>,
    /// The newest bar, which the next bar's lagged atoms read.
    last: Option<Input>,
    session: session::Session,
}
impl Series {
    pub fn push(&mut self, bar: Input) {
        self.session.push(&bar);
        let pair: VecDeque<Input> = self.last.take().into_iter().chain([bar]).collect();
        let i = pair.len() - 1;
        let mut atoms = Atom::ALL.map(|kind| atom(kind, &pair, i));
        // A run reaches back past the pair, and past the kept bars.
        let previous = self
            .atoms
            .back()
            .and_then(|before| before[Atom::MediumRun as usize]);
        atoms[Atom::MediumRun as usize] = next_run(previous, atoms[Atom::MediumImbalance as usize]);
        self.atoms.push_back(atoms);
        if self.atoms.len() > KEPT_BARS {
            self.atoms.pop_front();
        }
        self.last = pair.into_iter().next_back();
    }
    /// The factor's raw value on the newest bar.
    pub fn value(&self, factor: Factor) -> Option<f64> {
        evaluate(factor, self)
    }
}
impl Atoms for Series {
    fn count(&self) -> usize {
        self.atoms.len()
    }
    fn value(&self, kind: Atom, i: usize) -> Option<f64> {
        self.atoms[i][kind as usize]
    }
    fn session(&self, kind: Old) -> Option<f64> {
        self.session.value(kind)
    }
}

/// The z-score and quantile windows of a frequency, in its own bars, each
/// with the fewest valid values it needs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Windows {
    pub z_window: usize,
    pub z_min: usize,
    pub rank_window: usize,
    pub rank_min: usize,
    /// z-scores this close to the current one count as at or below it.
    pub tie: f64,
}
impl Windows {
    /// Hourly and daily research: z-score 120 (60), quantile 48 (24).
    pub const HOUR: Self = Self {
        z_window: 120,
        z_min: 60,
        rank_window: 48,
        rank_min: 24,
        tie: TIE,
    };
    /// 1-minute lists: z-score and quantile 2880 (1440). Binary and other
    /// discrete factors repeat z-scores up to rounding, so ties need a
    /// tolerance; it stays far below hourly because `sr_c186bc4347` z-scores
    /// really drift by less than 1e-9 bar to bar.
    pub const MINUTE: Self = Self {
        z_window: 2880,
        z_min: 1440,
        rank_window: 2880,
        rank_min: 1440,
        tie: 1e-12,
    };
}

/// Hourly and daily z-scores this close count as equal. Mathematically equal
/// z-scores (a discrete factor whose window repeats) differ in the last bits
/// depending on summation order; without a tolerance their tie would be
/// decided by rounding.
const TIE: f64 = 1e-9;

/// Inclusive rolling quantile of the z-score: the share of the window's
/// finite values at or below the current one; empty below the minimum count
/// or without a current value. The default is the hourly 48 (24).
#[derive(Clone)]
pub struct Ranks {
    window: VecDeque<Option<f64>>,
    length: usize,
    min: usize,
    tie: f64,
}
impl Default for Ranks {
    fn default() -> Self {
        Self::new(Windows::HOUR)
    }
}
impl Ranks {
    pub fn new(windows: Windows) -> Self {
        Self {
            window: VecDeque::with_capacity(windows.rank_window),
            length: windows.rank_window,
            min: windows.rank_min,
            tie: windows.tie,
        }
    }
    pub fn observe(&mut self, z: Option<f64>) -> Option<f64> {
        let z = z.filter(|v| v.is_finite());
        if self.window.len() == self.length {
            self.window.pop_front();
        }
        self.window.push_back(z);
        let current = z?;
        let (mut count, mut below) = (0usize, 0usize);
        for value in self.window.iter().flatten() {
            count += 1;
            below += usize::from(*value <= current + self.tie);
        }
        if count < self.min {
            return None;
        }
        Some(below as f64 / count as f64)
    }
}

/// Right-aligned rolling mean of a raw factor over its smoothing window,
/// skipping missing values, with at least half the window (rounded down)
/// valid. A window of 1 passes the raw value through.
#[derive(Clone)]
pub struct Smoother {
    window: VecDeque<Option<f64>>,
    length: usize,
}
impl Smoother {
    pub fn new(length: usize) -> Self {
        Self {
            window: VecDeque::with_capacity(length),
            length: length.max(1),
        }
    }
    pub fn observe(&mut self, raw: Option<f64>) -> Option<f64> {
        let raw = raw.filter(|v| v.is_finite());
        if self.length == 1 {
            return raw;
        }
        if self.window.len() == self.length {
            self.window.pop_front();
        }
        self.window.push_back(raw);
        let (mut count, mut sum) = (0usize, 0.0);
        for value in self.window.iter().flatten() {
            count += 1;
            sum += value;
        }
        (count > 0 && count >= self.length / 2)
            .then(|| sum / count as f64)
            .and_then(finite)
    }
}

const NQ_WINDOW: usize = 120;
const NQ_MIN: usize = 60;

/// Linear-interpolation quantile of sorted values (numpy's default).
fn quantile_linear(sorted: &[f64], q: f64) -> Option<f64> {
    let last = sorted.len().checked_sub(1)?;
    let h = last as f64 * q.clamp(0.0, 1.0);
    let (lo, hi) = (h.floor() as usize, h.ceil() as usize);
    Some(sorted[lo] + (h - lo as f64) * (sorted[hi] - sorted[lo]))
}

/// One bar's NQ inputs: the change from the window low and high and the
/// distributions of both over the last 120 valid samples.
#[derive(Clone, Debug, PartialEq)]
pub struct NqState {
    pub up: f64,
    pub down: f64,
    ups: Vec<f64>,
    downs: Vec<f64>,
}
impl NqState {
    /// Long gate: the rise from the low is at least its `long` quantile;
    /// short gate: the fall from the high is at most its `short` quantile.
    pub fn gates(&self, long: f64, short: f64) -> (bool, bool) {
        let ready = self.ups.len() >= NQ_MIN && self.downs.len() >= NQ_MIN;
        let long_open = ready && quantile_linear(&self.ups, long).is_some_and(|q| self.up >= q);
        let short_open =
            ready && quantile_linear(&self.downs, short).is_some_and(|q| self.down <= q);
        (long_open, short_open)
    }
}

/// NQ on the HFQ close: the window holds the last 120 valid closes (an
/// invalid price takes no slot); fewer than 60 close both gates.
#[derive(Clone, Default)]
pub struct CloseNq {
    closes: VecDeque<f64>,
    ups: VecDeque<f64>,
    downs: VecDeque<f64>,
}
impl CloseNq {
    /// Observes one bar's close; `None` (both gates closed) when it is invalid
    /// or the window is still short.
    pub fn observe(&mut self, close: f64) -> Option<NqState> {
        if !(close.is_finite() && close > 0.0) {
            return None;
        }
        if self.closes.len() == NQ_WINDOW {
            self.closes.pop_front();
        }
        self.closes.push_back(close);
        if self.closes.len() < NQ_MIN {
            return None;
        }
        let low = self.closes.iter().copied().fold(f64::INFINITY, f64::min);
        let high = self
            .closes
            .iter()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max);
        let up = finite((close - low) / low)?;
        let down = finite((close - high) / high)?;
        for (window, value) in [(&mut self.ups, up), (&mut self.downs, down)] {
            if window.len() == NQ_WINDOW {
                window.pop_front();
            }
            window.push_back(value);
        }
        let sorted = |values: &VecDeque<f64>| {
            let mut values: Vec<f64> = values.iter().copied().collect();
            values.sort_by(f64::total_cmp);
            values
        };
        Some(NqState {
            up,
            down,
            ups: sorted(&self.ups),
            downs: sorted(&self.downs),
        })
    }
}

/// Hysteresis of one pre-signed factor: close below `close_long` / above
/// `close_short` first, then open above `open_long` / below `open_short`
/// through an open gate. A missing quantile keeps the position.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Thresholds {
    pub open_long: f64,
    pub open_short: f64,
    pub close_long: f64,
    pub close_short: f64,
}
impl Thresholds {
    pub const RESEARCH: Self = Self {
        open_long: 0.9,
        open_short: 0.1,
        close_long: 0.3,
        close_short: 0.7,
    };
    pub fn next(&self, current: i8, quantile: Option<f64>, gates: (bool, bool)) -> i8 {
        let Some(q) = quantile else {
            return current;
        };
        let mut position = current.signum();
        if (position > 0 && q < self.close_long) || (position < 0 && q > self.close_short) {
            position = 0;
        }
        if position == 0 {
            if q > self.open_long && gates.0 {
                position = 1;
            } else if q < self.open_short && gates.1 {
                position = -1;
            }
        }
        position
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bars(values: impl IntoIterator<Item = Input>) -> VecDeque<Input> {
        values.into_iter().collect()
    }
    fn close_bar(close: f64) -> Input {
        Input {
            close,
            ..Input::default()
        }
    }

    #[test]
    fn names_round_trip_and_trades_018_is_daily_only() {
        for factor in Factor::ALL {
            assert_eq!(Factor::daily(factor.name()), Some(factor));
        }
        assert_eq!(Factor::daily("factor_trades_018"), None);
        assert_eq!(
            Factor::daily("cn_features_factor_trades_018"),
            Some(Factor::CnFeaturesFactorTrades018)
        );
        assert_eq!(Factor::intraday("cn_features_factor_trades_018"), None);
        // The previous bar's small share: the first bar has none.
        let two = bars([
            Input {
                small_order: 2.0,
                amount: 8.0,
                ..Input::default()
            },
            Input {
                small_order: 1.0,
                amount: 10.0,
                ..Input::default()
            },
        ]);
        assert_eq!(atom(Atom::PreviousSmallShare, &two, 1), Some(0.25));
        assert_eq!(atom(Atom::PreviousSmallShare, &two, 0), None);
        assert_eq!(
            Factor::intraday("px_mid_trend240"),
            Some(Factor::PxMidTrend240)
        );
        assert_eq!(Factor::daily("baseline_037"), None);
    }

    #[test]
    fn index_corr07_atoms_and_operators() {
        let level = |price: f64| Level { price, qty: 1.0 };
        let mut bar = Input {
            open: 10.0,
            high: 12.0,
            low: 8.0,
            close: 11.0,
            buy_count: 3.0,
            sell_count: 1.0,
            buy_volume: 7.0,
            sell_volume: 9.0,
            ..Input::default()
        };
        bar.bids[0] = level(10.0);
        bar.asks[0] = level(10.2);
        let one = |bar: &Input, kind| atom(kind, &bars([bar.clone()]), 0);
        assert_eq!(one(&bar, Atom::NetVolume), Some(-2.0));
        assert_eq!(one(&bar, Atom::Body), Some(0.25));
        assert_eq!(one(&bar, Atom::CountImbalance), Some(0.5));
        assert_eq!(one(&bar, Atom::RangeMidDeviation), Some(10.0 / 11.0 - 1.0));
        // Only rounding is left on the best level; the other levels may be missing.
        assert!(one(&bar, Atom::BestLevelSkew).unwrap().abs() < 1e-15);
        assert_eq!(one(&bar, Atom::FifthLevelSkew), None);
        bar.high = 8.0;
        assert_eq!(one(&bar, Atom::Body), None);
        bar.bids[0] = level(10.4);
        assert_eq!(one(&bar, Atom::BestLevelSkew), None);

        // return = 2 * flow + 1: the regression slope is 2.
        let flow = [1.0, -2.0, 4.0, 0.0];
        let returns = flow.map(|f| 2.0 * f + 1.0);
        assert!((impact(&returns, &flow).unwrap() - 2.0).abs() < 1e-12);
        assert_eq!(impact(&returns, &[3.0; 4]), None);

        assert_eq!(Factor::RawVolImpact1440.bars(), 1441);
        assert_eq!(Factor::PxVwapretTurn90.bars(), 92);
        assert_eq!(Factor::PxHlPos1440.bars(), 1440);
        assert_eq!(Factor::CPxBodyFlCntW240.bars(), 240);
        assert_eq!(Factor::Lv4PskewSignmean360.bars(), 360);
    }

    #[test]
    fn medium_runs_keep_their_length_across_the_window_edge() {
        let flow = |sign: i32| Input {
            medium_buy: f64::from(2 + sign),
            medium_sell: 2.0,
            ..Input::default()
        };
        let runs = |signs: &[i32]| {
            let mut series = Series::default();
            let direct = bars(signs.iter().map(|s| flow(*s)));
            for bar in &direct {
                series.push(bar.clone());
            }
            let cached: Vec<_> = (0..signs.len())
                .map(|i| Atoms::value(&series, Atom::MediumRun, i))
                .collect();
            for (i, value) in cached.iter().enumerate() {
                assert_eq!(*value, atom(Atom::MediumRun, &direct, i));
            }
            cached.into_iter().flatten().collect::<Vec<_>>()
        };
        assert_eq!(
            runs(&[1, 1, -1, -1, -1, 0, -1, 1]),
            [1.0, 2.0, -1.0, -2.0, -3.0, 0.0, -1.0, 1.0]
        );
        // 2000 buys, longer than the kept bars, then 40 sells: the window holds
        // buy lengths 601..=2000 and sell lengths 1..=40.
        let mut series = Series::default();
        for i in 0..2040 {
            series.push(flow(if i < 2000 { 1 } else { -1 }));
        }
        let expected = (601.0 + 2000.0) / 2.0 - 41.0 / 2.0;
        let value = Series::value(&series, Factor::FlMedRun1440).unwrap();
        assert!((value - expected).abs() < 1e-9);
        // Only zero imbalances: neither side has a length.
        let mut zero = Series::default();
        for _ in 0..1440 {
            zero.push(flow(0));
        }
        assert_eq!(Series::value(&zero, Factor::FlMedRun1440), None);
        // One buy: the empty sell side counts 0.
        zero.push(flow(1));
        assert_eq!(Series::value(&zero, Factor::FlMedRun1440), Some(1.0));
        // A missing bar voids the window and ends the run.
        zero.push(Input::default());
        assert_eq!(Series::value(&zero, Factor::FlMedRun1440), None);
        assert_eq!(next_run(Some(3.0), None), None);
        assert_eq!(next_run(None, Some(0.5)), Some(1.0));
    }

    #[test]
    fn history_covers_the_longest_window() {
        assert_eq!(Factor::PxMidTrend240.bars(), 240);
        assert_eq!(Factor::FlAmtSigncorr240.bars(), 241);
        assert_eq!(Factor::PxTwapretAcf60.bars(), 62);
        assert_eq!(Factor::PxVwapretPersist15.bars(), 17);
        assert_eq!(Factor::FlAmtSigncorr240.hourly_history_days(), 164);
        assert!(Factor::Lv4PskewSkew5.hourly_history_days() <= 120);
        // The hourly and daily lists (all within 260 bars).
        let longest = Factor::ALL
            .iter()
            .filter(|f| f.bars() <= 260)
            .map(|f| f.hourly_history_days())
            .max();
        assert!(longest <= Some(240));
        // The index 1-minute list: 1440 + 120 lag, 60 smoothing, 2880 z, 2880 quantile.
        assert_eq!(Factor::FlVolAmtAcfslow1440.bars(), 1560);
        assert_eq!(Factor::PxGapStdterm60_1440.bars(), 1441);
        assert_eq!(Factor::FlVolAmtAcfslow1440.minute_history_days(), 50);
    }

    #[test]
    fn moments_follow_the_population_formulas() {
        let y = [1.0, 2.0, 4.0, 8.0, 16.0];
        let n = 5.0;
        let m = y.iter().sum::<f64>() / n;
        let m2 = y.iter().map(|v| (v - m).powi(2)).sum::<f64>() / n;
        let m3 = y.iter().map(|v| (v - m).powi(3)).sum::<f64>() / n;
        assert!((skew(&y).unwrap() - m3 / m2.powf(1.5)).abs() < 1e-12);
        assert_eq!(skew(&[3.0; 5]), None);
        // Slope of y on k.
        assert!((trend(&[1.0, 3.0, 5.0, 7.0]).unwrap() - 2.0).abs() < 1e-12);
        let x = [1.0, 2.0, 3.0, 4.0];
        assert!((correlation(&x, &[2.0, 4.0, 6.0, 8.0]).unwrap() - 1.0).abs() < 1e-12);
        assert!((correlation(&x, &[8.0, 6.0, 4.0, 2.0]).unwrap() + 1.0).abs() < 1e-12);
        assert_eq!(correlation(&x, &[1.0; 4]), None);
    }

    #[test]
    fn tail_counts_squares_beyond_two_population_deviations() {
        let mut y = vec![0.0; 19];
        y.push(10.0);
        // mean 0.5, std ~2.18: only 10 is beyond 2 std.
        assert!((tail(&y).unwrap() - 1.0).abs() < 1e-12);
        let flat = [1.0, -1.0, 1.0, -1.0];
        assert_eq!(tail(&flat), Some(0.0));
        assert_eq!(tail(&[2.0; 4]), None);
    }

    #[test]
    fn signcorr_and_returns_need_every_bar() {
        // px_oc_signcorr15: sign(ln C/O) against ln(C_t/C_{t-1}).
        let mut inputs = Vec::new();
        let mut expected_x = Vec::new();
        let mut expected_r = Vec::new();
        let mut previous_close = 100.0;
        inputs.push(Input {
            open: 100.0,
            close: previous_close,
            ..Input::default()
        });
        for i in 0..15 {
            let open = 100.0 + i as f64;
            let close = open
                + if i % 3 == 0 {
                    -1.5
                } else {
                    0.7 + i as f64 * 0.1
                };
            inputs.push(Input {
                open,
                close,
                ..Input::default()
            });
            expected_x.push(sign((close / open).ln()));
            expected_r.push((close / previous_close).ln());
            previous_close = close;
        }
        let mut series = Series::default();
        for bar in &inputs {
            series.push(bar.clone());
        }
        let value = series.value(Factor::PxOcSigncorr15).unwrap();
        assert!((value - correlation(&expected_x, &expected_r).unwrap()).abs() < 1e-12);
        // Without the bar before the window, the first return is missing.
        let mut short = Series::default();
        for bar in inputs.iter().skip(1) {
            short.push(bar.clone());
        }
        assert_eq!(short.value(Factor::PxOcSigncorr15), None);
    }

    #[test]
    fn acf_turn_and_persist_reach_one_bar_before_the_window() {
        let vwaps = [
            100.0, 101.0, 102.0, 101.0, 103.0, 104.0, 104.0, 103.0, 105.0, 106.0, 105.0, 107.0,
            108.0, 109.0, 108.0, 110.0, 111.0,
        ];
        let series = bars(vwaps.iter().map(|v| Input {
            vwap: *v,
            ..Input::default()
        }));
        let returns: Vec<f64> = vwaps.windows(2).map(|w| (w[1] / w[0]).ln()).collect();
        // 16 returns: persist15 uses the last 15 plus the one before.
        let pairs: Vec<(f64, f64)> = returns
            .windows(2)
            .map(|w| (sign(w[0]), sign(w[1])))
            .filter(|(a, b)| *a != 0.0 && *b != 0.0)
            .collect();
        let same = pairs.iter().filter(|(a, b)| a == b).count();
        let value = evaluate(Factor::PxVwapretPersist15, &series).unwrap();
        assert!((value - same as f64 / pairs.len() as f64).abs() < 1e-12);

        // fl_lnet_turn5 needs six finite values; flips over five, divided by 5.
        let shares = [0.1, -0.2, -0.1, 0.0, 0.3, 0.2];
        let series = bars(shares.iter().map(|s| Input {
            net_buy_large: *s,
            amount: 1.0,
            ..Input::default()
        }));
        // sign changes: + -> - , - -> - , - -> 0, 0 -> +, + -> +  = 3
        assert_eq!(evaluate(Factor::FlLnetTurn5, &series), Some(0.6));
        let short = bars(series.iter().skip(1).cloned());
        assert_eq!(evaluate(Factor::FlLnetTurn5, &short), None);
    }

    #[test]
    fn book_atoms_follow_the_document() {
        let mut bar = Input::default();
        for i in 0..5 {
            bar.bids[i] = Level {
                price: 100.0 - i as f64,
                qty: 10.0 * (i + 1) as f64,
            };
            bar.asks[i] = Level {
                price: 101.0 + i as f64,
                qty: 5.0 * (i + 1) as f64,
            };
        }
        let series = bars([bar.clone()]);
        let notional = |levels: &[Level; 5]| levels.iter().map(|l| l.price * l.qty).sum::<f64>();
        let expected = imbalance(notional(&bar.bids), notional(&bar.asks)).unwrap();
        assert!((atom(Atom::NotionalImbalance, &series, 0).unwrap() - expected).abs() < 1e-12);
        let mid = 100.5;
        let skew = (105.0 - mid) / mid - (mid - 96.0) / mid;
        assert!((atom(Atom::FifthLevelSkew, &series, 0).unwrap() - skew).abs() < 1e-12);
        // ln(10 k) and ln(5 k) have the same slope on the level: difference 0.
        assert!(atom(Atom::SlopeDifference, &series, 0).unwrap().abs() < 1e-12);
        let mut crossed = bar.clone();
        crossed.asks[0].price = 99.0;
        assert_eq!(atom(Atom::NotionalImbalance, &bars([crossed]), 0), None);
        let mut missing = bar;
        missing.bids[3].qty = f64::NAN;
        assert_eq!(atom(Atom::SlopeDifference, &bars([missing]), 0), None);
    }

    #[test]
    fn shadow_flow_is_the_negative_square() {
        let bar = Input {
            open: 10.0,
            high: 14.0,
            low: 8.0,
            close: 12.0,
            medium_buy: 3.0,
            medium_sell: 1.0,
            small_buy: 1.0,
            small_sell: 3.0,
            ..Input::default()
        };
        let upper: f64 = (14.0 - 12.0) / 6.0;
        let lower: f64 = (10.0 - 8.0) / 6.0;
        let flow: f64 = 0.5 - (-0.5);
        let value = atom(Atom::ShadowFlow, &bars([bar.clone()]), 0).unwrap();
        assert!((value + ((upper - lower) * flow).powi(2)).abs() < 1e-12);
        let flat = Input {
            high: 10.0,
            low: 10.0,
            ..bar
        };
        assert_eq!(atom(Atom::ShadowFlow, &bars([flat]), 0), None);
        assert_eq!(
            atom(
                Atom::LargeSmallShare,
                &bars([Input {
                    large_order: 1.0,
                    small_order: 1.0,
                    amount: 0.0,
                    ..Input::default()
                }]),
                0
            ),
            None
        );
    }

    #[test]
    fn close_nq_uses_valid_closes_and_linear_quantiles() {
        let mut nq = CloseNq::default();
        for i in 0..59 {
            assert_eq!(nq.observe(100.0 + i as f64), None);
            // Invalid prices take no slot.
            assert_eq!(nq.observe(f64::NAN), None);
        }
        let state = nq.observe(200.0).unwrap();
        // One sample in each distribution: short of 60.
        assert_eq!(state.gates(0.5, 0.5), (false, false));
        let mut state = None;
        for i in 0..60 {
            state = nq.observe(150.0 + (i % 7) as f64);
        }
        let state = state.unwrap();
        let mut ups = state.ups.clone();
        ups.sort_by(f64::total_cmp);
        let q = quantile_linear(&ups, 0.2).unwrap();
        assert_eq!(state.gates(0.2, 0.8).0, state.up >= q);
        assert_eq!(quantile_linear(&[1.0, 2.0, 3.0, 4.0], 0.5), Some(2.5));
        assert_eq!(quantile_linear(&[1.0, 2.0, 3.0, 4.0], 0.2), Some(1.6));
    }

    #[test]
    fn ranks_are_inclusive_with_a_tie_tolerance() {
        let mut ranks = Ranks::default();
        for i in 0..23 {
            assert_eq!(ranks.observe(Some(i as f64)), None);
        }
        // 24 values: 0..=22 and 22 + 1e-12 (equal within the tolerance).
        assert_eq!(ranks.observe(Some(22.0 + 1e-12)), Some(1.0));
        assert_eq!(ranks.observe(None), None);
        assert_eq!(ranks.observe(Some(-1.0)), Some(1.0 / 25.0));
        for _ in 0..48 {
            ranks.observe(None);
        }
        assert_eq!(ranks.observe(Some(0.0)), None);
    }

    #[test]
    fn hysteresis_closes_before_it_opens_and_holds_without_a_quantile() {
        let t = Thresholds::RESEARCH;
        let open = (true, true);
        assert_eq!(t.next(0, Some(0.95), open), 1);
        assert_eq!(t.next(0, Some(0.95), (false, true)), 0);
        assert_eq!(t.next(1, Some(0.5), open), 1);
        assert_eq!(t.next(1, Some(0.3), open), 1);
        assert_eq!(t.next(1, Some(0.29), open), 0);
        // Closed and reversed on the same bar.
        assert_eq!(t.next(1, Some(0.05), open), -1);
        assert_eq!(t.next(-1, Some(0.71), open), 0);
        assert_eq!(t.next(-1, Some(0.95), open), 1);
        assert_eq!(t.next(-1, None, open), -1);
        assert_eq!(t.next(0, Some(0.9), open), 0);
    }

    fn book(bids: [f64; 5], asks: [f64; 5]) -> Input {
        let mut bar = Input::default();
        for i in 0..5 {
            bar.bids[i] = Level {
                price: 100.0 - i as f64,
                qty: bids[i],
            };
            bar.asks[i] = Level {
                price: 101.0 + i as f64,
                qty: asks[i],
            };
        }
        bar
    }

    #[test]
    fn every_factor_fits_the_kept_history() {
        assert_eq!(Factor::PxMidAcfslow240.bars(), 260);
        assert_eq!(Factor::CPxGapBk20QtyW240.bars(), 241);
        assert_eq!(Factor::Bk20DistLead5.bars(), 6);
        assert_eq!(Factor::FlLmUpdown15.bars(), 16);
        assert_eq!(Factor::PxTrSkew15.bars(), 16);
        assert_eq!(Factor::Sr27d9b3f6f1.bars(), 2);
        for factor in Factor::ALL {
            assert!(factor.bars() <= KEPT_BARS, "{}", factor.name());
        }
    }

    #[test]
    fn cn02_book_atoms_follow_the_deployment_document() {
        let bar = book([10.0, 0.0, 30.0, 0.0, 0.0], [5.0, 5.0, 0.0, 0.0, 10.0]);
        let one = bars([bar.clone()]);
        // Ask weighted level (0*5 + 1*5 + 4*10) / 20 minus bid (0*10 + 2*30) / 40.
        let distance = atom(Atom::BookDistance, &one, 0).unwrap();
        assert!((distance - (45.0 / 20.0 - 60.0 / 40.0)).abs() < 1e-12);
        // Entropy over the combined levels 15, 5, 30, 0, 10; the empty level is skipped.
        let shares = [15.0 / 60.0, 5.0 / 60.0, 30.0 / 60.0, 10.0 / 60.0];
        let entropy = -shares.iter().map(|p| p * f64::ln(*p)).sum::<f64>() / 5f64.ln();
        assert!((atom(Atom::BookEntropy, &one, 0).unwrap() - entropy).abs() < 1e-12);
        // Near: imb(10, 5); far: imb(30, 15).
        let near_far = imbalance(10.0, 5.0).unwrap() - imbalance(30.0, 15.0).unwrap();
        assert!((atom(Atom::NearFar, &one, 0).unwrap() - near_far).abs() < 1e-12);
        assert_eq!(atom(Atom::FifthLevelImbalance, &one, 0), Some(-1.0));
        let quantity = imbalance(40.0, 20.0).unwrap();
        assert!((atom(Atom::QuantityImbalance, &one, 0).unwrap() - quantity).abs() < 1e-12);
        let spread = 1.0 / 100.5;
        assert!((book_spread(&bar).unwrap() - spread).abs() < 1e-15);
        // One empty side: no distance; no fifth-level quantity: no imbalance.
        let empty_asks = bars([book([1.0; 5], [0.0; 5])]);
        assert_eq!(atom(Atom::BookDistance, &empty_asks, 0), None);
        let no_fifth = bars([book([1.0, 1.0, 1.0, 1.0, 0.0], [1.0, 1.0, 1.0, 1.0, 0.0])]);
        assert_eq!(atom(Atom::FifthLevelImbalance, &no_fifth, 0), None);
        // An invalid level voids every whole-book atom.
        let mut broken = bar;
        broken.asks[3].price = f64::NAN;
        let broken = bars([broken]);
        for kind in [
            Atom::BookDistance,
            Atom::BookEntropy,
            Atom::NearFar,
            Atom::QuantityImbalance,
        ] {
            assert_eq!(atom(kind, &broken, 0), None, "{kind:?}");
        }
    }

    #[test]
    fn search_formulas_keep_logabs_zero_and_void_zero_divisors() {
        assert_eq!(logabs(0.0), Some(0.0));
        assert!((logabs(-2.0).unwrap() - 3f64.ln()).abs() < 1e-15);
        assert_eq!(safe_div(1.0, 0.0), None);
        // sr_2a6f599dd6: C equals VWAP, so the square and logabs are 0, kept.
        let mut bar = book([10.0; 5], [10.0; 5]);
        bar.close = 100.0;
        bar.vwap = 100.0;
        bar.net_buy_large = 1.0;
        bar.amount = 10.0;
        assert_eq!(atom(Atom::Sr2a6f599dd6, &bars([bar.clone()]), 0), Some(0.0));
        // sr_3bb3a5cd63: a balanced book divides by 0.
        bar.volume = 50.0;
        assert_eq!(atom(Atom::Sr3bb3a5cd63, &bars([bar.clone()]), 0), None);
        let mut leaning = book([30.0; 5], [10.0; 5]);
        leaning.volume = 50.0;
        // min(logabs(log1p(50)), 0.5) / 0.5 = 1.
        assert_eq!(
            atom(Atom::Sr3bb3a5cd63, &bars([leaning.clone()]), 0),
            Some(1.0)
        );
        leaning.volume = 0.0;
        assert_eq!(atom(Atom::Sr3bb3a5cd63, &bars([leaning.clone()]), 0), None);
        // sr_3688a59eea: tanh(sign(.)) of a zero large net buy is empty.
        leaning.buy_amount = 6.0;
        leaning.sell_amount = 4.0;
        leaning.large_buy = 3.0;
        leaning.large_sell = 1.0;
        leaning.medium_buy = 1.0;
        leaning.medium_sell = 1.0;
        leaning.amount = 10.0;
        leaning.net_buy_large = 0.0;
        assert_eq!(atom(Atom::Sr3688a59eea, &bars([leaning.clone()]), 0), None);
        leaning.net_buy_large = 2.0;
        // (0.2 - 0.5) / 0.2 - 0.5 * spread < 0.
        let value = atom(Atom::Sr3688a59eea, &bars([leaning]), 0).unwrap();
        assert!((value - (-1f64).tanh()).abs() < 1e-15);
    }

    #[test]
    fn sr_27d9b3f6f1_needs_the_previous_twap_and_a_nonzero_small_imbalance() {
        let mut bar = book([10.0, 0.0, 30.0, 0.0, 0.0], [5.0, 5.0, 0.0, 0.0, 10.0]);
        bar.large_buy = 3.0;
        bar.large_sell = 1.0;
        bar.small_buy = 1.0;
        bar.small_sell = 3.0;
        bar.medium_order = 4.0;
        bar.amount = 10.0;
        bar.twap = 101.0;
        let previous = Input {
            twap: 100.0,
            ..Input::default()
        };
        assert_eq!(atom(Atom::Sr27d9b3f6f1, &bars([bar.clone()]), 0), None);
        // (0.5 / -0.5) / 0.75 * logabs(0.4 + ln 1.01) < 0.
        let two = bars([previous.clone(), bar.clone()]);
        assert_eq!(atom(Atom::Sr27d9b3f6f1, &two, 1), Some(-1.0));
        bar.small_buy = 2.0;
        bar.small_sell = 2.0;
        assert_eq!(atom(Atom::Sr27d9b3f6f1, &bars([previous, bar]), 1), None);
    }

    #[test]
    fn cn02_operators() {
        // Prices with uneven moves; returns r_1..r_n.
        let closes = [
            100.0, 101.0, 99.5, 99.5, 102.0, 101.0, 103.0, 102.5, 104.0, 103.0, 105.0, 104.0,
            104.0, 106.0, 105.5, 107.0,
        ];
        let medium = [
            0.1, -0.2, 0.3, 0.05, -0.1, 0.2, -0.3, 0.15, 0.0, 0.25, -0.05, 0.1, 0.3, -0.2, 0.05,
            0.12,
        ];
        let series = bars(closes.iter().zip(medium).map(|(c, m)| Input {
            open: c - 0.5,
            high: c + 1.0,
            low: c - 1.5,
            close: *c,
            large_buy: 1.0 + m + 1.0,
            large_sell: 1.0,
            medium_buy: 1.0,
            medium_sell: 1.0,
            ..Input::default()
        }));
        let returns: Vec<f64> = closes.windows(2).map(|w| (w[1] / w[0]).ln()).collect();
        let y: Vec<f64> = (0..closes.len())
            .map(|i| atom(Atom::LargeMediumImbalance, &series, i).unwrap())
            .collect();
        // updown15 over the last 15 bars; the flat bar (r = 0) is on neither side.
        let (mut up, mut down) = (Vec::new(), Vec::new());
        for k in 1..16 {
            if returns[k - 1] > 0.0 {
                up.push(y[k]);
            } else if returns[k - 1] < 0.0 {
                down.push(y[k]);
            }
        }
        let expected = mean(&up) - mean(&down);
        assert!((evaluate(Factor::FlLmUpdown15, &series).unwrap() - expected).abs() < 1e-12);
        // Lead: the distance lagged one bar against r over the last five bars.
        let mut distance = series.clone();
        for (bar, value) in distance.iter_mut().zip(&y) {
            *bar = Input {
                close: bar.close,
                ..book([10.0, 10.0, 10.0, 10.0, 10.0 + value * 10.0], [10.0; 5])
            };
        }
        let d: Vec<f64> = (0..16)
            .map(|i| atom(Atom::BookDistance, &distance, i).unwrap())
            .collect();
        let lead_distance = correlation(&d[10..15], &returns[10..15]).unwrap();
        let value = evaluate(Factor::Bk20DistLead5, &distance).unwrap();
        assert!((value - lead_distance).abs() < 1e-12);
        // std15: population standard deviation of the last 15.
        let logs: Vec<f64> = (0..16).map(|i| (1000.0 + i as f64 * 7.0).ln_1p()).collect();
        let averages = bars((0..16).map(|i| Input {
            avg_amount: 1000.0 + i as f64 * 7.0,
            ..Input::default()
        }));
        let window = &logs[1..];
        let m = mean(window);
        let std = (window.iter().map(|v| (v - m).powi(2)).sum::<f64>() / 15.0).sqrt();
        assert!((evaluate(Factor::FlLogavgStd15, &averages).unwrap() - std).abs() < 1e-12);
        // Fewer than three falling bars: empty.
        let rising = bars((0..16).map(|i| Input {
            close: 100.0 + i as f64,
            large_buy: 2.0 + (i % 3) as f64,
            large_sell: 1.0,
            medium_buy: 1.0,
            medium_sell: 1.0,
            ..Input::default()
        }));
        assert_eq!(evaluate(Factor::FlLmUpdown15, &rising), None);
    }

    #[test]
    fn slow_acf_and_cross_atom_correlation() {
        let n = 262;
        let mids: Vec<f64> = (0..n).map(|i| 100.0 + (i as f64 * 0.7).sin()).collect();
        let series = bars((0..n).map(|i| Input {
            open: 100.0 + (i as f64 * 0.3).cos(),
            close: 100.0 + (i as f64 * 0.37).sin() * 2.0,
            mid: mids[i],
            ..book(
                [10.0 + (i % 7) as f64, 10.0, 10.0, 10.0, 10.0],
                [10.0 + (i % 5) as f64, 10.0, 10.0, 10.0, 10.0],
            )
        }));
        let y: Vec<f64> = (0..n)
            .map(|i| atom(Atom::MidDeviation, &series, i).unwrap())
            .collect();
        let expected = correlation(&y[n - 240..], &y[n - 260..n - 20]).unwrap();
        let value = evaluate(Factor::PxMidAcfslow240, &series).unwrap();
        assert!((value - expected).abs() < 1e-12);
        let gaps: Vec<f64> = (n - 240..n)
            .map(|i| atom(Atom::GapReturn, &series, i).unwrap())
            .collect();
        let quantities: Vec<f64> = (n - 240..n)
            .map(|i| atom(Atom::QuantityImbalance, &series, i).unwrap())
            .collect();
        let expected = correlation(&gaps, &quantities).unwrap();
        let value = evaluate(Factor::CPxGapBk20QtyW240, &series).unwrap();
        assert!((value - expected).abs() < 1e-12);
    }

    #[test]
    fn closes_feed_the_series() {
        let series = bars([close_bar(1.0), close_bar(2.0)]);
        assert!((atom(Atom::CloseReturn, &series, 1).unwrap() - 2f64.ln()).abs() < 1e-12);
        assert_eq!(atom(Atom::CloseReturn, &series, 0), None);
    }

    #[test]
    fn index_minute_atoms_follow_the_document() {
        let mut bar = book([10.0, 20.0, 0.0, 30.0, 40.0], [5.0, 0.0, 15.0, 25.0, 5.0]);
        let one = bars([bar.clone()]);
        // Mid 100.5; bid mean price (100*10 + 99*20 + 97*30 + 96*40) / 100.
        let mid = 100.5;
        let bid = (1000.0 + 1980.0 + 2910.0 + 3840.0) / 100.0;
        let ask = (101.0 * 5.0 + 103.0 * 15.0 + 104.0 * 25.0 + 105.0 * 5.0) / 50.0;
        let cost = (1.0 - bid / mid) - (ask / mid - 1.0);
        assert!((atom(Atom::BookCost, &one, 0).unwrap() - cost).abs() < 1e-12);
        assert!((atom(Atom::BookLog, &one, 0).unwrap() - 150f64.ln()).abs() < 1e-12);
        let micro = (101.0 * 10.0 + 100.0 * 5.0) / 15.0 / mid - 1.0;
        assert!((atom(Atom::Micro, &one, 0).unwrap() - micro).abs() < 1e-12);
        // The microprice reads only the best levels; the full book need not qualify.
        let mut deep = bar.clone();
        deep.bids[3].price = f64::NAN;
        let deep = bars([deep]);
        assert_eq!(atom(Atom::BookCost, &deep, 0), None);
        assert!((atom(Atom::Micro, &deep, 0).unwrap() - micro).abs() < 1e-12);
        let mut empty = bar.clone();
        empty.bids[0].qty = 0.0;
        empty.asks[0].qty = 0.0;
        assert_eq!(atom(Atom::Micro, &bars([empty]), 0), None);
        // A side without quantity has no mean price.
        let mut one_sided = bar.clone();
        for level in &mut one_sided.asks {
            level.qty = 0.0;
        }
        assert_eq!(atom(Atom::BookCost, &bars([one_sided]), 0), None);
        // Prices, shadows and flows.
        bar.open = 10.0;
        bar.high = 12.0;
        bar.low = 8.0;
        bar.close = 11.0;
        bar.vwap = 10.5;
        bar.twap = 10.0;
        bar.buy_vwap = 10.6;
        bar.sell_vwap = 10.4;
        bar.small_buy = 3.0;
        bar.small_sell = 1.0;
        bar.large_buy = 1.0;
        bar.large_sell = 3.0;
        bar.buy_volume = 6.0;
        bar.sell_volume = 2.0;
        bar.buy_amount = 5.0;
        bar.sell_amount = 5.0;
        let one = bars([bar.clone()]);
        let value = |kind| atom(kind, &one, 0).unwrap();
        assert!((value(Atom::ShadowDifference) - (0.25 - 0.5)).abs() < 1e-12);
        assert!((value(Atom::LowerShadow) - 0.5).abs() < 1e-12);
        assert!((value(Atom::VwapDeviation) - (11.0 / 10.5 - 1.0)).abs() < 1e-12);
        // Signed, unlike the absolute VWAP/TWAP gap.
        let mut below = bar.clone();
        below.vwap = 9.5;
        assert!((atom(Atom::VwapTwap, &bars([below]), 0).unwrap() + 0.05).abs() < 1e-12);
        assert!((value(Atom::BuySellVwap) - (10.6 / 10.4 - 1.0)).abs() < 1e-12);
        assert_eq!(value(Atom::SmallImbalance), 0.5);
        assert!((value(Atom::VolumeAmountImbalance) - 0.5).abs() < 1e-12);
        assert!((value(Atom::MicroVwap) - (micro - (11.0 / 10.5 - 1.0))).abs() < 1e-12);
        let large = -0.5 - 50.0 / 150.0;
        let expected = (large / 0.5) / -0.25;
        assert!((value(Atom::SrC186bc4347) - expected).abs() < 1e-12);
        // A flat bar has no shadows; a zero small imbalance voids the search formula.
        let mut flat = bar.clone();
        flat.high = 10.0;
        flat.low = 10.0;
        assert_eq!(atom(Atom::ShadowDifference, &bars([flat]), 0), None);
        let mut balanced = bar;
        balanced.small_sell = 3.0;
        assert_eq!(atom(Atom::SrC186bc4347, &bars([balanced]), 0), None);
    }

    #[test]
    fn burst_semivar_and_minute_updown() {
        // px_gap_burst240 / px_twapret_semivar240 on a gap series.
        let gaps: Vec<f64> = (0..240)
            .map(|i| [0.002, -0.001, 0.0, 0.003, -0.004][i % 5])
            .collect();
        let mut series = vec![Input {
            close: 100.0,
            ..Input::default()
        }];
        for gap in &gaps {
            let previous = series.last().unwrap().close;
            series.push(Input {
                open: previous * (1.0 + gap),
                close: 100.0,
                ..Input::default()
            });
        }
        let series = bars(series);
        let observed: Vec<f64> = (1..=240)
            .map(|i| atom(Atom::GapReturn, &series, i).unwrap())
            .collect();
        let rising: f64 = observed.iter().filter(|v| **v > 0.0).sum();
        let falling: f64 = observed.iter().filter(|v| **v < 0.0).map(|v| -v).sum();
        let burst = evaluate(Factor::PxGapBurst240, &series).unwrap();
        assert!((burst - (rising - falling) / (rising + falling)).abs() < 1e-12);
        let positive: f64 = observed.iter().filter(|v| **v > 0.0).map(|v| v * v).sum();
        let negative: f64 = observed.iter().filter(|v| **v < 0.0).map(|v| v * v).sum();
        assert!((semivar_of(&gaps).unwrap() - positive / negative).abs() < 1e-9);
        assert_eq!(semivar_of(&[0.001; 240]), None);
        // updown on 240 bars needs 24 rising and 24 falling closes.
        let updown = |rising: usize| {
            let mut closes = vec![100.0];
            for i in 0..240 {
                let last: f64 = *closes.last().unwrap();
                closes.push(if i < rising {
                    last + 1.0
                } else if i < 2 * rising {
                    last - 1.0
                } else {
                    last
                });
            }
            let series = bars(closes.iter().map(|&close| Input {
                open: close - 0.5,
                high: close + 1.0,
                low: close - 1.0,
                close,
                ..Input::default()
            }));
            evaluate(Factor::PxShadowUpdown240, &series)
        };
        assert!(updown(24).is_some());
        assert_eq!(updown(23), None);
    }

    fn semivar_of(values: &[f64]) -> Option<f64> {
        let mut series = vec![Input {
            twap: 100.0,
            ..Input::default()
        }];
        for value in values {
            let previous = series.last().unwrap().twap;
            series.push(Input {
                twap: previous * value.exp(),
                ..Input::default()
            });
        }
        evaluate(Factor::PxTwapretSemivar240, &bars(series))
    }

    #[test]
    fn smoothing_needs_half_the_window_and_ranks_take_their_windows() {
        let mut smoother = Smoother::new(5);
        assert_eq!(smoother.observe(Some(1.0)), None);
        assert_eq!(smoother.observe(None), None);
        assert_eq!(smoother.observe(Some(3.0)), Some(2.0));
        for _ in 0..3 {
            smoother.observe(None);
        }
        // One valid value left in the last five, below the two required.
        assert_eq!(smoother.observe(Some(f64::NAN)), None);
        let mut raw = Smoother::new(1);
        assert_eq!(raw.observe(Some(4.0)), Some(4.0));
        assert_eq!(raw.observe(Some(f64::INFINITY)), None);
        let mut ranks = Ranks::new(Windows::MINUTE);
        for i in 0..1439 {
            assert_eq!(ranks.observe(Some(i as f64)), None);
        }
        assert_eq!(ranks.observe(Some(0.0)), Some(2.0 / 1440.0));
        assert_eq!(ranks.observe(None), None);
        // Minute ranks compare exactly; hourly ranks keep the tolerance.
        assert_eq!(ranks.observe(Some(1e-12)), Some(3.0 / 1441.0));
        let mut hourly = Ranks::default();
        for _ in 0..23 {
            hourly.observe(Some(1e-12));
        }
        assert_eq!(hourly.observe(Some(0.0)), Some(1.0));
    }

    #[test]
    fn chemical_and_rubber_operators() {
        let y = [0.3, -0.2, 0.1, -0.4, 0.2];
        let flows = bars(y.iter().map(|v| Input {
            buy_amount: 1.0 + v,
            sell_amount: 1.0 - v,
            ..Input::default()
        }));
        // Sums after bars 0..=4: .3 .1 .2 -.2 0; the newest is .3 below the top.
        let fall = evaluate(Factor::FlAmtCdd5, &flows).unwrap();
        assert!((fall + 0.3).abs() < 1e-12);
        assert_eq!(
            evaluate(Factor::FlAmtCdd5, &bars(flows.into_iter().skip(1))),
            None
        );

        let n = y.len() as f64;
        let m = mean(&y);
        let moment = |k| y.iter().map(|v| (v - m).powi(k)).sum::<f64>() / n;
        let expected = moment(4) / moment(2).powi(2) - 3.0;
        assert!((kurtosis(&y).unwrap() - expected).abs() < 1e-12);
        assert_eq!(kurtosis(&[2.0; 5]), None);
        assert!((surprise(&y).unwrap() - (0.2 - m) / moment(2).sqrt()).abs() < 1e-12);
        assert_eq!(surprise(&[2.0; 5]), Some(0.0));

        assert_eq!(Factor::PxTwapretD1440.bars(), 1442);
        assert_eq!(Factor::XAmtB20D60.bars(), 61);
        assert_eq!(Factor::ZPxRetBk5QtyW1440.bars(), 1441);
        assert_eq!(Factor::PxShadowAcfslow240.bars(), 260);
        assert_eq!(Factor::Sr75ca964e39.bars(), 2);
    }

    #[test]
    fn single_level_imbalance_needs_only_its_own_level() {
        let mut bar = book([10.0, 1.0, 1.0, 1.0, 6.0], [30.0, 1.0, 1.0, 1.0, 2.0]);
        assert_eq!(level_imbalance(&bar, 0), Some(-0.5));
        assert_eq!(level_imbalance(&bar, 4), Some(0.5));
        assert!((top_share(&bar).unwrap() - 40.0 / 54.0).abs() < 1e-15);
        bar.bids[2].price = f64::NAN;
        assert_eq!(level_imbalance(&bar, 4), Some(0.5));
        assert_eq!(top_share(&bar), None);
        bar.bids[0].price = 200.0;
        assert_eq!(level_imbalance(&bar, 4), None);
    }

    #[test]
    fn cached_series_equals_the_direct_atoms() {
        let inputs: Vec<Input> = (0..300)
            .map(|i| {
                let x = i as f64;
                let mut bar = book(
                    [10.0 + (x * 0.7).sin() * 5.0, 20.0, 5.0, 30.0, 40.0],
                    [5.0, 8.0 + (x * 0.3).cos() * 4.0, 15.0, 25.0, 5.0],
                );
                bar.time = i * 60;
                bar.open = 100.0 + (x * 0.1).sin();
                bar.close = 100.0 + (x * 0.13).cos();
                bar.high = bar.open.max(bar.close) + 0.5;
                bar.low = bar.open.min(bar.close) - 0.25;
                bar.vwap = 100.0 + (x * 0.11).sin();
                bar.twap = 100.0 + (x * 0.17).sin();
                bar.mid = bar.close + 0.1;
                bar.small_buy = 3.0 + (x * 0.2).sin();
                bar.small_sell = 2.0;
                bar.large_buy = 4.0;
                bar.large_sell = 3.0 + (x * 0.4).cos();
                bar.amount = 100.0;
                bar.net_buy_small = (x * 0.05).sin();
                bar
            })
            .collect();
        let mut series = Series::default();
        for bar in &inputs {
            series.push(bar.clone());
        }
        let direct = bars(inputs);
        for factor in [
            Factor::PxShadowTrend720,
            Factor::XSmlB20Acfslow240,
            Factor::Bk5CostSkew240,
            Factor::PxTwapretPersist240,
            Factor::FlSnetAcfslow240,
            Factor::SrC186bc4347,
            Factor::PxMidCorr240,
            Factor::Gtja191045,
            Factor::Wq101032,
            Factor::CnFeaturesTdMt020,
            Factor::CnFeaturesBaseline191,
        ] {
            assert_eq!(
                series.value(factor),
                evaluate(factor, &direct),
                "{}",
                factor.name()
            );
        }
        assert!(series.value(Factor::XSmlB20Acfslow240).is_some());
        assert!(series.value(Factor::CnFeaturesBaseline191).is_some());
    }
}
