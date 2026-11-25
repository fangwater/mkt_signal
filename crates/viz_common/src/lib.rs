pub mod coin_account;
pub mod cqg_exec;
pub mod resample;

pub const DEFAULT_EXPOSURE_CHANNEL: &str = "pre_trade_exposure";
pub const DEFAULT_RISK_CHANNEL: &str = "pre_trade_risk";
pub const EXEC_STATE_CHANNEL: &str = "exec_pre_trade_state";
pub const EXEC_RISK_CHANNEL: &str = "exec_pre_trade_risk";
