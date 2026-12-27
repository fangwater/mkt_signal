//! 行情探针和 pre_trade 共享同一份定价、因子归因和事件时钟实现。
#[path = "bin/fair_cross/audit.rs"]
pub mod audit;
#[path = "bin/fair_cross/pricing/mod.rs"]
pub mod pricing;
