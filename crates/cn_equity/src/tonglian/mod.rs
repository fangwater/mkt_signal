//! Tonglian (DataYes) L2 ticks to ten-level books. See docs/tonglian_l2.md.
//! Independent of the EMT L2 feed in `emt`.
pub mod book;
pub mod config;
pub mod depth;
pub mod feed;
pub mod mdl;
pub mod merge;
pub mod verify;
