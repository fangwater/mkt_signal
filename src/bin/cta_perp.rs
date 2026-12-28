//! Perp per-symbol positions from minute history and live Kafka data.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    mkt_signal::cta_perp::symbol::live::main().await
}
