//! Perp per-factor positions from minute history and live Kafka data.
#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    mkt_signal::cta_perp::symbol::live::main().await
}
