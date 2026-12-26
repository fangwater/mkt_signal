//! Top6 per-symbol positions from minute history and live Kafka data.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    mkt_signal::cta_top6::live::main().await
}
