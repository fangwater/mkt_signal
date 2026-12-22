#[path = "../bitget_account_monitor.rs"]
mod monitor;
mod standalone;

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let shutdown = standalone::start("error")?;
    tokio::task::LocalSet::new()
        .run_until(monitor::run(
            shutdown,
            runtime_common::exec_market::configured_venue()?,
        ))
        .await
}
