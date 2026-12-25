fn main() -> anyhow::Result<()> {
    mkt_signal::tf_mkt::app::main(mkt_signal::tf_mkt::app::Role::Cross)
}
