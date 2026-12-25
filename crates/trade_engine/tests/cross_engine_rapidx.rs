mod cross;

#[test]
fn binance_through_rapidx() {
    cross::trade_from_one_core("binance=rapidx");
}
