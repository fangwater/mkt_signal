use persist_common::record_extension::RecordExtension;
use polars::prelude::*;

macro_rules! columns {
    ($($name:literal => $value:expr),+ $(,)?) => {
        pub(crate) const CQG_COLUMNS: &[&str] = &[$($name,)+ "cqg_extension_hex"];

        pub(super) fn append_columns(
            df: &mut DataFrame,
            extensions: &[Option<RecordExtension>],
        ) -> PolarsResult<()> {
            let cqg = || extensions.iter().map(|e| e.as_ref().and_then(|e| e.cqg.as_deref()));
            $(df.with_column(Series::new($name.into(), cqg().map($value).collect::<Vec<_>>()))?;)+
            df.with_column(Series::new(
                "cqg_extension_hex".into(),
                extensions.iter().map(extension_hex).collect::<Vec<_>>(),
            ))?;
            Ok(())
        }
    }
}

columns! {
    "cqg_account_id" => |e| e.map(|e| e.account_id),
    "cqg_original_cl_order_id" => |e| e.and_then(|e| e.original_cl_order_id.as_deref()),
    "cqg_cl_order_id" => |e| e.and_then(|e| e.cl_order_id.as_deref()),
    "cqg_order_id" => |e| e.and_then(|e| e.order_id.as_deref()),
    "cqg_chain_order_id" => |e| e.and_then(|e| e.chain_order_id.as_deref()),
    "cqg_exec_order_id" => |e| e.and_then(|e| e.exec_order_id.as_deref()),
    "cqg_trade_id" => |e| e.and_then(|e| e.trade_id.as_deref()),
    "cqg_leg_execution_id" => |e| e.and_then(|e| e.leg_execution_id.as_deref()),
    "cqg_trade_match_id" => |e| e.and_then(|e| e.trade_match_id.as_deref()),
    "cqg_trans_id" => |e| e.and_then(|e| e.trans_id),
    "cqg_ref_trans_id" => |e| e.and_then(|e| e.ref_trans_id),
    "cqg_order_status" => |e| e.and_then(|e| e.order_status),
    "cqg_transaction_status" => |e| e.and_then(|e| e.transaction_status),
    "cqg_reject_code" => |e| e.and_then(|e| e.reject_code),
    "cqg_scaled_price" => |e| e.and_then(|e| e.scaled_price),
    "cqg_price_scale_significand" => |e| e.and_then(|e| e.price_scale_significand),
    "cqg_price_scale_exponent" => |e| e.and_then(|e| e.price_scale_exponent),
    "cqg_qty_significand" => |e| e.and_then(|e| e.qty_significand),
    "cqg_qty_exponent" => |e| e.and_then(|e| e.qty_exponent),
    "cqg_revision" => |e| e.and_then(|e| e.revision).map(u32::from),
    "cqg_fee_amount" => |e| e.and_then(|e| e.fee_amount),
    "cqg_fee_currency" => |e| e.and_then(|e| e.fee_currency.as_deref()),
    "cqg_liquidity" => |e| e.map(|e| u32::from(e.liquidity)),
    "cqg_fact_id" => |e| e.and_then(|e| e.fact_id.as_deref()),
    "cqg_ref_fact_id" => |e| e.and_then(|e| e.ref_fact_id.as_deref()),
    "cqg_trade_date" => |e| e.and_then(|e| e.trade_date),
    "cqg_statement_date" => |e| e.and_then(|e| e.statement_date),
    "cqg_position_effect" => |e| e.and_then(|e| e.position_effect),
    "cqg_original_order_cl_id" => |e| e.and_then(|e| e.original_order_cl_id.as_deref()),
    "cqg_cumulative_fee_amount" => |e| e.and_then(|e| e.cumulative_fee_amount),
    "cqg_cumulative_fee_currency" => |e| e.and_then(|e| e.cumulative_fee_currency.as_deref()),
    "cqg_ref_trade_id" => |e| e.and_then(|e| e.ref_trade_id.as_deref()),
    "cqg_transaction_fee_amount" => |e| e.and_then(|e| e.transaction_fee_amount),
    "cqg_transaction_fee_currency" => |e| e.and_then(|e| e.transaction_fee_currency.as_deref()),
}

fn extension_hex(extension: &Option<RecordExtension>) -> Option<String> {
    let extension = extension.as_ref()?;
    extension.cqg.as_ref()?;
    let mut wire = Vec::new();
    extension.as_ref().write(&mut wire);
    Some(hex::encode(wire))
}
