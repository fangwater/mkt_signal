//! 离线盘前压力测试。每行一个组合，按输入顺序假设全部候选都尚未终结。
use anyhow::{ensure, Context, Result};
use fair_cross::{
    sizing::{Frame, Plan, Portfolio, Purpose, Request},
    Top,
};
use serde::Deserialize;
use serde_json::json;
use std::io::{self, BufRead};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    plan: Plan,
    frame: Frame,
    now_us: i64,
    books: Vec<[Option<Top>; 3]>,
    orders: Vec<Candidate>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Candidate {
    asset: usize,
    venue: usize,
    side: i8,
    price: f64,
    lots: u32,
}

fn main() -> Result<()> {
    for (n, line) in io::stdin().lock().lines().enumerate() {
        let x: Input =
            serde_json::from_str(&line?).with_context(|| format!("invalid batch {}", n + 1))?;
        ensure!(
            x.books.len() == x.plan.assets.len(),
            "book and plan lengths differ"
        );
        let mut book = Portfolio::new(x.plan)?;
        ensure!(
            book.advance(x.now_us) && book.reconcile(x.frame),
            "invalid risk frame"
        );
        for (i, quotes) in x.books.into_iter().enumerate() {
            ensure!(book.update_book(i, quotes), "invalid book for asset {}", i);
        }
        let requests: Vec<Request> = x
            .orders
            .iter()
            .map(|r| Request {
                asset: r.asset,
                venue: r.venue,
                side: r.side,
                price: r.price,
                lots: r.lots,
                purpose: Purpose::Entry,
            })
            .collect();
        let isolated: Vec<_> = requests.iter().map(|r| book.preview(*r)).collect();
        let mut rows = Vec::new();
        let mut outstanding = Vec::new();
        for (r, alone) in requests.into_iter().zip(isolated) {
            let (decision, ticket) = book.reserve(r);
            rows.push(json!({"asset":r.asset,"venue":r.venue,"side":r.side,"sizing":decision,"isolated":alone}));
            if let Some(ticket) = ticket {
                outstanding.push(ticket);
            }
        }
        let gross = book.gross();
        for t in outstanding.iter_mut().rev() {
            ensure!(book.report(t, 0, true), "terminal mismatch");
        }
        println!(
            "{}",
            json!({"orders":rows,"gross":gross,"released_gross":book.gross()})
        );
    }
    Ok(())
}
