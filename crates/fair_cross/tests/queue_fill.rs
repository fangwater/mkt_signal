use fair_cross::{
    queue::{EntryBuffer, EntryError, EntryEvent, Position},
    Top,
};

fn top(t: i64, size: f64) -> Top {
    Top {
        source_us: t,
        bid: 100.,
        ask: 101.,
        bid_size: size,
        ask_size: size + 1.,
    }
}

#[test]
fn new_uses_the_last_pre_entry_bbo_and_replays_only_delivered_post_entry_volume() {
    let mut b = EntryBuffer::default();
    b.start(1_100, 100., 1, Some(top(1_000, 9.)));
    b.level(2_000, top(2_000, 12.));
    b.trade(2_000, 2_000, -1, 100., 7.);
    b.level(3_000, top(3_000, 6.));
    b.level(4_000, top(4_000, 10.)); // 可能含本单
    b.trade(4_000, 4_000, -1, 100., 8.);
    b.trade(5_000, 5_000, 1, 100., 20.);
    b.trade(5_000, 5_000, -1, 100., 4.);
    b.level(6_000, top(6_000, 15.));
    b.trade(6_000, 6_000, -1, 100., 2.); // 已反映在显示量中的迟到逐笔
    let (mut q, book) = b.confirm(4_000, 8_200).unwrap();
    assert_eq!((q.entry_us, q.ack_us, q.anchor_us), (4_000, 8_200, 3_000));
    assert_eq!(
        (q.initial_ahead, q.ahead, q.traded, q.past_front),
        (6., 2., 4., 0.)
    );
    assert_eq!((book.displayed, book.back_first), (15., 6.));
    assert!(!q.print(4_000, 1.));
    // New 先到，成交频道稍后推来一笔撮合时间早于本地收报的同价成交。
    assert!(q.print(7_000, 2.));
    assert_eq!(q.fill_checkpoint(1.).unwrap().position, Position::AtFront);
    assert!(q.checkpoint(1.));
    assert!(q.print(7_000, 0.3));
    let c = q.fill_checkpoint(1.).unwrap();
    assert!(c.progress && c.position == Position::PastFront);
    assert_eq!(q.past_front, 0.3);
    assert!(!q.checkpoint(1.)); // 不增加动作次数
    assert!(q.print(7_000, 0.2));
    assert!(q.fill_checkpoint(1.).is_none());
}

#[test]
fn pre_entry_quote_after_private_report_can_increase_the_front_but_never_counts_a_trade_twice() {
    let mut b = EntryBuffer::default();
    b.start(1_500, 101., -1, Some(top(1_000, 1.)));
    let (mut q, _) = b.confirm(4_000, 4_900).unwrap();
    assert!(q.print(5_000, 1.));
    assert!(q.level(3_000, 9.));
    assert_eq!((q.initial_ahead, q.ahead, q.traded), (9., 8., 1.));
    assert!(q.level(6_000, 20.));
    assert_eq!(q.ahead, 8.);
    assert!(!q.print(6_000, 3.));
    assert!(q.level(7_000, 1.));
    assert_eq!(q.past_front, 0.);
    assert!(q.print(8_000, 0.5));
    assert_eq!(q.fill_checkpoint(1.).unwrap().position, Position::Ahead);
}

#[test]
fn time_errors_off_level_gap_and_overflow_do_not_guess_a_queue() {
    let mut b = EntryBuffer::default();
    b.start(2_901, 100., 1, Some(top(1_000, 2.)));
    assert!(b.confirm(2_000, 4_000).is_ok()); // 交易所时钟截断到毫秒
    for t in [0, 1_000, 4_001] {
        assert_eq!(b.confirm(t, 4_000).unwrap_err(), EntryError::Time);
    }
    b.start(2_901, 100., 1, Some(top(1_000, 2.)));
    b.level(
        3_000,
        Top {
            bid: 99.,
            ..top(3_000, 8.)
        },
    );
    b.level(5_000, top(5_000, 7.));
    assert_eq!(b.confirm(4_000, 6_000).unwrap_err(), EntryError::OffLevel);
    b.gap();
    assert_eq!(b.confirm(4_000, 6_000).unwrap_err(), EntryError::Gap);
    b.start(1_000, 100., 1, Some(top(1_000, 1.)));
    for i in 1..=80 {
        b.level(1_000 + i, top(1_000 + i, 1.));
    }
    assert_eq!(b.confirm(2_000, 3_000).unwrap_err(), EntryError::Overflow);
    b.start(9_000, 101., -1, Some(top(9_000, 4.)));
    assert_eq!(b.confirm(10_000, 11_000).unwrap().0.ahead, 5.);
}

#[test]
fn raw_window_preserves_arrival_order_same_ms_ambiguity_and_the_ack_prefix() {
    let mut b = EntryBuffer::default();
    b.start(1_200, 100., 1, Some(top(1_000, 5.)));
    b.level(4_100, top(2_000, 8.));
    b.level(4_101, top(2_000, 8.)); // 相同源快照的重复重定价
    b.trade(4_200, 3_000, 1, 101., 4.); // 对侧逐笔也可供独立分析
    let (mut q, _) = b.confirm(4_000, 4_400).unwrap();
    let prefix = b.window().unwrap();
    assert_eq!(
        (prefix.before, prefix.after, prefix.at_ack),
        (Some(1), None, 3)
    );
    assert_eq!(q.initial_ahead, 8.);
    assert!(b.follow(4_500, top(3_000, 11.)).is_none());
    assert!(q.level(3_000, 11.));
    assert!(b.follow(4_600, top(4_000, 20.)).is_none());
    b.trade(5_500, 5_000, -1, 100., 6.);
    let w = b.follow(6_100, top(5_000, 16.)).unwrap();
    assert_eq!(
        (w.count, w.at_ack, w.before, w.after),
        (7, 3, Some(3), Some(6))
    );
    assert_eq!((prefix.as_of_us, w.as_of_us), (4_400, 6_100));
    assert!(b.event(prefix, 3).is_none());
    assert!(matches!(
        b.event(w, 2),
        Some(EntryEvent::Trade { side: 1, .. })
    ));
    assert!(matches!(
        b.event(w, 4),
        Some(EntryEvent::Bbo {
            top: Top {
                source_us: 4_000,
                ..
            },
            ..
        })
    ));
    assert!(b.follow(8_000, top(7_000, 1.)).is_none());
    assert_eq!(q.initial_ahead, 11.);
    for i in 1..=70 {
        let t = 10_000 + 1_000 * i;
        b.start(t, 100., 1, Some(top(t, 2.)));
        let (fresh, _) = b.confirm(t, t + 200).unwrap();
        assert_eq!(fresh.traded, 0.);
    }
    assert!(b.event(w, 0).is_none());
}

#[test]
fn visibility_gaps_and_post_new_off_level_do_not_fabricate_fills() {
    let mut b = EntryBuffer::default();
    b.start(1_000, 100., 1, Some(top(1_000, 2.)));
    b.trade(6_000, 3_000, -1, 100., 3.);
    assert_eq!(b.confirm(2_000, 5_000).unwrap_err(), EntryError::Time);
    b.start(1_000, 100., 1, Some(top(1_000, 2.)));
    b.trade(3_000, 2_800, -1, 100., 5.);
    let (q, _) = b.confirm(2_000, 4_000).unwrap();
    assert_eq!(q.traded, 0.);
    b.gap();
    let w = b.follow(6_000, top(5_000, 3.)).unwrap();
    assert_eq!(w.error, Some(EntryError::Gap));
    assert!(w.after.is_none());
}
