//! A fake feeder on loopback, the real receive loop, and a subscriber.

use cn_equity::tonglian::config::Config;
use cn_equity::tonglian::depth::Depth;
use cn_equity::tonglian::feed::{run, SUBSCRIBER_BUFFER};
use iceoryx2::prelude::*;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const ORDERS: &str = "mdl.6.33.*";
const EXECUTIONS: &str = "mdl.6.36.*";

fn accept(listener: &TcpListener) -> TcpStream {
    let (mut client, _) = listener.accept().unwrap();
    let mut request = Vec::new();
    while request.windows(9).filter(|w| w == b"SUBSCRIBE").count() < 3
        || !request.ends_with(b"*\r\n")
    {
        let mut chunk = [0; 256];
        let length = client.read(&mut chunk).unwrap();
        assert!(length > 0);
        request.extend_from_slice(&chunk[..length]);
    }
    for (count, topic) in ["mdl.4.24.*", ORDERS, EXECUTIONS].iter().enumerate() {
        let length = topic.len();
        let count = count + 1;
        write!(
            client,
            "*3\r\n$9\r\nsubscribe\r\n${length}\r\n{topic}\r\n:{count}\r\n"
        )
        .unwrap();
    }
    client
}
fn send(client: &mut TcpStream, topic: &str, row: &str) {
    let row = format!("{row}\n");
    let (topic_len, row_len) = (topic.len(), row.len());
    write!(
        client,
        "*3\r\n$7\r\nmessage\r\n${topic_len}\r\n{topic}\r\n${row_len}\r\n{row}\r\n"
    )
    .unwrap();
}

#[test]
fn books_reach_a_subscriber_across_a_reconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let SocketAddr::V4(endpoint) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    let config = Config {
        endpoint,
        service: format!("test/tonglian_l2/{}", std::process::id()),
        securities: vec!["000001.SZ".into()],
        cpu: None,
    };
    let node = NodeBuilder::new().create::<ipc::Service>().unwrap();
    let service = node
        .service_builder(&ServiceName::new(&config.service).unwrap())
        .publish_subscribe::<Depth>()
        .max_publishers(1)
        .subscriber_max_buffer_size(SUBSCRIBER_BUFFER)
        .open_or_create()
        .unwrap();
    let subscriber = service.subscriber_builder().create().unwrap();
    let next = || {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(sample) = subscriber.receive().unwrap() {
                return *sample;
            }
            assert!(Instant::now() < deadline, "no book arrived");
            std::thread::sleep(Duration::from_millis(1));
        }
    };

    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let feed = scope.spawn(|| run(&config, Some(Duration::from_secs(30)), &stop, |_| {}));
        let mut client = accept(&listener);
        // The execution overtakes the order it belongs to.
        send(
            &mut client,
            ORDERS,
            "2012,1,011,000001,102 ,10.0500,300,50,10:00:00.010,50,10:00:00.015,1,",
        );
        send(
            &mut client,
            EXECUTIONS,
            "2012,3,011,2,1,000001,102 ,10.0500,100,70,10:00:00.020,10:00:00.025,1,",
        );
        send(
            &mut client,
            ORDERS,
            "2012,2,011,000001,102 ,10.0600,100,49,10:00:00.020,50,10:00:00.026,2,",
        );
        // Not tracked, but it takes a number.
        send(
            &mut client,
            ORDERS,
            "2012,4,011,000002,102 ,9.0000,100,49,10:00:00.020,50,10:00:00.026,3,",
        );

        let first = next();
        assert_eq!((first.seq, first.asks[0].quantity), (1, 300));
        let second = next();
        assert_eq!((second.seq, &second.symbol), (3, b"000001"));
        assert_eq!((second.last_e4, second.volume), (100_500, 100));
        assert_eq!(
            (second.asks[0].price_e4, second.asks[0].quantity),
            (100_500, 200)
        );
        assert_eq!(second.bids[0].quantity, 0);

        drop(client);
        let mut client = accept(&listener);
        send(
            &mut client,
            ORDERS,
            "2012,5,011,000001,102 ,10.0000,700,49,10:00:03.000,50,10:00:03.005,4,",
        );
        let third = next();
        assert_eq!((third.seq, third.flags), (5, 0));
        assert_eq!(third.bids[0].quantity, 700);
        assert_eq!(third.asks[0].quantity, 200);

        stop.store(true, Ordering::Relaxed);
        feed.join().unwrap().unwrap();
    });
}
