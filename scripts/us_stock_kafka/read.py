#!/usr/bin/env python3
"""Reads slices of us-stock-sip and prints a summary. Needs confluent-kafka and protobuf.

  protoc --python_out=. us_stock_slice.proto
  python3 read.py --from 2026-12-23T15:00:00+00:00 --count 20 --symbol AAPL
"""
import argparse
import zlib
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition

import us_stock_slice_pb2 as pb

ap = argparse.ArgumentParser()
ap.add_argument("--brokers", default="10.61.10.32:9092")
ap.add_argument("--topic", default="us-stock-sip")
ap.add_argument("--from", dest="start", type=datetime.fromisoformat, help="default: only new slices")
ap.add_argument("--count", type=int, default=20)
ap.add_argument("--symbol")
a = ap.parse_args()

c = Consumer({"bootstrap.servers": a.brokers, "group.id": "us_stock_read", "enable.auto.commit": False,
              "fetch.message.max.bytes": 10485760})
part = TopicPartition(a.topic, 0, int(a.start.timestamp() * 1000) if a.start else -1)
if a.start:
    [part] = c.offsets_for_times([part], 10)
c.assign([part])
for _ in range(a.count):
    m = c.poll(15)
    if m is None or m.error():
        raise SystemExit(m.error() if m else "no slice within 15 s")
    s = pb.UsStockSlice()
    s.ParseFromString(zlib.decompress(m.value()))
    print(datetime.fromtimestamp(s.ts / 1000), s.period, f"bytes={len(m.value())}",
          f"tickers={len(s.symbol_infos)} trades={sum(len(i.trades) for i in s.symbol_infos)}",
          f"quotes={sum(i.quotes for i in s.symbol_infos)}")
    for i in s.symbol_infos:
        if i.symbol == a.symbol:
            print(i)
