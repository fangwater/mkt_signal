#!/usr/bin/env python3
"""Print what mkt_us_sip publishes over ZMQ.

sub.py tcp://127.0.0.1:6321 [topic prefix, e.g. trade/ or quote/AAPL/]
"""
import struct
import sys

import zmq

# UsStockSipMsg in src/mkt_us_sip/msg.rs
LAYOUT = struct.Struct("<IBcHQ16s3q4dcc4scc")
FIELDS = ("msg_type kind tape flags seq symbol sip_ns recv_us trade_id "
          "bid bid_size ask ask_size bid_exchange ask_exchange conditions inferred_side side_basis").split()


def decode(raw):
    m = dict(zip(FIELDS, LAYOUT.unpack(raw)))
    for k in ("tape", "symbol", "bid_exchange", "ask_exchange", "conditions",
              "inferred_side", "side_basis"):
        m[k] = m[k].rstrip(b"\0").decode()
    return m


def main():
    sub = zmq.Context().socket(zmq.SUB)
    sub.setsockopt(zmq.RCVHWM, 200_000)
    sub.setsockopt_string(zmq.SUBSCRIBE, sys.argv[2] if len(sys.argv) > 2 else "")
    sub.connect(sys.argv[1])
    while True:
        topic, raw = sub.recv_multipart()
        m = decode(raw)
        what = f"{m['bid']} x {m['bid_size']:g} {m['bid_exchange']}"
        if m["kind"] == 1:
            what += f"  /  {m['ask']} x {m['ask_size']:g} {m['ask_exchange']}"
        else:
            what += f"  {m['inferred_side']} {m['side_basis']}"
        print(f"{topic.decode():<18} seq={m['seq']} flags={m['flags']} cond={m['conditions']!r} "
              f"delay_ms={m['recv_us'] / 1e3 - m['sip_ns'] / 1e6:.1f}  {what}", flush=True)


if __name__ == "__main__":
    main()
