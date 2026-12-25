#!/usr/bin/env python3
"""Print what mkt_us_sip publishes over ZMQ.

us_sip_sub.py tcp://127.0.0.1:6321 [topic prefix, e.g. trade/ or quote/AAPL/]
"""
import struct
import sys

import zmq

# TfMsg in src/tf_mkt/msg.rs
LAYOUT = struct.Struct("<HHHBBiIQ16s5q4d24f")
FIELDS = ("version flags asset kind venue side factor_mask seq symbol "
          "match_us send_us recv_us publish_us update_id bid bid_size ask ask_size").split()


def decode(raw):
    m = dict(zip(FIELDS, LAYOUT.unpack(raw)))
    m["symbol"] = m["symbol"].rstrip(b"\0").decode()
    return m


def main():
    sub = zmq.Context().socket(zmq.SUB)
    sub.setsockopt(zmq.RCVHWM, 200_000)
    sub.setsockopt_string(zmq.SUBSCRIBE, sys.argv[2] if len(sys.argv) > 2 else "")
    sub.connect(sys.argv[1])
    while True:
        topic, raw = sub.recv_multipart()
        m = decode(raw)
        if m["kind"] == 1:
            what = f"{m['bid']} x {m['bid_size']:g}  /  {m['ask']} x {m['ask_size']:g}"
        else:
            what = f"{m['bid']} x {m['bid_size']:g}"
        print(f"{topic.decode():<18} seq={m['seq']} flags={m['flags']} "
              f"delay_ms={(m['recv_us'] - m['send_us']) / 1000:.1f}  {what}", flush=True)


if __name__ == "__main__":
    main()
