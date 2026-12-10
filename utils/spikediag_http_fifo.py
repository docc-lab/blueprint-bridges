#!/usr/bin/env python3
"""Decode pipelined ComposePost HTTP traffic from an Ethernet pcap.

This deliberately supports the tested Social Network workload only: requests begin
with POST /ComposePost? and each successful response occupies one 119-byte TCP data
segment. Unexpected response framing fails explicitly. It is not a general HTTP
parser. Capture before wrk starts, with tcpdump -s 0, and check capture drop counts.

Requests are paired FIFO even when wrk sends several requests before receiving a
response. spikediag_analyze uses this decoder for port 2000. Latency is measured
from actual transmission; this DeathStarBench wrk2 build reports the same quantity.
"""
import argparse
import collections
import csv
import json
from pathlib import Path

from spikediag_analyze import packets, SYN


def analyse(path, with_connections=False, with_sequences=False):
    pending = collections.defaultdict(collections.deque)
    previous = {}
    streams = {}
    pairs = []
    counts = collections.Counter()
    max_pending = 0

    def consume(ts, src, sport, dst, dport, payload_length, head, seq):
        nonlocal max_pending
        if dport == 2000 and head.startswith(b'POST /ComposePost?'):
            key = (bytes(src), sport, bytes(dst))
            pending[key].append((ts, seq))
            counts['requests'] += 1
            max_pending = max(max_pending, len(pending[key]))
        elif sport == 2000:
            if payload_length != 119 or not head.startswith(b'HTTP/1.1 200 OK\r\n'):
                raise ValueError(f'{path}: unsupported HTTP response at {ts}: '
                                 f'{payload_length} bytes, prefix {head!r}; use a full HTTP stream decoder')
            key = (bytes(dst), dport, bytes(src))
            counts['responses'] += 1
            if not pending[key]:
                raise ValueError(f'{path}: response without a captured request at {ts}')
            sent, request_seq = pending[key].popleft()
            # The preceding response bounds time spent waiting on this connection;
            # this is not an application tracing measurement of service start.
            earliest = max(sent, previous.get(key, sent))
            pair = (sent, ts, earliest)
            if with_connections:
                pair += (key,)
            if with_sequences:
                pair += (request_seq,)
            pairs.append(pair)
            previous[key] = ts

    for ts, src, sport, dst, dport, seq, ack, flags, window, length, head in packets(path):
        if 2000 not in (sport, dport):
            continue
        key = (bytes(src), sport, bytes(dst), dport)
        if key not in streams:
            streams[key] = {'base': (seq + bool(flags & SYN)) & 0xffffffff, 'next': 0, 'waiting': {}}
        stream = streams[key]
        if not length:
            continue
        relative = (seq - stream['base']) & 0xffffffff
        end = relative + length
        if end <= stream['next']:
            counts['duplicate_data_segments'] += 1
            continue
        if relative < stream['next']:
            raise ValueError(f'{path}: partially overlapping TCP segment at {ts}')
        if relative in stream['waiting']:
            counts['duplicate_data_segments'] += 1
            continue
        stream['waiting'][relative] = (ts, src, sport, dst, dport, length, head, seq)
        stream['available_at'] = max(ts, stream.get('available_at', ts))
        if relative > stream['next']:
            counts['out_of_order_segments'] += 1
        while stream['next'] in stream['waiting']:
            packet = stream['waiting'].pop(stream['next'])
            stream['next'] += packet[5]
            if packet[2] == 2000:
                # A response beyond a TCP hole is unavailable to wrk until the
                # missing bytes arrive, even if its packet arrived earlier.
                packet = (max(packet[0], stream['available_at']),) + packet[1:]
            consume(*packet)
    gaps = sum(len(s['waiting']) for s in streams.values())
    if gaps:
        raise ValueError(f'{path}: {gaps} data segments behind unresolved TCP gaps; capture is incomplete')
    metadata = dict(counts, paired=len(pairs), pending=sum(map(len, pending.values())),
                    max_outstanding_per_connection=max_pending)
    return pairs, metadata


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('pcap', type=Path)
    parser.add_argument('--csv', type=Path, help='save request, response and preceding-response timestamps')
    args = parser.parse_args()
    pairs, metadata = analyse(args.pcap)
    if args.csv:
        with args.csv.open('w') as out:
            writer = csv.writer(out)
            writer.writerow(['sent_unix_s', 'response_unix_s', 'earliest_service_unix_s'])
            writer.writerows(pairs)
    print(json.dumps(metadata, indent=2))


if __name__ == '__main__':
    main()
