"""QoS 1 loopback fan-out and shared consumption, including optional soak cycles."""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import sys
from time import perf_counter as now

from mqtt_load import HOST, RELEASE, broker, check, field, frame, latency, read
from mqtt_observation import add_report_args, recording, written_bytes

TOPIC = field(b'local/jobs/new')
FILTER = b'local/jobs/+'
SHARED = b'$share/workers/' + FILTER


def payload(sequence, size):
    if size == 32:
        return struct.pack('!Q24x', sequence)
    prefix = struct.pack('!Q', sequence)
    return prefix + hashlib.shake_128(prefix).digest(size - len(prefix))


def window_latency(samples):
    # The first window of this round includes any reader warm-up.
    return dict(first=round(1000 * samples[0], 3), **latency(samples))


async def run(args, report, port, password, snapshot, pid, _context):
    count = args.subscribers + args.workers + 1
    copies = args.subscribers + int(args.workers > 0)
    gate = asyncio.Semaphore(64)
    writers = []
    totals = [0] * args.workers
    held = None

    def holds_first(index):
        return args.hold_first and index == args.subscribers + 1

    def rss():
        return int(subprocess.check_output(['ps', '-p', str(pid), '-o', 'rss='], timeout=5))

    def storage(status):
        # Older binaries do not expose storage statistics.
        if 'mqttStorage' not in status:
            return None
        return {key: int(value) for key, value in status['mqttStorage'].items()}

    async def connect(index, resume):
        # MQTT 5 for the publisher and the optional one-slot worker.
        version = 5 if index == 0 or holds_first(index) else 4
        persistent = args.durable and index != 0
        properties = b'\x08\x11\xff\xff\xff\xff\x21\0\1' if holds_first(index) else b'\0'
        packet = frame(0x10, field(b'MQTT') + bytes([version, 0xc0 if persistent else 0xc2, 0, 0])
                       + (properties if version == 5 else b'') + field(f'peer{index:05d}'.encode())
                       + field(b'local') + field(password))
        async with gate:
            reader, writer = await asyncio.open_connection(HOST, port)
            writers.append(writer)
            writer.write(packet)
            ack = await read(reader, 0x20)
            check(ack[:2] == bytes([int(persistent and resume), 0]), 'CONNECT rejected or bad resume')
            return reader, writer

    async def subscribe(index, peer):
        reader, writer = peer
        key = FILTER if index < args.subscribers else SHARED
        header = b'\0\1\0' if holds_first(index + 1) else b'\0\1'
        writer.write(frame(0x82, header + field(key) + b'\1'))
        check(await read(reader, 0x90) == header + b'\1', 'SUBSCRIBE rejected')

    async def setup(resume):
        peers = await asyncio.gather(*(connect(i, resume) for i in range(count)))
        if not (args.durable and resume):
            await asyncio.gather(*(subscribe(i, c) for i, c in enumerate(peers[1:])))
        return peers

    async def release(peers):
        async def close(peer):
            reader, writer = peer
            writer.write(b'\xe0\0')
            check(await reader.read(1) == b'', 'Unexpected delivery at disconnect')
            writer.close()
            await writer.wait_closed()

        await asyncio.gather(*(close(peer) for peer in peers))
        writers.clear()
        deadline = now() + 15
        while True:
            status = snapshot()
            if status['mqttLimits']['occupiedConnections'] == 0:
                check(status['connections'] == 0, 'Live sessions after releasing all slots')
                return
            check(now() < deadline, 'Leaked connection slot')
            await asyncio.sleep(.025)

    async def receive(peer, sequences, bodies):
        reader, writer = peer
        for seq in sequences:
            packet = await read(reader, 0x32)
            mid = packet[len(TOPIC):len(TOPIC)+2]
            check(mid != b'\0\0' and len(mid) == 2 and packet == TOPIC + mid + bodies[seq],
                  f'Bad destination, duplicate, sequence or payload at {seq}')
            writer.write(b'\x40\2' + mid)
        return peer

    async def window(start, stop):
        nonlocal held
        upstream, publisher = peers[0]
        ids = [struct.pack('!H', seq % 65535 + 1) for seq in range(start, stop)]
        bodies = {seq: payload(seq, args.payload_bytes) for seq in range(start, stop)}
        packets = b''.join(frame(0x32, TOPIC + mid + b'\0' + bodies[seq])
                           for seq, mid in enumerate(ids, start))
        sent_at = now()
        publisher.write(packets)
        for mid in ids:
            ack = await read(upstream, 0x40)
            check(ack[:2] == mid, 'Out-of-order PUBACK')
            if len(ack) != 2:
                raise RuntimeError(f'Unexpected PUBACK reason 0x{ack[2]:02x} for packet {int.from_bytes(mid, "big")}')
        ack_seconds = now() - sent_at
        jobs = [receive(peers[1+i], range(start, stop), bodies) for i in range(args.subscribers)]
        # Fixed-width IDs sort in numeric order. Verify the exact owner, not
        # only the group total. Each socket has at most one active reader.
        offset = int(args.hold_first)
        active_workers = args.workers - offset
        if args.hold_first and held is None:
            packet = await read(peers[1 + args.subscribers][0], 0x32)
            held = packet[len(TOPIC):len(TOPIC)+2]
            check(len(held) == 2 and held != b'\0\0' and packet == TOPIC + held + b'\0' + bodies[start],
                  'One-slot worker did not rejoin at the start of the round')
            totals[0] += 1
            start += 1
        for seq in range(start, min(stop, start + active_workers)):
            index = 1 + (seq - round_start - 1) % active_workers if args.hold_first else seq % args.workers
            expected = range(seq, stop, active_workers)
            jobs.append(receive(peers[1 + args.subscribers + index], expected, bodies))
            totals[index] += len(expected)
        readers = await asyncio.gather(*jobs)
        if args.ack_barrier:
            # Different sockets can race. A PING after the last PUBACK on
            # each reader lets the broker finish that window before the next.
            # Include this in window time, never in publisher PUBACK latency.
            await asyncio.gather(*(barrier(peer) for peer in readers))
        return ack_seconds

    async def barrier(peer):
        reader, writer = peer
        writer.write(b'\xc0\0')
        check(await read(reader, 0xd0) == b'', 'Duplicate or extra delivery')

    try:
        peers = await setup(False)
        ready_storage = storage(snapshot())
        ready = rss()
        baseline = written_bytes(pid) if args.disk_io else None
        report.update('running', broker_pid=pid, connections=count, ready_rss_kib=ready,
                      ready_storage=ready_storage)
        started = now()
        checkpoint = started
        recycle = started
        sent = rounds = cycles = 0
        active = 0.0
        samples = []
        low = high = ready
        while True:
            times = []
            acknowledgements = []
            before = now()
            round_start = sent
            end = sent + args.messages
            while sent < end:
                last = min(sent + args.window, end)
                start = now()
                acknowledgements.append(await asyncio.wait_for(window(sent, last), timeout=30))
                times.append(now() - start)
                if args.rate:
                    # Pace each burst independently. A stall must not produce
                    # a catch-up flood, and sleep is excluded from latency.
                    delay = (last - sent) / args.rate - times[-1]
                    if delay > 0:
                        await asyncio.sleep(delay)
                sent = last
            active += now() - before
            await asyncio.gather(*(barrier(peer) for peer in peers))
            if args.hold_first:
                check(storage(snapshot())['pendingDeliveries'] == 1, 'Extra work behind the held message')
                worker = peers[1 + args.subscribers]
                worker[1].write(b'\x40\2' + held)
                await barrier(worker)
                held = None
            status = snapshot()
            observed = [int(status[key]) for key in
                        ('connections', 'subscriptions', 'sharedSubscriptions', 'sharedConsumers',
                         'published', 'delivered', 'dropped')]
            check(observed == [count, count-1, int(args.workers > 0), args.workers,
                               sent, sent * copies, 0], f'Counter mismatch: {observed}')
            rounds += 1
            stats = storage(status)
            if stats is not None:
                check(stats['pendingDeliveries'] == 0, 'Unacknowledged deliveries after PING')
            memory = rss()
            low, high = min(low, memory), max(high, memory)
            elapsed = now() - started
            if rounds == 1 or now() - checkpoint >= 30 or elapsed >= args.seconds:
                samples.append(dict(elapsed=round(elapsed, 3), published=sent, rss_kib=memory, storage=stats,
                                    cycles=cycles, window_ms=window_latency(times),
                                    publish_ack_ms=window_latency(acknowledgements)))
                if baseline is not None:
                    delta = written_bytes(pid) - baseline
                    check(delta >= 0, 'Process write counter regressed')
                    samples[-1]['written_bytes'] = delta
                report.update('running', sample=samples[-1], rounds=rounds, verified=sent * copies,
                              dropped=observed[-1], max_rss_kib=high)
                if args.seconds:
                    print(f'{elapsed:.1f}s  rounds={rounds}  reconnects={cycles}  '
                          f'published={sent}  verified={sent * copies}  rss_kib={memory}  storage={stats}',
                          file=sys.stderr, flush=True)
                checkpoint = now()
            if elapsed >= args.seconds:
                break
            if args.recycle and now() - recycle >= args.recycle:
                await release(peers)
                peers = await setup(True)
                recycle = now()
                cycles += 1
        await release(peers)
        check(sum(totals) == (sent if args.workers else 0), 'Incomplete group')
        if args.hold_first:
            check(totals[0] == rounds and min(totals[1:]) == max(totals[1:]), 'Unbalanced healthy workers')
        disk = {}
        if baseline is not None:
            total = samples[-1]['written_bytes']
            disk = dict(written_bytes=total,
                        written_per_payload_byte=round(total / (sent * copies * args.payload_bytes), 3))
        return dict(connections=count, workers=args.workers, subscribers=args.subscribers,
                    durable=args.durable, window=args.window, messages_per_round=args.messages,
                    ack_barrier=args.ack_barrier,
                    payload_bytes=args.payload_bytes,
                    rounds=rounds, reconnects=cycles, seconds=round(elapsed, 3),
                    active_seconds=round(active, 6), published=sent, verified=sent*copies,
                    publishes_per_second=round(sent/active, 1),
                    deliveries_per_second=round(sent*copies/active, 1),
                    worker_min=min(totals, default=0), worker_max=max(totals, default=0),
                    dropped=observed[-1], occupied_after=0, ready_rss_kib=ready,
                    min_rss_kib=low, max_rss_kib=high, finished_rss_kib=rss(), samples=samples,
                    ready_storage=ready_storage, finished_storage=storage(snapshot()),
                    **disk,
                    **({'rate': args.rate} if args.rate else {}),
                    **({'held_rounds': totals[0]} if args.hold_first else {}))
    finally:
        for writer in writers:
            writer.close()
        await asyncio.gather(*(w.wait_closed() for w in writers), return_exceptions=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bin-dir', type=Path, default=RELEASE)
    parser.add_argument('--workers', type=int, default=0, help='members in one shared group')
    parser.add_argument('--subscribers', type=int, default=0, help='ordinary subscribers')
    parser.add_argument('--messages', type=int, default=256, help='publications per round')
    parser.add_argument('--payload-bytes', type=int, default=32, help='payload size including sequence, 8..61440')
    parser.add_argument('--window', type=int, default=8, help='publications per burst, 1..32')
    parser.add_argument('--durable', action='store_true', help='persistent subscriber sessions')
    parser.add_argument('--ack-barrier', action='store_true',
                        help='wait for PINGRESP from acknowledging subscribers after every window')
    parser.add_argument('--hold-first', action='store_true',
                        help='hold the first shared PUBACK until all other deliveries finish each round')
    parser.add_argument('--seconds', type=int, default=0, help='minimum run time, 0 runs one round')
    parser.add_argument('--rate', type=int, default=0, help='target publications/sec in windows, 0 runs unpaced')
    parser.add_argument('--recycle', type=int, default=0, help='reconnect all peers every N seconds')
    parser.add_argument('--disk-io', action='store_true', help='sample broker process writes on Linux or macOS')
    add_report_args(parser)
    args = parser.parse_args()
    if args.rate < 0:
        parser.error('Require a nonnegative rate')
    if not 8 <= args.payload_bytes <= 60 * 1024:
        parser.error('Require 8..61440 payload bytes')
    total = args.workers + args.subscribers
    if min(args.workers, args.subscribers) < 0 or not 1 <= total <= 9999:
        parser.error('Provide 1..9999 receivers plus one publisher')
    if not 1 <= args.window <= 32 or not 1 <= args.messages * (args.subscribers + bool(args.workers)) <= 2_000_000:
        parser.error('Require 1..32 messages per window and 1..2000000 deliveries per round')
    if args.hold_first and (not args.durable or args.workers < 2 or args.messages < args.workers
                            or (args.messages - 1) % (args.workers - 1)):
        parser.error('Use --durable, at least two workers and 1 + N * (workers - 1) messages')
    if not 0 <= args.recycle <= args.seconds or (
            args.recycle and args.workers and not args.hold_first and args.messages % args.workers):
        parser.error('Use a nonnegative duration and a whole number of worker rotations when recycling')
    with recording(args, 'fanout') as report:
        with broker(args.bin_dir, total + 1, False) as target:
            extra = args.messages / args.rate if args.rate else 0
            result = asyncio.run(asyncio.wait_for(run(args, report, *target), timeout=args.seconds + 240 + extra))
        report.finish(result)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
