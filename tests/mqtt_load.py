"""Reproducible loopback MQTT load. Always launches its own isolated local broker."""
import argparse
import asyncio
from collections import Counter
from contextlib import contextmanager
import json
from math import ceil
import os
from pathlib import Path
import secrets
import ssl
import struct
import subprocess
import tempfile
from time import perf_counter as now, sleep

from mqtt_observation import add_report_args, recording, resident_kib, written_bytes
from test_broker import HOST, ROOT, field, ports

RELEASE = Path(os.environ.get('CARGO_TARGET_DIR', ROOT/'target'))/'release'


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


@contextmanager
def broker(directory, clients, tls):
    mqtt, status, _ = ports()
    with tempfile.TemporaryDirectory(prefix='motemq-load-') as data:
        password = secrets.token_hex(16)
        env = dict(PATH=os.environ['PATH'], HOME=os.environ['HOME'], MOTEMQ_DATA_DIR=data,
                   MOTEMQ_MQTT_PORT=mqtt, MOTEMQ_STATUS_PORT=status,
                   MOTEMQ_STATUS_TOKEN=secrets.token_hex(32), MOTEMQ_MQTT_PASSWORD=password,
                   MOTEMQ_LIMIT_CONNECTIONS=str(clients))

        context = None
        if tls:
            from test_tls import certificates
            pki = Path(data)
            certificates(pki)
            env.update(MOTEMQ_TLS_MODE='server', MOTEMQ_TLS_CERT=str(pki/'broker.crt'),
                       MOTEMQ_TLS_KEY=str(pki/'broker.key'))
            context = ssl.create_default_context(cafile=str(pki/'root.crt'))

        def snapshot():
            return json.loads(subprocess.check_output(
                [directory/'motemqctl', 'status'], env=env, timeout=4, stderr=subprocess.PIPE))

        with subprocess.Popen([directory/'motemq-broker'], env=env, stdout=subprocess.DEVNULL) as proc:
            try:
                deadline = now() + 10
                while True:
                    check(proc.poll() is None, 'Broker exited during startup')
                    try:
                        snapshot()
                        break
                    except subprocess.CalledProcessError:
                        if now() >= deadline:
                            raise
                        sleep(.04)
                yield int(mqtt), password.encode(), snapshot, proc.pid, context
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        raise
                check(proc.returncode == 0, f'Broker exited with {proc.returncode}')


def frame(kind, body):
    size = len(body)
    if size < 128:
        return bytes([kind, size]) + body
    check(size <= 65536, 'Unexpected frame length')
    header = bytearray([kind])
    while size >= 128:
        header.append(128 | (size & 127))
        size >>= 7
    header.append(size)
    return bytes(header) + body


async def read(reader, expected):
    kind, size = await reader.readexactly(2)
    check(kind == expected, f'Expected 0x{expected:02x}, received 0x{kind:02x}')
    if size >= 128:
        size &= 127
        for shift in (7, 14):
            byte = (await reader.readexactly(1))[0]
            size |= (byte & 127) << shift
            if byte < 128:
                break
        check(0 < byte < 128 and size <= 65536, 'Invalid MQTT Remaining Length')
    return await reader.readexactly(size)


def latency(values):
    samples = sorted(values)
    result = {f'p{p}': round(1000 * samples[ceil(len(samples)*p/100) - 1], 3)
              for p in (50, 95, 99)}
    result['p99_9'] = round(1000 * samples[ceil(len(samples)*999/1000) - 1], 3)
    result['max'] = round(1000 * samples[-1], 3)
    return result


def topic(index, suffix='reading'):
    return f'local/bench/{index}/{suffix}'.encode()


class Histogram:
    """Keep 10 us bins across rounds, never a history of all packets."""

    def __init__(self):
        self.bins = Counter()
        self.maximum = 0

    def add(self, seconds):
        self.bins.update(round(t * 100_000) for t in seconds)
        self.maximum = max(self.maximum, max(seconds))

    def summary(self):
        count = sum(self.bins.values())
        ranks = iter((('p50', 500), ('p95', 950), ('p99', 990), ('p99_9', 999)))
        result = {'max': round(self.maximum * 1000, 3)}
        name, rank = next(ranks)
        seen = 0
        for key in sorted(self.bins):
            seen += self.bins[key]
            while seen * 1000 >= count * rank:
                result[name] = min(key / 100, result['max'])
                name, rank = next(ranks, (None, None))
                if name is None:
                    return result
        raise ValueError('Empty latency histogram')


async def run(args, port, password, snapshot, pid, context, report=None):
    writers = []
    connect_times = []
    delivery_times = []
    ack_times = []
    limit = asyncio.Semaphore(64)

    tls_versions = set()
    rss = {}

    def sample(stage):
        if args.capacity:
            rss[stage] = int(subprocess.check_output(['ps', '-p', str(pid), '-o', 'rss='], timeout=5))

    async def check_full(rejections):
        # No MQTT bytes sent. The transport quota must reject even a pending handshake.
        reader, writer = await asyncio.open_connection(HOST, port)
        try:
            check(await asyncio.wait_for(reader.read(1), timeout=4) == b'',
                  'Excess connection was not closed')
        finally:
            writer.close()
            await writer.wait_closed()
        stats = snapshot()
        limits = stats['mqttLimits']
        check(stats['connections'] == limits['occupiedConnections'] ==
              limits['maxConnections'] == args.clients and
              int(limits['rejectedConnections']) == rejections, 'Quota counters mismatch')
        return int(limits['rejectedConnections'])

    async def released():
        deadline = now() + 10
        while True:
            stats = snapshot()
            occupied = stats['mqttLimits']['occupiedConnections']
            if not occupied:
                check(stats['connections'] == 0, 'Unexpected live connection after disconnect')
                return occupied
            check(now() < deadline, 'Broker did not release all connections')
            await asyncio.sleep(.025)

    async def connect(index, reconnect=False):
        # MQTT 5 publishers, MQTT 3.1.1 subscribers. Keep Alive disabled in this isolated run.
        version = 5 if index < args.pairs else 4
        persistent = args.durable and version == 4
        packet = frame(0x10, field(b'MQTT') + bytes([version, 0xc0 if persistent else 0xc2, 0, 0])
                       + (b'\0' if version == 5 else b'') + field(f'bench{index}'.encode())
                       + field(b'local') + field(password))
        async with limit:
            start = now()
            reader, writer = await asyncio.open_connection(HOST, port, ssl=context)
            writers.append(writer)
            if context is not None:
                tls = writer.get_extra_info('ssl_object')
                check(tls is not None and tls.getpeercert(), 'Missing verified TLS peer')
                tls_versions.add(tls.version())
            writer.write(packet)
            ack = await read(reader, 0x20)
            expected = bytes([int(persistent and reconnect), 0])
            check(ack[:2] == expected and (version == 5 or len(ack) == 2),
                  'CONNECT refused or wrong Session Present')
            connect_times.append(now() - start)
            return reader, writer

    async def subscribe(index, client):
        reader, writer = client
        key = topic(index, '+' if args.pattern == 'wildcard' else 'reading')
        if args.pattern == 'middle':
            key = key.replace(b'/bench/', b'/+/')
        writer.write(frame(0x82, b'\0\1' + field(key) + bytes([args.qos])))
        check(await read(reader, 0x90) == bytes([0, 1, args.qos]), 'SUBSCRIBE refused')

    async def exchange(index):
        nonlocal peak_rss
        upstream, publisher = clients[index]
        downstream, subscriber = clients[args.pairs + index]
        prefix = field(topic(index))
        for sequence in range(offset, offset + args.messages):
            payload = struct.pack('!II24x', index, sequence % (1 << 32))
            mid = struct.pack('!H', sequence % 65535 + 1) if args.qos else b''
            wire = frame(0x30 | args.qos << 1, prefix + mid + b'\0' + payload)
            started = now()
            publisher.write(wire)
            if args.qos:
                check(await read(upstream, 0x40) == mid, 'Missing or negative PUBACK')
                ack_times.append(now() - started)
            packet = await read(downstream, 0x30 | args.qos << 1)
            end = now()
            outgoing = packet[len(prefix):len(prefix)+2] if args.qos else b''
            check(packet == prefix + outgoing + payload and outgoing != b'\0\0',
                  'Wrong topic, sequence, packet ID or payload')
            if args.qos:
                subscriber.write(b'\x40\2' + outgoing)
            delivery_times.append(end - started)
            if args.disk_io and len(delivery_times) % 1024 == 0:
                peak_rss = max(peak_rss, resident_kib(pid))

    async def barrier(client):
        reader, writer = client
        writer.write(b'\xc0\0')
        check(await read(reader, 0xd0) == b'', 'Unexpected trailing message')

    async def disconnect(client):
        # Let the broker close TCP first. Otherwise repeated local runs can
        # exhaust the client's ephemeral ports with sockets in TIME_WAIT.
        reader, writer = client
        writer.write(b'\xe0\0')
        check(await reader.read(1) == b'', 'Unexpected packet after DISCONNECT')
        writer.close()
        await writer.wait_closed()

    try:
        sample('ready')
        start = now()
        clients = await asyncio.gather(*(connect(i) for i in range(args.clients)))
        connect_seconds = now() - start
        sample('connected')
        if args.capacity:
            await check_full(1)
        subscribers = clients[args.pairs:]
        if args.pattern == 'idle':
            subscribers = subscribers[:args.pairs]
        start = now()
        await asyncio.gather(*(subscribe(i, c) for i, c in enumerate(subscribers)))
        subscribe_seconds = now() - start
        sample('subscribed')
        if args.hold_seconds:
            await asyncio.sleep(args.hold_seconds)
        if args.durable:
            initial = int(snapshot()['mqttStorage']['commits'])
        ready_rss = resident_kib(pid) if args.disk_io else 0
        baseline = written_bytes(pid) if args.disk_io else None
        if args.seconds:
            acks, deliveries = Histogram(), Histogram()
        peak = ready_rss
        rounds = 0
        start = now()
        while True:
            offset = rounds * args.messages
            peak_rss = ready_rss if not rounds else finished
            delivery_times.clear()
            ack_times.clear()
            await asyncio.gather(*(exchange(i) for i in range(args.pairs)))
            elapsed = now() - start
            # Each subscriber's final PUBACK precedes PINGREQ on the same socket.
            await asyncio.gather(*(barrier(c) for c in clients))
            confirmed = now() - start
            if baseline is not None:
                written = written_bytes(pid) - baseline
                check(written >= 0, 'Broker disk write counter decreased')
            sample('delivered')
            stats = snapshot()
            rounds += 1
            count = args.pairs * args.messages * rounds
            observed = {key: int(stats[key]) for key in
                        ('connections', 'subscriptions', 'published', 'delivered', 'dropped')}
            check(observed == dict(connections=args.clients, subscriptions=len(subscribers),
                                   published=count, delivered=count, dropped=0),
                  f'Broker counters mismatch: {observed}')
            check(len(delivery_times) == args.messages * args.pairs, 'Incomplete sample')
            if args.durable:
                storage = stats['mqttStorage']
                check(int(storage['pendingDeliveries']) == 0, 'Unconfirmed deliveries after PING')
            finished = resident_kib(pid) if args.disk_io else 0
            peak = max(peak, peak_rss, finished)
            if not args.seconds:
                break
            acks.add(ack_times)
            deliveries.add(delivery_times)
            point = dict(elapsed=round(confirmed, 6), verified=count, rss_kib=finished,
                         peak_rss_kib=max(peak_rss, finished), written_bytes=written,
                         publish_ack_ms=latency(ack_times), pending=int(storage['pendingDeliveries']),
                         commits=int(storage['commits']) - initial, cache_bytes=int(storage['cacheBytes']),
                         write_buffer_bytes=int(storage['writeBufferBytes']))
            report.update('running', sample=point, verified=count, rounds=rounds)
            if confirmed >= args.seconds:
                break
        result = dict(**observed, verified=count, pattern=args.pattern, qos=args.qos,
                      pairs=args.pairs, messages_per_pair=args.messages * rounds, payload_bytes=32,
                      subscribe_seconds=round(subscribe_seconds, 6),
                      connect_seconds=round(connect_seconds, 6), connect_ms=latency(connect_times),
                      delivery_ms=deliveries.summary() if args.seconds else latency(delivery_times),
                      seconds=round(elapsed, 6),
                      messages_per_second=round(count/elapsed, 1))
        if baseline is not None:
            result.update(written_bytes=written, finished_rss_kib=finished,
                          sampled_peak_rss_kib=peak)
        if args.qos:
            result['publish_ack_ms'] = acks.summary() if args.seconds else latency(ack_times)
        if args.durable:
            result['sync_commits'] = int(storage['commits']) - initial
            result.update(durable=True, confirmed_seconds=round(confirmed, 6),
                          confirmed_per_second=round(count/confirmed, 1))
        if args.seconds:
            await asyncio.sleep(args.cooldown)
            await asyncio.gather(*(barrier(c) for c in clients))
            result.update(rounds=rounds, ready_rss_kib=ready_rss, idle_rss_kib=resident_kib(pid))
        await asyncio.gather(*(disconnect(c) for c in clients))
        if args.seconds:
            result.update(occupied_after=await released(), disconnected_rss_kib=resident_kib(pid))
        writers.clear()
        del clients, subscribers
        if args.reconnect:
            # Release every slot before reusing the same IDs at the connection limit.
            await released()
            sample('released')
            connect_times.clear()
            start = now()
            clients = await asyncio.gather(*(connect(i, True) for i in range(args.clients)))
            result.update(reconnect_seconds=round(now()-start, 6),
                          reconnect_ms=latency(connect_times), reconnected=len(clients))
            await asyncio.gather(*(barrier(c) for c in clients))
            sample('reconnected')
            if args.capacity:
                result['rejected_extra'] = await check_full(2)
            stats = snapshot()
            expected = observed['subscriptions'] if args.durable else 0
            check(stats['connections'] == args.clients and stats['subscriptions'] == expected,
                  'Unexpected state after reconnect')
            if args.durable:
                result['resumed'] = args.clients - args.pairs
            await asyncio.gather(*(disconnect(c) for c in clients))
            writers.clear()
            if args.capacity:
                result['occupied_after'] = await released()
                sample('finished')
                result.update(broker_rss_kib=rss, hold_seconds=args.hold_seconds)
        if context is not None:
            check(len(tls_versions) == 1, 'Inconsistent TLS versions')
            result['tls_version'] = tls_versions.pop()
        return result
    finally:
        for writer in writers:
            writer.close()
        await asyncio.gather(*(w.wait_closed() for w in writers), return_exceptions=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bin-dir', type=Path, default=RELEASE)
    parser.add_argument('--clients', type=int, default=256)
    parser.add_argument('--pairs', type=int, default=8)
    parser.add_argument('--messages', type=int, default=500, help='messages per publisher')
    parser.add_argument('--pattern', choices=['idle', 'exact', 'wildcard', 'middle'], default='exact')
    parser.add_argument('--qos', type=int, choices=[0, 1], default=1)
    parser.add_argument('--tls', action='store_true',
                        help='use TLS with a fresh test CA and verify the broker certificate')
    parser.add_argument('--durable', action='store_true',
                        help='use persistent MQTT 3.1.1 subscriber sessions with QoS 1')
    parser.add_argument('--reconnect', action='store_true',
                        help='disconnect, reclaim all slots and reconnect the same client IDs')
    parser.add_argument('--disk-io', action='store_true',
                        help='sample broker writes, peak and ending RSS on Linux or macOS')
    parser.add_argument('--capacity', action='store_true',
                        help='measure broker RSS with ps, verify quota rejection and reconnect all clients')
    parser.add_argument('--hold-seconds', type=int, default=0,
                        help='in capacity mode, hold all subscriptions idle before sending (0..120)')
    parser.add_argument('--seconds', type=int, default=0,
                        help='repeat durable rounds on the same sockets for at least this many seconds')
    parser.add_argument('--cooldown', type=int, default=0,
                        help='seconds to hold connections idle after the last durable round')
    add_report_args(parser)
    args = parser.parse_args()
    if not 0 <= args.hold_seconds <= 120 or (args.hold_seconds and not args.capacity):
        parser.error('--hold-seconds requires --capacity and a value in 0..120')
    if args.capacity:
        args.reconnect = True
    if not 0 <= args.seconds <= 86400 or not 0 <= args.cooldown <= 600:
        parser.error('Require 0..86400 seconds and 0..600 cooldown')
    if args.cooldown and not args.seconds:
        parser.error('--cooldown requires --seconds')
    if args.seconds and (not args.durable or not args.disk_io or not args.report_dir or args.reconnect):
        parser.error('--seconds requires --durable --disk-io --report-dir without reconnect or capacity')
    if args.durable and args.qos != 1:
        parser.error('--durable requires QoS 1')
    if not 2 <= args.clients <= 10_000 or not 1 <= args.pairs <= args.clients // 2:
        parser.error('Require 2..10000 clients and at least two clients per pair')
    if args.messages < 1 or args.messages * args.pairs > 1_000_000:
        parser.error('Require 1..1000000 total messages')
    with recording(args, 'load') as report:
        with broker(args.bin_dir, args.clients, args.tls) as target:
            port, password, snapshot, pid, context = target
            report.update('running', broker_pid=pid)
            task = run(args, port, password, snapshot, pid, context, report)
            result = asyncio.run(asyncio.wait_for(task, timeout=180 + args.hold_seconds + args.seconds + args.cooldown))
        report.finish(result)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
