"""Opt-in TCP race between a mixed subscription window and the previous PUBACKs."""
import json
import statistics
import time
import unittest

from test_broker import receive
from test_sessions import SessionFixture, expiry, publish_frame


class MixedPressure(SessionFixture):
    def test_stalled_reader_rejects_an_entire_burst(self):
        self.check_stall(1)

    def test_stalled_reader_with_all_slots_in_flight(self):
        self.check_stall(32)

    def check_stall(self, window):
        props = expiry(0xffffffff) + b'\x21\0' + bytes([window])
        ordinary = self.connect(b'ordinary', properties=props)
        worker = self.connect(b'worker', properties=expiry(0xffffffff))
        self.subscribe(ordinary, b'local/data')
        self.subscribe(worker, b'$share/jobs/local/data')
        source = self.connect(b'publisher')
        for i in range(32):
            value = bytes([i])
            self.publish(source, value)
            worker.sendall(b'\x40\2' + self.downlink(worker, value)[0])
        for i in range(window):
            self.downlink(ordinary, bytes([i]))
        burst = b''.join(publish_frame(i, bytes([i])) for i in range(1, 33))
        samples = []
        for _ in range(12):
            start = time.perf_counter()
            source.sendall(burst)
            for i in range(1, 33):
                self.assertEqual(receive(source), (0x40, bytes([0, i, 0x97, 0])))
            samples.append(round(1000 * (time.perf_counter() - start), 3))
        self.assert_no_delivery(worker)
        self.assert_no_delivery(ordinary)
        stats = self.status()
        self.assertEqual(int(stats['dropped']), 32 * len(samples))
        self.assertEqual(int(stats['mqttStorage']['pendingDeliveries']), 32)
        print(json.dumps(dict(window=window, rejected=32 * len(samples), burst_ms=samples,
                              median_ms=statistics.median(samples))))

    def test_late_ordinary_acks(self):
        self.check_late_acks(24)

    def test_late_ordinary_acks_with_full_windows(self):
        self.check_late_acks(32)

    def check_late_acks(self, size):
        ordinary = self.connect(b'ordinary', properties=expiry(0xffffffff))
        worker = self.connect(b'worker', properties=expiry(0xffffffff))
        self.subscribe(ordinary, b'local/data')
        self.subscribe(worker, b'$share/jobs/local/data')
        source = self.connect(b'publisher')
        windows = 48
        held = b''
        rejected = 0
        for seq in range(windows):
            values = [bytes([seq, i]) for i in range(1, size + 1)]
            source.sendall(b''.join(publish_frame(i, value)
                                    for i, value in enumerate(values, 1)))
            if held:
                # Send the preceding window's ACKs on a different socket after
                # the next publish. Scheduling determines which arrives first.
                time.sleep(0.00025)
                ordinary.sendall(held)
            accepted = []
            for i, value in enumerate(values, 1):
                kind, body = receive(source)
                self.assertEqual((kind, body[:2]), (0x40, bytes([0, i])))
                if body[2:]:
                    self.assertEqual(body[2:], b'\x97\0')
                    rejected += 1
                else:
                    accepted.append(value)
            # Check both streams, including ordering across window boundaries.
            held = b''.join(b'\x40\2' + self.downlink(ordinary, v)[0] for v in accepted)
            acks = b''.join(b'\x40\2' + self.downlink(worker, v)[0] for v in accepted)
            worker.sendall(acks + b'\xc0\0')
            self.assertEqual(receive(worker), (0xd0, b''))
        ordinary.sendall(held + b'\xc0\0')
        self.assertEqual(receive(ordinary), (0xd0, b''))
        self.assert_no_delivery(ordinary)
        self.assert_no_delivery(worker)
        stats = self.status()
        count = windows * size - rejected
        self.assertGreaterEqual(count, size)
        self.assertEqual(int(stats['published']), count)
        self.assertEqual(int(stats['delivered']), 2 * count)
        self.assertEqual(int(stats['dropped']), rejected)
        self.assertEqual(int(stats['mqttStorage']['pendingDeliveries']), 0)
        print(json.dumps(dict(windows=windows, size=size, accepted=count,
                              rejected=rejected, verified=2 * count)))


if __name__ == '__main__':
    unittest.main()
