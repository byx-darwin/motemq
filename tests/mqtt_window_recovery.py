"""Opt-in QoS 1 crash test with two consecutive TCP windows and a smaller resume."""
import json
import os
import struct
import time
import unittest

from test_broker import field, receive, send
from test_sessions import SessionFixture, expiry, publish_frame


class WindowRecovery(SessionFixture):
    def publish_window(self, source, payloads):
        source.sendall(b''.join(publish_frame(n, body) for n, body in enumerate(payloads, 1)))
        for n in range(1, 9):
            self.assertEqual(receive(source), (0x40, bytes([0, n])))

    def test_lone_ack_releases_one_slot_without_a_ping_or_another_ack(self):
        props = expiry(300) + b'\x21\0\x08'
        sub = self.connect(b'paused', properties=props)
        self.subscribe(sub, b'local/data')
        source = self.connect(b'publisher')
        bodies = [bytes([n]) for n in range(8)]
        self.publish_window(source, bodies)
        mids = [self.downlink(sub, body)[0] for body in bodies]
        send(sub, 0x40, mids[0])
        # Leave the socket idle. A PING would wake the read and hide a stall.
        until = time.monotonic() + 3
        while self.status()['mqttStorage']['pendingDeliveries'] != 7:
            self.assertLess(time.monotonic(), until, 'single PUBACK not committed')
            time.sleep(0.01)
        self.publish(source, b'replacement')
        replacement = self.downlink(sub, b'replacement')[0]
        self.publish(source, b'waiting')
        self.assert_no_delivery(sub)
        self.restart(True)
        sub = self.connect(b'paused', properties=props, clean=False, present=True)
        for body, mid in zip(bodies[1:] + [b'replacement'], mids[1:] + [replacement]):
            self.assertEqual(self.downlink(sub, body, dup=True)[0], mid)
            send(sub, 0x40, mid)
        send(sub, 0x40, self.downlink(sub, b'waiting')[0])
        self.assert_no_delivery(sub)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_kill_after_second_window_before_read_or_after_partial_ack(self):
        rounds = int(os.environ.get('MOTEMQ_TEST_WINDOW_ROUNDS', '30'))
        self.assertTrue(1 <= rounds <= 1000)
        props = expiry(0xffffffff)
        topic = field(b'local/data')
        for partial in (False, True):
            for trial in range(1, rounds + 1):
                sub = self.connect(b'windows', properties=props + b'\x21\0\x08')
                self.subscribe(sub, b'local/data')
                source = self.connect(b'publisher')
                first, second = [[struct.pack('!HBB', trial, stage, n) for n in range(8)]
                                 for stage in (1, 2)]
                self.publish_window(source, first)
                prior = [self.downlink(sub, body)[0] for body in first]
                sub.sendall(b''.join(b'\x40\2' + mid for mid in prior))
                self.publish_window(source, second)
                seen = {}
                if partial:
                    seen = {body: self.downlink(sub, body)[0] for body in second}
                    for body in second[1::2]:
                        send(sub, 0x40, seen[body])
                    send(sub, 0xc0, b'')
                    self.assertEqual(receive(sub), (0xd0, b''))
                self.restart(True)
                sub.close()
                source.close()
                pending = self.status()['mqttStorage']['pendingDeliveries']
                expected = second[::2] if partial else second
                old = pending - len(expected)
                # Different sockets: an upstream PUBACK is not a barrier for
                # the first window's downstream acknowledgements.
                self.assertTrue(0 <= old <= (0 if partial else 8))
                sub = self.connect(b'windows', clean=False, present=True,
                                   properties=props + b'\x21\0\2')
                for body, mid in list(zip(first, prior))[8-old:]:
                    self.assertEqual(self.downlink(sub, body, dup=True)[0], mid)
                    send(sub, 0x40, mid)
                dup = 0
                ids = set()
                for body in expected:
                    kind, data = receive(sub)
                    self.assertIn(kind, (0x32, 0x3a))
                    mid = data[len(topic):len(topic)+2]
                    self.assertEqual(len(mid), 2)
                    self.assertNotIn(mid, ids | {b'\0\0'})
                    ids.add(mid)
                    self.assertEqual(data, topic + mid + b'\0' + body)
                    if partial:
                        self.assertEqual((kind, mid), (0x3a, seen[body]))
                    dup += int(kind == 0x3a)
                    send(sub, 0x40, mid)
                self.assert_no_delivery(sub)
                self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)
                self.disconnect(sub)
                print(json.dumps(dict(trial=trial, partial=partial, earlier=old,
                                      recovered=len(expected), dup=dup)), flush=True)


if __name__ == '__main__':
    unittest.main()
