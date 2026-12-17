"""Opt-in rollback check against the last broker with external-only bodies."""
import os
from pathlib import Path
import subprocess
import unittest

from test_broker import receive, send
from test_sessions import SessionFixture, expiry


@unittest.skipUnless(os.getenv('MOTEMQ_PREVIOUS_BROKER'), 'set MOTEMQ_PREVIOUS_BROKER')
class InlineUpgrade(SessionFixture):
    def setUp(self):
        self.previous = Path(os.environ['MOTEMQ_PREVIOUS_BROKER']).resolve(strict=True)
        self.configure()
        self.start_previous()

    def start_previous(self):
        self.broker = self.start(self.previous)
        self.wait_for(self.broker, self.address)

    def test_limit_includes_forwarded_properties(self):
        props = expiry(0xffffffff)
        text = b'\x01\x01'
        for length in (63, 62):
            self.restart(True)
            sub = self.connect(b'reader', properties=props)
            self.subscribe(sub, b'local/data')
            source = self.connect(b'writer')
            payload = b'x' * length
            self.publish(source, payload, text)
            mid, forwarded = self.downlink(sub, payload)
            self.assertEqual(forwarded, text)
            self.stop_crash()
            if length + len(text) > 64:
                self.start_previous()
            else:
                self.assert_rollback_blocked()
                self.broker = self.start('motemq-broker')
                self.wait_for(self.broker, self.address)
            resumed = self.connect(b'reader', properties=props, clean=False, present=True)
            self.assertEqual(self.downlink(resumed, payload, dup=True), (mid, text))
            send(resumed, 0x40, mid)
            self.assert_no_delivery(resumed)
            self.disconnect(resumed)

    def assert_rollback_blocked(self):
        blocked = subprocess.run([self.previous], env=self.env, capture_output=True, timeout=5)
        self.assertNotEqual(blocked.returncode, 0)
        self.assertIn(b'unexpected inline MQTT payload', blocked.stderr)

    def test_mixed_records_survive_crash_and_rollback_after_ack(self):
        props = expiry(0xffffffff)
        old = self.connect(b'legacy', properties=props)
        self.subscribe(old, b'local/data')
        source = self.connect(b'writer')
        self.publish(source, b'old')
        prior = self.downlink(old, b'old')[0]
        self.restart(True)
        sub = self.connect(b'legacy', properties=props, clean=False, present=True)
        self.assertEqual(self.downlink(sub, b'old', dup=True)[0], prior)
        send(sub, 0x40, prior)
        self.assert_no_delivery(sub)

        source = self.connect(b'writer')
        self.publish(source, b'x' * 64)
        short = self.downlink(sub, b'x' * 64)[0]
        self.publish(source, b'y' * 65)
        long = self.downlink(sub, b'y' * 65)[0]
        self.stop_crash()
        self.assert_rollback_blocked()

        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)
        sub = self.connect(b'legacy', properties=props, clean=False, present=True)
        for mid, data in [(short, b'x' * 64), (long, b'y' * 65)]:
            self.assertEqual(self.downlink(sub, data, dup=True)[0], mid)
        send(sub, 0x40, short)
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))
        self.stop_crash()
        self.start_previous()
        sub = self.connect(b'legacy', properties=props, clean=False, present=True)
        self.assertEqual(self.downlink(sub, b'y' * 65, dup=True)[0], long)
        send(sub, 0x40, long)
        self.assert_no_delivery(sub)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def stop_crash(self):
        self.broker.kill()
        self.broker.wait(timeout=5)


if __name__ == '__main__':
    unittest.main()
