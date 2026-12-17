"""Opt-in cross-version TCP check with an isolated Fjall directory."""
import os
from pathlib import Path
import subprocess
import unittest

from test_broker import field, receive, send
from test_enhanced_auth import packet, transmit
from test_sessions import SessionFixture, expiry


@unittest.skipUnless(os.getenv('MOTEMQ_PREVIOUS_BROKER'), 'set MOTEMQ_PREVIOUS_BROKER to the previous executable')
class FjallUpgrade(SessionFixture):
    def setUp(self):
        self.previous = Path(os.environ['MOTEMQ_PREVIOUS_BROKER']).resolve(strict=True)
        self.configure()
        self.broker = self.start(self.previous)
        self.wait_for(self.broker, self.address)

    def verify_rollback_blocked(self):
        self.broker.kill()
        self.broker.wait(timeout=5)
        old = subprocess.run([self.previous], env=self.env, capture_output=True, timeout=10)
        self.assertNotEqual(old.returncode, 0)
        self.assertIn(b'unknown MQTT session record', old.stderr)
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)

    def test_upgrade_mixed_queue_and_rollback_after_last_ack(self):
        props = expiry(0xffffffff)
        names = [b'one', b'two', b'three']
        topic = field(b'local/data')

        def publish(value):
            source = self.connect(b'pub')
            transmit(source, 0x32, topic + b'\0\1\0' + value)
            self.assertEqual(receive(source), (0x40, b'\0\1'))
            self.disconnect(source)

        def read_copy(sub, value, dup=False):
            kind, data = packet(sub)
            mid = data[len(topic):len(topic)+2]
            self.assertEqual((kind, data), (0x3a if dup else 0x32, topic + mid + b'\0' + value))
            return mid

        for name in names:
            sub = self.connect(name, properties=props)
            self.subscribe(sub, b'local/data')
            self.disconnect(sub)
        original = bytes(range(256)) * 64
        shared = bytes(reversed(range(256))) * 64
        publish(original)
        self.restart(True)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 3)
        publish(shared)
        self.verify_rollback_blocked()
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 6)
        for name in names:
            sub = self.connect(name, properties=props, clean=False, present=True)
            send(sub, 0x40, read_copy(sub, original))
            pending = read_copy(sub, shared)
            if name != names[-1]:
                send(sub, 0x40, pending)
            self.disconnect(sub)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 1)
        self.verify_rollback_blocked()
        sub = self.connect(names[-1], properties=props, clean=False, present=True)
        self.assertEqual(read_copy(sub, shared, dup=True), pending)
        send(sub, 0x40, pending)
        self.disconnect(sub)
        self.broker.kill()
        self.broker.wait(timeout=5)
        self.broker = self.start(self.previous)
        self.wait_for(self.broker, self.address)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)
        for name in names:
            sub = self.connect(name, properties=props, clean=False, present=True)
            self.assert_no_delivery(sub)
            self.disconnect(sub)


if __name__ == '__main__':
    unittest.main()
