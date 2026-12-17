"""Run with make test-rocksdb-migration. No default build needs the legacy library."""
from hashlib import sha256
from pathlib import Path
import subprocess
import tempfile
import unittest

from test_broker import BIN, send
from test_sessions import SessionFixture, expiry


class Upgrade(SessionFixture):
    def setUp(self):
        super().setUp()
        self.stop(self.broker)
        directory = tempfile.TemporaryDirectory(prefix='motemq-rocksdb-upgrade-')
        self.addCleanup(directory.cleanup)
        self.env['MOTEMQ_DATA_DIR'] = directory.name
        self.source = Path(directory.name) / 'sessions.rocksdb'
        self.target = Path(directory.name) / 'sessions.fjall'

    def fixture(self, *args):
        subprocess.run([BIN / 'examples' / 'legacy_fixture', self.source, *args],
                       check=True, env=self.env, timeout=5)

    def migrate(self):
        return subprocess.run([BIN / 'motemq-import-rocksdb'], capture_output=True,
                              env=self.env, timeout=8)

    def source_files(self):
        return {f.name: sha256(f.read_bytes()).digest() for f in self.source.iterdir() if f.is_file()}

    def test_migration_keeps_ids_order_and_empty_payload(self):
        self.fixture()
        original = self.source_files()
        result = self.migrate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(b'1 MQTT sessions into Fjall', result.stdout)
        self.assertTrue(self.target.is_dir())
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)
        sub = self.connect(b'legacy', clean=False, present=True, properties=expiry(600))
        for body, packet, dup in [(b'prior', b'\0\1', True), (b'', b'\0\2', False)]:
            self.assertEqual(self.downlink(sub, body, dup), (packet, b''))
            send(sub, 0x40, packet)
        self.assert_no_delivery(sub)
        self.stop(self.broker)
        self.assertNotEqual(self.migrate().returncode, 0)
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)
        sub = self.connect(b'legacy', clean=False, present=True, properties=expiry(600))
        self.assert_no_delivery(sub)
        self.publish(self.connect(b'source'), b'new')
        self.assertEqual(self.downlink(sub, b'new')[0], b'\0\3')
        self.assertEqual(self.source_files(), original)

    def test_missing_body_leaves_no_destination(self):
        self.fixture('missing-body')
        original = self.source_files()
        result = self.migrate()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b'missing MQTT payload', result.stderr)
        self.assertFalse(self.target.exists())
        self.assertEqual(self.source_files(), original)


if __name__ == '__main__':
    unittest.main()
