"""Run with make test-migration. Use an actual v2 snapshot from the SQLite broker."""
from contextlib import closing
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest

from test_broker import BIN, receive, send
from test_sessions import SessionFixture, expiry

# Client 'legacy', persistent subscription local/data. Packet 1 was sent but
# unacknowledged and packet 2 was accepted while the subscriber was offline.
LEGACY_SESSION = bytes.fromhex(
    '0A100A0A6C6F63616C2F646174611202080110FFFFFFFF0F'
    '22170A0A6C6F63616C2F6461746112057072696F7218012001'
    '22160A0A6C6F63616C2F64617461120671756575656418022802'
)


class Upgrade(SessionFixture):
    def setUp(self):
        super().setUp()
        self.stop(self.broker)
        directory = tempfile.TemporaryDirectory(prefix="motemq-upgrade-")
        self.addCleanup(directory.cleanup)
        self.env['MOTEMQ_DATA_DIR'] = directory.name
        self.source = Path(directory.name) / 'sessions.sqlite3'
        with closing(sqlite3.connect(str(self.source))) as conn, conn:
            conn.executescript("""
                PRAGMA user_version=2;
                CREATE TABLE sessions(client TEXT PRIMARY KEY, body BLOB NOT NULL);
                CREATE TABLE broker_clock(singleton INTEGER PRIMARY KEY, last_ms INTEGER NOT NULL);
                INSERT INTO broker_clock VALUES(1, 1797316978089);
            """)
            conn.execute("INSERT INTO sessions VALUES('legacy', ?)", (LEGACY_SESSION,))

    def command(self, binary):
        return subprocess.run([BIN / binary], env=self.env, capture_output=True, timeout=5)

    def test_offline_upgrade_preserves_delivery_state_and_refuses_overwrite(self):
        original = self.source.read_bytes()
        blocked = self.command('motemq-broker')
        self.assertNotEqual(blocked.returncode, 0)
        self.assertIn(b'make migrate-sqlite', blocked.stderr)
        migrated = self.command('motemq-import-sqlite')
        self.assertEqual(migrated.returncode, 0, migrated.stderr)
        self.assertIn(b'into Fjall', migrated.stdout)
        self.assertFalse((self.source.parent / 'sessions.rocksdb').exists())
        self.assertEqual(self.source.read_bytes(), original)
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)
        client = self.connect(b'legacy', clean=False, present=True, properties=expiry(600))
        for value, packet, dup in [(b'prior', b'\x00\x01', True), (b'queued', b'\x00\x02', False)]:
            self.assertEqual(self.downlink(client, value, dup), (packet, b''))
            send(client, 0x40, packet)
        send(client, 0xc0, b'')
        self.assertEqual(receive(client), (0xd0, b''))
        self.stop(self.broker)
        self.assertNotEqual(self.command('motemq-import-sqlite').returncode, 0)
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)
        client = self.connect(b'legacy', clean=False, present=True, properties=expiry(600))
        self.assert_no_delivery(client)
        self.assertEqual(self.source.read_bytes(), original)

    def test_old_sqlite_backup_cannot_shadow_newer_rocksdb_sessions(self):
        (self.source.parent / 'sessions.rocksdb').mkdir()
        rejected = self.command('motemq-import-sqlite')
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn(b'make migrate-rocksdb', rejected.stderr)
        self.assertFalse((self.source.parent / 'sessions.fjall').exists())

    def test_invalid_snapshot_does_not_publish_partial_migration(self):
        with closing(sqlite3.connect(str(self.source))) as conn, conn:
            conn.execute("INSERT INTO sessions VALUES('invalid', ?)", (b'\xff',))
        self.assertNotEqual(self.command('motemq-import-sqlite').returncode, 0)
        self.assertNotEqual(self.command('motemq-broker').returncode, 0)
        with closing(sqlite3.connect(str(self.source))) as conn, conn:
            conn.execute("DELETE FROM sessions WHERE client='invalid'")
        migrated = self.command('motemq-import-sqlite')
        self.assertEqual(migrated.returncode, 0, migrated.stderr)


if __name__ == '__main__':
    unittest.main()
