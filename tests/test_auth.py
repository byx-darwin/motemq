"""Broker authentication is tested via the CLI and real MQTT 5 connections."""
import os
import secrets
import socket
import unittest

from test_broker import field, receive, send
from test_sessions import SessionFixture, expiry


@unittest.skipUnless(os.name == 'posix', 'local auth administration uses Unix sockets')
class Auth(SessionFixture):
    def add(self, name):
        password = secrets.token_hex(16).encode()
        self.ctl('add', name, password=password)
        return password

    def login(self, name, password, client, clean=True, present=False, reason=0):
        sock = socket.create_connection(self.address, timeout=5)
        self.addCleanup(sock.close)
        flags = 0xc2 if clean else 0xc0
        send(sock, 0x10, field(b'MQTT') + bytes([5, flags, 0, 30, 5]) + expiry(600)
             + field(client) + field(name.encode()) + field(password))
        kind, ack = receive(sock)
        self.assertEqual((kind, ack[:2]), (0x20, bytes([int(present), reason])))
        return sock

    def test_root_wildcards_respect_system_topics_and_empty_levels(self):
        password = self.add('root-filters')
        self.ctl('acl', 'root-filters', 'allow:pub:#', 'allow:sub:#',
                 'allow:pub:$SYS/#', 'allow:sub:$SYS/#')
        writer = self.login('root-filters', password, b'writer')
        reader = self.login('root-filters', password, b'reader')
        for key in (b'#', b'+/state', b'/+'):
            self.subscribe(reader, key)
        for topic in (b'/state', b'line/state', b'line'):
            self.publish(writer, b'data', topic=topic)
            self.downlink(reader, b'data', topic=topic)
        self.publish(writer, b'data', topic=b'$SYS/state')
        self.assert_no_delivery(reader)
        self.subscribe(reader, b'$SYS/+')
        self.publish(writer, b'data', topic=b'$SYS/state')
        self.downlink(reader, b'data', topic=b'$SYS/state')
        send(reader, 0xa2, b'\0\1\0' + field(b'#'))
        self.assertEqual(receive(reader), (0xb0, b'\0\1\0\0'))
        self.publish(writer, b'data', topic=b'line/state')
        self.downlink(reader, b'data', topic=b'line/state')

    def test_account_default_deny_password_rotation_and_restart(self):
        password = self.add('meter')
        self.ctl('add', 'meter', password=password, reject=True)
        self.ctl('add', 'short', password=b'tiny', reject=True)
        self.login('meter', b'bad', b'm', reason=0x86)
        self.login('meter', self.env['MOTEMQ_ADMIN_PASSWORD'].encode(), b'm', reason=0x86)
        self.login('meter', self.env['MOTEMQ_STATUS_TOKEN'].encode(), b'm', reason=0x86)
        client = self.login('meter', password, b'm')
        self.publish(client, b'no', reason=0x87)
        self.subscribe(client, b'local/#', granted=0x87)
        updated = secrets.token_hex(16).encode()
        change = self.ctl('passwd', 'meter', password=updated)
        self.assertEqual(receive(client), (0xe0, b'\x87\0'))
        self.restart(True)
        view = self.ctl('list')
        self.assertEqual(view['version'], change['version'])
        self.assertNotIn('digest', str(view))
        self.assertNotIn('salt', str(view))
        self.login('meter', password, b'm', reason=0x86)
        self.login('meter', updated, b'm', clean=False, present=True)

    def test_ordered_rules_cover_filter_and_recheck_delivery(self):
        publish_password = self.add('writer')
        password = self.add('reader')
        self.ctl('acl', 'writer', 'deny:pub:test/blocked', 'allow:pub:test/#')
        first = self.ctl('acl', 'reader', 'allow:sub:test/+')
        self.ctl('acl', 'reader', 'allow:sub:test/#/oops', reject=True)
        self.assertEqual(self.ctl('list')['version'], first['version'])
        pub = self.login('writer', publish_password, b'source')
        sub = self.login('reader', password, b'sink')
        self.publish(sub, b'no', topic=b'test/private', reason=0x87)
        self.subscribe(pub, b'test/+', granted=0x87)
        self.subscribe(sub, b'test/#', granted=0x87)
        self.subscribe(sub, b'test/+')
        self.publish(pub, b'no', topic=b'test/blocked', reason=0x87)
        change = self.ctl('acl', 'reader', 'deny:sub:test/private', 'allow:sub:test/+')
        self.assertEqual(change['removed_filters'], 0)
        self.subscribe(sub, b'test/private', granted=0x87)
        self.publish(pub, b'hidden', topic=b'test/private')
        self.publish(pub, b'visible', topic=b'test/hello')
        packet, _ = self.downlink(sub, b'visible', topic=b'test/hello')
        send(sub, 0x40, packet)
        self.assert_no_delivery(sub)
        self.assertEqual(self.ctl('acl', 'reader', 'deny:sub:test/#')['removed_filters'], 1)
        self.subscribe(sub, b'test/+', granted=0x87)
        self.ctl('acl', 'reader', 'allow:sub:test/#')
        self.publish(pub, b'no-resubscribe', topic=b'test/hello')
        self.assert_no_delivery(sub)
        self.subscribe(sub, b'test/#')
        self.publish(pub, b'again', topic=b'test/private')
        self.downlink(sub, b'again', topic=b'test/private')

    def test_revoke_keeps_inflight_but_clears_blocked_unsent(self):
        password = self.add('reader')
        self.ctl('acl', 'reader', 'allow:sub:local/#')
        sub = self.login('reader', password, b'sink')
        self.subscribe(sub, b'local/+')
        pub = self.connect(b'publisher')
        self.publish(pub, b'pending')
        pid, _ = self.downlink(sub, b'pending')
        self.disconnect(sub)
        self.publish(pub, b'remove')
        self.publish(pub, b'keep', topic=b'local/public')
        result = self.ctl('acl', 'reader', 'deny:sub:local/data', 'allow:sub:local/#')
        self.assertEqual((result['removed_filters'], result['removed_unsent']), (0, 1))
        self.restart(True)
        self.login('reader', password, b'sink', clean=False, reason=0x87)
        self.ctl('acl', 'reader', 'allow:sub:local/#')
        sub = self.login('reader', password, b'sink', clean=False, present=True)
        self.assertEqual(self.downlink(sub, b'pending', dup=True)[0], pid)
        self.downlink(sub, b'keep', topic=b'local/public')
        self.assert_no_delivery(sub)
        result = self.ctl('acl', 'reader', '--clear')
        self.assertEqual(result['disconnects_requested'], 1)
        self.assertEqual(receive(sub), (0xe0, b'\x87\0'))
        self.login('reader', password, b'sink', clean=False, reason=0x87)
        reset = self.login('reader', password, b'sink', clean=True)
        self.assert_no_delivery(reset)

    def test_ban_and_disable_reject_connections_without_affecting_peer(self):
        password = self.add('reader')
        self.ctl('acl', 'reader', 'allow:sub:local/#')
        sub = self.login('reader', password, b'sink')
        self.subscribe(sub, b'local/data')
        other = self.connect(b'other')
        self.subscribe(other, b'local/data')
        pub = self.connect(b'pub')
        self.ctl('ban', 'sink')
        self.assertEqual(receive(sub), (0xe0, b'\x87\0'))
        self.publish(pub, b'unaffected')
        self.downlink(other, b'unaffected')
        self.restart(True)
        self.login('reader', password, b'sink', clean=False, reason=0x8a)
        self.ctl('unban', 'sink')
        sub = self.login('reader', password, b'sink', clean=False, present=True)
        self.assert_no_delivery(sub)
        self.ctl('disable', 'reader')
        self.assertEqual(receive(sub), (0xe0, b'\x87\0'))
        self.restart(False)
        self.login('reader', password, b'sink', clean=False, reason=0x86)
        self.publish(self.connect(b'pub'), b'no-while-disabled')
        self.ctl('enable', 'reader')
        sub = self.login('reader', password, b'sink', clean=False, present=True)
        self.assert_no_delivery(sub)

    def test_other_account_cannot_resume_or_reset_persistent_id(self):
        original = self.connect(b'owned', properties=expiry(600))
        self.subscribe(original, b'local/data')
        self.disconnect(original)
        self.publish(self.connect(b'publisher'), b'for-owner')
        password = self.add('other')
        self.ctl('acl', 'other', 'allow:sub:#')
        self.restart(True)
        for clean in (False, True):
            self.login('other', password, b'owned', clean=clean, reason=0x87)
        owner = self.connect(b'owned', clean=False, present=True, properties=expiry(600))
        self.downlink(owner, b'for-owner')

    def test_system_topics_and_qos_zero(self):
        password = self.add('sensor')
        self.ctl('acl', 'sensor', 'allow:pub:#', 'allow:sub:#')
        client = self.login('sensor', password, b'sensor')
        self.subscribe(client, b'$SYS/#', granted=0x87)
        self.publish(client, b'stats', topic=b'$SYS/stat', reason=0x87)
        self.subscribe(client, b'site/+', qos=0, granted=0)
        send(client, 0x30, field(b'site/') + b'\0empty-level')
        self.assertEqual(receive(client), (0x30, field(b'site/') + b'\0empty-level'))
        self.ctl('acl', 'sensor', 'allow:sub:#')
        send(client, 0x30, field(b'site/') + b'\0blocked')
        self.assertEqual(receive(client), (0xe0, b'\x87\0'))

    def test_window_blocked_body_is_never_released_after_regrant(self):
        sub = self.connect(b'slow', properties=expiry(600) + b'\x21\0\1')
        self.subscribe(sub, b'local/#')
        pub = self.connect(b'pub')
        self.publish(pub, b'first', topic=b'local/public')
        first, _ = self.downlink(sub, b'first', topic=b'local/public')
        self.publish(pub, b'blocked', topic=b'local/private')
        result = self.ctl('acl', 'local', 'deny:sub:local/private', 'allow:sub:local/#',
                          'allow:pub:local/#')
        self.assertEqual(result['removed_unsent'], 1)
        self.ctl('acl', 'local', 'allow:sub:local/#', 'allow:pub:local/#')
        send(sub, 0x40, first)
        self.assert_no_delivery(sub)
        self.publish(pub, b'new', topic=b'local/private')
        self.downlink(sub, b'new', topic=b'local/private')

    def test_disabled_local_cannot_return_after_restart(self):
        client = self.connect(b'developer')
        self.ctl('disable', 'local')
        self.assertEqual(receive(client), (0xe0, b'\x87\0'))
        self.restart(True)
        self.login('local', self.password.encode(), b'developer', reason=0x86)
        self.ctl('enable', 'local')
        self.connect(b'developer')

    def test_control_is_ready_as_soon_as_tcp_accepts(self):
        for attempt in range(3):
            if attempt:
                self.restart(True)
            view = self.ctl('list')
            self.assertEqual(view['version'], 0)
            self.assertTrue(view['users']['local']['enabled'])
            path = os.path.join(self.env['MOTEMQ_DATA_DIR'], 'auth.sock')
            self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
