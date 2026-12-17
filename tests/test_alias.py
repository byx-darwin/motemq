"""MQTT 5 Topic Alias on real connections. Keep wire assertions independent."""
import socket
import struct

from test_broker import field, receive, send
from test_sessions import SessionFixture, expiry


def alias(number):
    return b'\x23' + struct.pack('!H', number)


def maximum(number):
    return b'\x22' + struct.pack('!H', number)


def packet_limit(size):
    return b'\x27' + struct.pack('!I', size)


class TopicAlias(SessionFixture):
    topic = b'local/sensors/room-01/temperature'
    other = b'local/sensors/room-02/temperature'

    def login(self, name, properties=b''):
        sock = socket.create_connection(self.address, timeout=3)
        self.addCleanup(sock.close)
        send(sock, 0x10, field(b'MQTT') + b'\5\xc2\0\x1e' + bytes([len(properties)])
             + properties + field(name) + field(b'local') + field(self.password.encode()))
        kind, ack = receive(sock)
        self.assertEqual((kind, ack[:2]), (0x20, b'\0\0'))
        self.assertEqual(ack[2], len(ack) - 3)
        return sock, ack[3:]

    def test_announce_limit_bind_reuse_and_reassign(self):
        pub, props = self.login(b'device')
        self.assertIn(maximum(32), props)
        self.assertEqual(self.status()['topicAliasMaximum'], 32)
        sub = self.connect(b'consumer')
        self.subscribe(sub, b'local/#')
        for topic in (self.topic, self.other):
            for raw in (topic, b''):
                self.publish(pub, b'data', alias(32), topic=raw)
                mid, props = self.downlink(sub, b'data', topic=topic)
                self.assertEqual(props, b'')
                send(sub, 0x40, mid)

    def expect_delivery(self, sock, raw_topic, payload, props=b'', *, qos=1, retain=False,
                        dup=False, ack=True):
        kind, body = receive(sock)
        self.assertEqual(kind, 0x30 | (qos << 1) | (dup << 3) | retain)
        prefix = field(raw_topic)
        self.assertEqual(body[:len(prefix)], prefix)
        packet = body[len(prefix):]
        mid = packet[:2] if qos else b''
        if qos:
            self.assertNotEqual(mid, b'\0\0')
        self.assertEqual(packet[len(mid):], bytes([len(props)]) + props + payload)
        if ack and qos == 1:
            send(sock, 0x40, mid)
        return mid, len(body) + 2

    def test_downstream_negotiation_and_wire_savings(self):
        pub = self.connect(b'pub')
        plain = self.connect(b'plain', properties=maximum(0))
        enabled = self.connect(b'enabled', properties=maximum(1))
        for client in (plain, enabled):
            self.subscribe(client, b'local/#')
        for topic in (self.topic, self.other, self.topic):
            for raw in (topic, b''):
                self.publish(pub, b'23', topic=topic)
                _, full = self.expect_delivery(plain, topic, b'23')
                _, actual = self.expect_delivery(enabled, raw, b'23', alias(1))
                self.assertEqual(full - actual, len(topic) - len(raw) - 3)

    def test_alias_keeps_ack_batching_without_skipping_topic_binding(self):
        pub = self.connect(b'pub')
        sub = self.connect(b'alias', properties=maximum(1) + expiry(0xffffffff))
        self.subscribe(sub, self.topic)
        before = int(self.status()['mqttStorage']['commits'])
        for n in range(32):
            self.publish(pub, bytes([n]), topic=self.topic)
            self.expect_delivery(sub, b'' if n else self.topic, bytes([n]), alias(1))
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], 0)
        self.assertLessEqual(int(stats['commits']) - before, 32 * 3 - 8)

    def test_invalid_numbers_missing_mapping_and_malformed_properties(self):
        for i, (topic, props, reason) in enumerate([
                (self.topic, alias(0), 0x94), (self.topic, alias(33), 0x94),
                (b'', alias(65535), 0x94), (b'', alias(1), 0x82), (b'', b'', 0x82),
                (self.topic, alias(1) + alias(2), 0x82),
                (self.topic, b'\x23\x01', 0x81), (b'local/+', alias(1), 0x90),
                (self.topic, b'\x02\0\0\0\1' * 2, 0x82)]):
            with self.subTest(i=i):
                client = self.connect(f'd{i}'.encode())
                send(client, 0x30, field(topic) + bytes([len(props)]) + props + b'bad')
                self.assertEqual(receive(client), (0xe0, bytes([reason, 0])))
                self.assertEqual(client.recv(1), b'')
        self.connect(b'duplicate', properties=maximum(0) + maximum(1), reason=0x82)
        self.assertEqual(self.status()['published'], '0')

    def test_small_connack_omits_optional_maximum(self):
        client, props = self.login(b'small', packet_limit(21))
        self.assertNotIn(maximum(32), props)
        send(client, 0x30, field(self.topic) + b'\3' + alias(1) + b'bad')
        self.assertEqual(receive(client), (0xe0, b'\x94\0'))
        self.connect(b'too-small', properties=packet_limit(20), reason=0x95)

    def test_aliases_are_independent_per_connection_and_direction(self):
        device = self.connect(b'device', properties=maximum(1))
        other = self.connect(b'other')
        reader = self.connect(b'reader')
        self.subscribe(device, self.other)
        self.subscribe(reader, self.topic)
        for i in range(2):
            # Alias 1 names room-01 upstream, and room-02 downstream.
            for source, target, topic in [(device, reader, self.topic), (other, device, self.other)]:
                raw = topic if not i else b''
                send(source, 0x30, field(raw) + b'\3' + alias(1) + b'23')
                if target == device:
                    self.expect_delivery(target, raw, b'23', alias(1), qos=0)
                else:
                    self.expect_delivery(target, topic, b'23', qos=0)

    def test_rebind_and_reuse_recheck_acl(self):
        pub = self.connect(b'pub')
        sub = self.connect(b'sub')
        self.subscribe(sub, b'local/#')
        self.publish(pub, b'ok', alias(1), topic=self.topic)
        self.expect_delivery(sub, self.topic, b'ok')
        self.ctl('acl', 'local', 'deny:pub:' + self.topic.decode(), 'allow:pub:local/#',
                 'allow:sub:local/#')
        self.publish(pub, b'revoked', alias(1), topic=b'', reason=0x87)
        self.publish(pub, b'allowed', alias(1), topic=self.other)
        self.expect_delivery(sub, self.other, b'allowed')
        for raw in (self.topic, b''):
            self.publish(pub, b'denied', alias(1), topic=raw, reason=0x87)
        self.assert_no_delivery(sub)
        self.ctl('acl', 'local', 'allow:pub:local/#', 'allow:sub:local/#')
        self.publish(pub, b'restored', alias(1), topic=b'')
        self.expect_delivery(sub, self.topic, b'restored')

    def test_resumed_session_forgets_inbound_and_rebinds_inflight(self):
        for crash in (False, True):
            with self.subTest(crash=crash):
                props = expiry(300) + maximum(1)
                client = self.connect(b'durable', properties=props)
                self.subscribe(client, self.topic)
                self.publish(client, b'first', alias(1), topic=self.topic)
                self.expect_delivery(client, self.topic, b'first', alias(1))
                self.publish(client, b'second', alias(1), topic=b'')
                mid, _ = self.expect_delivery(client, b'', b'second', alias(1), ack=False)
                if crash:
                    self.restart(True)
                else:
                    self.disconnect(client)
                new = self.connect(b'durable', clean=False, present=True, properties=props)
                replay, _ = self.expect_delivery(new, self.topic, b'second', alias(1),
                                                  dup=True, ack=False)
                self.assertEqual(replay, mid)
                send(new, 0x30, field(b'') + b'\3' + alias(1) + b'unknown')
                self.assertEqual(receive(new), (0xe0, b'\x82\0'))
                plain = self.connect(b'durable', clean=False, present=True, properties=expiry(300))
                replay, _ = self.expect_delivery(plain, self.topic, b'second', dup=True)
                self.assertEqual(replay, mid)
                self.disconnect(plain)

    def test_packet_limit_fallback_leaves_prior_binding_intact(self):
        pub = self.connect(b'pub')
        full = b'12345678'
        limit = 7 + len(self.topic) + len(full)
        props = expiry(300) + maximum(1)
        sub = self.connect(b'limited', properties=props + packet_limit(limit))
        self.subscribe(sub, b'local/#')
        for name in (self.topic, self.other):
            self.publish(pub, full, topic=name)
            _, size = self.expect_delivery(sub, name, full)
            self.assertEqual(size, limit)
            self.publish(pub, b'1', topic=self.topic)
            raw = self.topic if name == self.topic else b''
            self.expect_delivery(sub, raw, b'1', alias(1))
        # The compressed message fits now. A new connection must use its full
        # topic, even on resume with the exact same packet budget.
        large = full * 2
        self.publish(pub, large, topic=self.topic)
        mid, _ = self.expect_delivery(sub, b'', large, alias(1), ack=False)
        self.disconnect(sub)
        denied = self.connect(b'limited', clean=False, reason=0x95,
                              properties=props + packet_limit(limit))
        self.assertEqual(denied.recv(1), b'')
        self.restart(True)
        restored = self.connect(b'limited', clean=False, present=True,
                                properties=props + packet_limit(limit + len(full)))
        replay, size = self.expect_delivery(restored, self.topic, large, dup=True)
        self.assertEqual((replay, size), (mid, limit + len(full)))

    def test_lru_and_broker_cap(self):
        pub = self.connect(b'pub')
        sub = self.connect(b'sub', properties=maximum(65535))
        self.subscribe(sub, b'local/#')
        for i in range(1, 33):
            topic = f'local/{i}'.encode()
            self.publish(pub, b'x', topic=topic)
            self.expect_delivery(sub, topic, b'x', alias(i))
        for topic, raw, number in [(b'local/1', b'', 1), (self.topic, self.topic, 2),
                                   (b'local/1', b'', 1), (b'local/2', b'local/2', 3)]:
            self.publish(pub, b'x', topic=topic)
            self.expect_delivery(sub, raw, b'x', alias(number))

    def test_shared_consumers_build_their_own_bindings(self):
        pub = self.connect(b'pub')
        workers = [self.connect(name, properties=maximum(1)) for name in (b'a', b'b')]
        for client in workers:
            self.subscribe(client, b'$share/jobs/local/#')
        for i in range(4):
            data = bytes([i])
            self.publish(pub, data, alias(3), topic=self.topic if i == 0 else b'')
            self.expect_delivery(workers[i % 2], self.topic if i < 2 else b'', data, alias(1))
        for client in workers:
            self.assert_no_delivery(client)

    def test_qos2_duplicate_expiry_and_retained_replay(self):
        pub = self.connect(b'pub')
        sub = self.connect(b'sub', properties=maximum(1))
        self.subscribe(sub, self.topic, qos=2, granted=2)
        ttl = b'\x02' + struct.pack('!I', 120)
        for flags, raw, props in [(0x35, self.topic, alias(9) + ttl),
                                   (0x3d, b'', ttl + alias(9))]:
            send(pub, flags, field(raw) + b'\0\1\x08' + props + b'kept')
            self.assertEqual(receive(pub), (0x50, b'\0\1'))
        send(pub, 0x62, b'\0\1')
        self.assertEqual(receive(pub), (0x70, b'\0\1'))
        kind, body = receive(sub)
        prefix = field(self.topic)
        self.assertEqual((kind, body[:len(prefix)]), (0x34, prefix))
        mid, rest = body[len(prefix):len(prefix) + 2], body[len(prefix) + 2:]
        self.assertEqual((rest[:2], rest[6:]), (b'\x08\x02', alias(1) + b'kept'))
        self.assertTrue(0 < int.from_bytes(rest[2:6], 'big') <= 120)
        send(sub, 0x50, mid)
        self.assertEqual(receive(sub), (0x62, mid))
        send(sub, 0x70, mid)
        self.assert_no_delivery(sub)
        self.restart(True)
        plain = self.connect(b'plain')
        self.subscribe(plain, self.topic)
        kind, body = receive(plain)
        self.assertEqual((kind, body[:len(prefix)]), (0x33, prefix))
        rest = body[len(prefix) + 2:]
        self.assertEqual((rest[:2], rest[6:]), (b'\x05\x02', b'kept'))
        self.assertTrue(0 < int.from_bytes(rest[2:6], 'big') <= 120)
