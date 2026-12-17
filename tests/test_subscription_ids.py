"""Subscription Identifier behavior on the MQTT 5 wire across real sessions."""
import struct

from test_broker import field, read_exact, receive, send
from test_sessions import SessionFixture, expiry


class SubscriptionIdentifiers(SessionFixture):
    topic = b'local/room/data'

    def register(self, sock, props, *filters):
        body = b'\0\x03' + bytes([len(props)]) + props
        body += b''.join(field(key) + bytes([option]) for key, option in filters)
        send(sock, 0x82, body)
        self.assertEqual(receive(sock), (0x90, b'\0\x03\0' + bytes(opt & 3 for _, opt in filters)))

    def test_overlapping_filters_repeat_their_identifiers_in_one_delivery(self):
        sub = self.connect(b'overlap')
        pub = self.connect(b'source')
        self.register(sub, b'\x0b\x80\x01', (b'local/+/data', 1), (b'local/#', 0))
        self.register(sub, b'\x0b\x07', (self.topic, 1))
        self.subscribe(sub, b'local/room/#')
        self.publish(pub, b'sample', topic=self.topic)
        mid, props = self.downlink(sub, b'sample', topic=self.topic)
        self.assertEqual(props, b'\x0b\x07\x0b\x80\x01\x0b\x80\x01')
        send(sub, 0x40, mid)
        self.assert_no_delivery(sub)

    def take(self, sock, payload, properties, *, ack=True, dup=False):
        mid, props = self.downlink(sock, payload, topic=self.topic, dup=dup)
        self.assertEqual(props, properties)
        if ack:
            send(sock, 0x40, mid)
        return mid

    def test_handoff_replaces_identifier_and_keeps_ordinary_copy_separate(self):
        group = b'$share/jobs/local/#'
        a, b, pub = [self.connect(name) for name in (b'a', b'b', b'pub')]
        self.register(a, b'\x0b\x01', (group, 1))
        self.register(b, b'\x0b\x02', (group, 1))
        self.register(b, b'\x0b\x03', (self.topic, 1))
        self.publish(pub, b'job', topic=self.topic)
        self.take(a, b'job', b'\x0b\x01', ack=False)
        self.take(b, b'job', b'\x0b\x03')
        self.disconnect(a)
        self.take(b, b'job', b'\x0b\x02')
        self.assert_no_delivery(b)

    def test_retained_uses_triggering_filter_and_replacement_clears_id(self):
        pub = self.connect(b'publisher')
        send(pub, 0x33, field(self.topic) + b'\0\x04\0state')
        self.assertEqual(receive(pub), (0x40, b'\0\x04'))
        self.restart(True)
        sub = self.connect(b'late')
        for props, key in [(b'\x0b\x09', self.topic), (b'\x0b\x05', b'local/#'),
                           (b'\x0b\x06', b'local/#'), (b'', b'local/#')]:
            self.register(sub, props, (key, 1))
            kind, body = receive(sub)
            self.assertEqual((kind, body[:len(field(self.topic))]), (0x33, field(self.topic)))
            data = body[len(field(self.topic)):]
            self.assertEqual(data[2:], bytes([len(props)]) + props + b'state')
            send(sub, 0x40, data[:2])
        pub = self.connect(b'publisher')
        self.publish(pub, b'live', topic=self.topic)
        self.take(sub, b'live', b'\x0b\x09')

    def test_invalid_identifiers_never_create_subscriptions_or_messages(self):
        for i, (length_and_props, reason) in enumerate([
                (b'\2\x0b\0', 0x82), (b'\4\x0b\1\x0b\2', 0x82),
                (b'\2\x0b\x80', 0x81), (b'\3\x0b\x81\0', 0x81),
                (b'\6\x0b\xff\xff\xff\xff\1', 0x81), (b'\x82\0\x0b\1', 0x81),
                (b'\3\x23\0\1', 0x81)]):
            with self.subTest(i=i):
                sock = self.connect(f'invalid{i}'.encode(), properties=expiry(180))
                send(sock, 0x82, b'\0\1' + length_and_props + field(self.topic) + b'\1')
                self.assertEqual(receive(sock), (0xe0, bytes([reason, 0])))
        for kind, body, reason in [
                (0x30, field(self.topic) + b'\2\x0b\1forged', 0x82),
                (0xa2, b'\0\1\2\x0b\1' + field(self.topic), 0x81)]:
            with self.subTest(kind=kind):
                sock = self.connect(str(kind).encode())
                send(sock, kind, body)
                self.assertEqual(receive(sock), (0xe0, bytes([reason, 0])))
        self.connect(b'bad-connect', properties=b'\x0b\x01', reason=0x81)
        status = self.status()
        self.assertEqual((status['subscriptions'], status['published']), (0, '0'))

    def test_node_reports_subscription_identifier_support(self):
        self.assertIs(self.status()['subscriptionIdentifiersAvailable'], True)

    def test_maximum_overlaps_property_length_and_exact_resume_budget(self):
        # 128 unique matches, 640 property bytes, 666 remaining bytes, 669 total.
        sub = self.connect(b'many', properties=expiry(300))
        topic = b'local/a/a/a/a/a/a/a'
        identifier = b'\x0b\xff\xff\xff\x7f'
        for mask in range(128):
            key = b'local/' + b'/'.join(b'+' if mask & (1 << i) else b'a' for i in range(7))
            self.register(sub, identifier, (key, 1))
        self.publish(self.connect(b'pub'), b'x', topic=topic)

        def inspect(client, flags):
            self.assertEqual(read_exact(client, 3), bytes([flags, 0x9a, 5]))
            self.assertEqual(read_exact(client, 21), field(topic))
            mid = read_exact(client, 2)
            self.assertEqual(read_exact(client, 643), b'\x80\x05' + identifier * 128 + b'x')
            return mid

        mid = inspect(sub, 0x32)
        self.restart(True)
        self.connect(b'many', clean=False, properties=expiry(300) + b'\x27\0\0\x02\x9c', reason=0x95)
        resumed = self.connect(b'many', clean=False, present=True,
                               properties=expiry(300) + b'\x27\0\0\x02\x9d')
        self.assertEqual(inspect(resumed, 0x3a), mid)
        send(resumed, 0x40, mid)
        self.assert_no_delivery(resumed)

    def test_inflight_keeps_original_ids_and_offline_uses_replacement(self):
        sub = self.connect(b'durable', properties=expiry(300))
        self.register(sub, b'\x0b\1', (self.topic, 1))
        pub = self.connect(b'pub')
        self.publish(pub, b'old', topic=self.topic)
        mid = self.take(sub, b'old', b'\x0b\1', ack=False)
        self.register(sub, b'\x0b\x80\x80\1', (self.topic, 1))
        self.disconnect(sub)
        self.publish(pub, b'queued', topic=self.topic)
        self.restart(True)
        restored = self.connect(b'durable', clean=False, present=True, properties=expiry(300))
        self.assertEqual(self.take(restored, b'old', b'\x0b\1', dup=True), mid)
        self.take(restored, b'queued', b'\x0b\x80\x80\1')
        pub = self.connect(b'pub')
        self.publish(pub, b'live', topic=self.topic)
        self.take(restored, b'live', b'\x0b\x80\x80\1')
        send(restored, 0xa2, b'\0\5\0' + field(self.topic))
        self.assertEqual(receive(restored), (0xb0, b'\0\5\0\0'))
        self.restart(False)
        restored = self.connect(b'durable', clean=False, present=True, properties=expiry(300))
        self.publish(self.connect(b'pub'), b'gone', topic=self.topic)
        self.assert_no_delivery(restored)

    def test_shared_member_limit_includes_its_own_identifier(self):
        group = b'$share/workers/local/#'
        # Packet size is 25 with ID 1, 28 with the four-byte ID.
        props = b'\x27' + struct.pack('!I', 25)
        a = self.connect(b'a', properties=props)
        b = self.connect(b'b', properties=props)
        self.register(a, b'\x0b\xff\xff\xff\x7f', (group, 1))
        self.register(b, b'\x0b\1', (group, 1))
        self.publish(self.connect(b'pub'), b'x', topic=self.topic)
        self.take(b, b'x', b'\x0b\1')
        self.assert_no_delivery(a)

    def test_no_local_denial_and_clean_start(self):
        client = self.connect(b'device', properties=expiry(300))
        self.register(client, b'\x0b\1', (self.topic, 5))
        send(client, 0x82, b'\0\1\2\x0b\2' + field(b'local/#') + b'\1' + field(b'private/#') + b'\1')
        self.assertEqual(receive(client), (0x90, b'\0\1\0\1\x87'))
        send(client, 0x30, field(self.topic) + b'\0self')
        self.assertEqual(receive(client), (0x30, field(self.topic) + b'\2\x0b\2self'))
        self.publish(self.connect(b'pub'), b'both', topic=self.topic)
        self.take(client, b'both', b'\x0b\1\x0b\2')
        self.disconnect(client)
        client = self.connect(b'device')
        self.subscribe(client, self.topic)
        self.publish(self.connect(b'new-pub'), b'clean', topic=self.topic)
        self.take(client, b'clean', b'')

    def test_qos2_alias_and_expiry_resume_as_publish_then_pubrel(self):
        sub = self.connect(b'qos2', properties=expiry(300) + b'\x22\0\1')
        self.register(sub, b'\x0b\x80\1', (self.topic, 2))
        pub = self.connect(b'pub')
        send(pub, 0x34, field(self.topic) + b'\0\1\5\2\0\0\0\x78value')
        self.assertEqual(receive(pub), (0x50, b'\0\1'))
        send(pub, 0x62, b'\0\1')
        self.assertEqual(receive(pub), (0x70, b'\0\1'))

        def inspect(client, flags, extra):
            kind, body = receive(client)
            prefix = field(self.topic)
            self.assertEqual((kind, body[:len(prefix)]), (flags, prefix))
            mid, rest = body[len(prefix):len(prefix) + 2], body[len(prefix) + 2:]
            self.assertEqual(rest[:2], bytes([8 + len(extra), 2]))
            self.assertTrue(0 < int.from_bytes(rest[2:6], 'big') <= 120)
            self.assertEqual(rest[6:], extra + b'\x0b\x80\1value')
            return mid

        mid = inspect(sub, 0x34, b'\x23\0\1')
        self.restart(True)
        sub = self.connect(b'qos2', clean=False, present=True, properties=expiry(300))
        self.assertEqual(inspect(sub, 0x3c, b''), mid)
        send(sub, 0x50, mid)
        self.assertEqual(receive(sub), (0x62, mid))
        self.restart(True)
        sub = self.connect(b'qos2', clean=False, present=True, properties=expiry(300))
        self.assertEqual(receive(sub), (0x62, mid))
        send(sub, 0x70, mid)
        self.assert_no_delivery(sub)

    def test_alias_binding_falls_back_without_losing_identifier(self):
        # 15 topic bytes + 7 fixed/QoS bytes + 2 ID bytes + 4 payload bytes = 28.
        sub = self.connect(b'small', properties=b'\x22\0\1\x27\0\0\0\x1c')
        self.register(sub, b'\x0b\1', (self.topic, 1))
        pub = self.connect(b'pub')
        self.publish(pub, b'full', topic=self.topic)
        self.take(sub, b'full', b'\x0b\1')
        self.publish(pub, b'x', topic=self.topic)
        self.take(sub, b'x', b'\x23\0\1\x0b\1')
        self.publish(pub, b'full', topic=self.topic)
        mid, props = self.downlink(sub, b'full', topic=b'')
        self.assertEqual(props, b'\x23\0\1\x0b\1')
        send(sub, 0x40, mid)
