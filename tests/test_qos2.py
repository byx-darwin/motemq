"""MQTT 5 QoS 2 handshakes observed through TCP clients and broker restarts."""
import struct

from test_broker import field, receive, send
from test_sessions import SessionFixture, expiry


class QoS2(SessionFixture):
    topic = b'local/qos2'
    mid = b'\0\1'

    def publish2(self, sock, payload=b'value', *, mid=mid, dup=False, retain=False,
                 reason=0, topic=topic, ttl=None):
        props = b'' if ttl is None else b'\x02' + struct.pack('!I', ttl)
        send(sock, 0x34 | (dup << 3) | retain,
             field(topic) + mid + bytes([len(props)]) + props + payload)
        self.assertEqual(receive(sock), (0x50, mid + (bytes([reason, 0]) if reason else b'')))

    def release(self, sock, mid=mid, reason=0):
        send(sock, 0x62, mid)
        self.assertEqual(receive(sock), (0x70, mid + (bytes([reason, 0]) if reason else b'')))

    def test_inbound_duplicate_before_pubrel_then_identifier_reuse(self):
        sub = self.connect(b'sub')
        self.subscribe(sub, self.topic)
        pub = self.connect(b'pub', properties=expiry(60))
        self.publish2(pub)
        packet, _ = self.downlink(sub, b'value', topic=self.topic)
        send(sub, 0x40, packet)
        self.publish2(pub, dup=True)
        self.assert_no_delivery(sub)
        self.release(pub)
        self.release(pub, reason=0x92)
        self.publish2(pub, b'new')
        self.release(pub)
        self.downlink(sub, b'new', topic=self.topic)
        self.assert_no_delivery(sub)

    def down2(self, sock, payload=b'value', *, dup=False, retain=False, topic=topic):
        kind, body = receive(sock)
        self.assertEqual(kind, 0x34 | (dup << 3) | retain)
        prefix = field(topic)
        self.assertEqual(body[:len(prefix)], prefix)
        mid, rest = body[len(prefix):len(prefix) + 2], body[len(prefix) + 2:]
        self.assertNotEqual(mid, b'\0\0')
        self.assertEqual(rest[1 + rest[0]:], payload)
        return mid

    def accept(self, sock, mid):
        send(sock, 0x50, mid)
        self.assertEqual(receive(sock), (0x62, mid))

    def test_outbound_crash_replays_publish_then_only_pubrel(self):
        sub = self.connect(b'sub', properties=expiry(300))
        self.subscribe(sub, self.topic, qos=2, granted=2)
        pub = self.connect(b'pub')
        self.publish2(pub)
        self.release(pub)
        packet = self.down2(sub)
        self.restart(True)
        sub = self.connect(b'sub', properties=expiry(300), clean=False, present=True)
        self.assertEqual(self.down2(sub, dup=True), packet)
        self.accept(sub, packet)
        self.accept(sub, packet)
        self.restart(True)
        sub = self.connect(b'sub', properties=expiry(300), clean=False, present=True)
        self.assertEqual(receive(sub), (0x62, packet))
        send(sub, 0x70, packet)
        self.assert_no_delivery(sub)
        self.restart(False)
        sub = self.connect(b'sub', clean=False, present=True)
        self.assert_no_delivery(sub)

    def subscriber(self, client=b'sub', properties=None):
        sub = self.connect(client, properties=properties if properties is not None else expiry(300))
        self.subscribe(sub, self.topic, qos=2, granted=2)
        return sub

    def test_both_directions_share_number_without_overwriting_self_delivery(self):
        client = self.subscriber()
        self.publish2(client)
        self.assertEqual(self.down2(client), self.mid)
        self.restart(True)
        client = self.connect(b'sub', properties=expiry(300), clean=False, present=True)
        self.assertEqual(self.down2(client, dup=True), self.mid)
        self.publish2(client, dup=True)
        self.accept(client, self.mid)
        self.restart(True)
        client = self.connect(b'sub', properties=expiry(300), clean=False, present=True)
        self.assertEqual(receive(client), (0x62, self.mid))
        self.release(client)
        send(client, 0x70, self.mid)
        self.assert_no_delivery(client)
        self.restart(True)
        client = self.connect(b'sub', clean=False, present=True)
        self.release(client, reason=0x92)
        self.assert_no_delivery(client)

    def test_window_waits_for_pubcomp_or_negative_pubrec(self):
        sub = self.subscriber(properties=expiry(60) + b'\x21\0\1')
        pub = self.connect(b'pub')
        for value in (b'one', b'two', b'three'):
            self.publish2(pub, value)
            self.release(pub)
        first = self.down2(sub, b'one')
        self.accept(sub, first)
        self.assert_no_delivery(sub)
        send(sub, 0x70, first)
        second = self.down2(sub, b'two')
        send(sub, 0x50, second + b'\x87\0')
        third = self.down2(sub, b'three')
        self.accept(sub, third)
        send(sub, 0x70, third + b'\x92\0')
        self.assert_no_delivery(sub)
        self.restart(True)
        self.assert_no_delivery(self.connect(b'sub', clean=False, present=True))

    def test_resume_sends_all_pending_releases_before_publish_with_smaller_window(self):
        sub = self.subscriber()
        pub = self.connect(b'pub')
        for value in (b'a', b'b', b'c', b'd'):
            self.publish2(pub, value)
            self.release(pub)
        ids = [self.down2(sub, value) for value in (b'a', b'b', b'c', b'd')]
        for mid in ids[:2]:
            self.accept(sub, mid)
        self.restart(True)
        sub = self.connect(b'sub', properties=expiry(60) + b'\x21\0\1', clean=False, present=True)
        for mid in ids[:2]:
            self.assertEqual(receive(sub), (0x62, mid))
            send(sub, 0x70, mid)
        self.assertEqual(self.down2(sub, b'c', dup=True), ids[2])
        self.accept(sub, ids[2])
        self.assert_no_delivery(sub)
        send(sub, 0x70, ids[2])
        self.assertEqual(self.down2(sub, b'd', dup=True), ids[3])

    def test_denied_inbound_publish_no_receipt_and_expiry_does_not_cancel_handshake(self):
        pub = self.connect(b'pub', properties=expiry(60))
        self.publish2(pub, topic=b'denied', reason=0x87)
        self.release(pub, reason=0x92)
        self.publish2(pub, ttl=0, retain=True)
        self.restart(True)
        pub = self.connect(b'pub', clean=False, present=True)
        self.publish2(pub, retain=True, dup=True)
        self.release(pub)
        self.assert_no_delivery(self.subscriber())

    def test_retained_replay_uses_lower_of_both_qos_levels(self):
        pub = self.connect(b'pub')
        self.publish2(pub, retain=True)
        self.release(pub)
        self.restart(True)
        for qos in range(3):
            sub = self.connect(f'sub-{qos}'.encode())
            self.subscribe(sub, self.topic, qos=qos, granted=qos)
            kind, body = receive(sub)
            self.assertEqual(kind, 0x31 | (qos << 1))
            self.assertTrue(body.endswith(b'\0value'))
        pub = self.connect(b'next')
        self.publish(pub, b'lower', topic=self.topic)
        number, _ = self.downlink(sub, b'lower', topic=self.topic)
        send(sub, 0x40, number)

    def test_inbound_id_held_against_subscribe_unsubscribe_and_qos_one(self):
        pub = self.connect(b'pub')
        mid = b'\0\7'
        self.publish2(pub, mid=mid)
        self.subscribe(pub, self.topic, qos=2, granted=0x91)
        send(pub, 0xa2, mid + b'\0' + field(self.topic))
        self.assertEqual(receive(pub), (0xb0, mid + b'\0\x91'))
        self.publish(pub, b'conflict', topic=self.topic, reason=0x91)
        self.release(pub, mid)
        self.subscribe(pub, self.topic, qos=2, granted=2)
        self.assert_no_delivery(pub)

    def test_receive_maximum_and_unknown_packet_identifiers(self):
        pub = self.connect(b'pub', properties=expiry(300))
        send(pub, 0x50, self.mid)
        self.assertEqual(receive(pub), (0x62, self.mid + b'\x92\0'))
        self.release(pub, reason=0x92)
        for n in range(1, 33):
            self.publish2(pub, mid=struct.pack('!H', n))
        self.publish2(pub, dup=True)
        send(pub, 0x34, field(self.topic) + b'\0\x21\0overflow')
        self.assertEqual(receive(pub), (0xe0, b'\x93\0'))
        self.restart(False)
        pub = self.connect(b'pub', clean=False, present=True)
        self.publish2(pub, mid=b'\0\x21', reason=0x97)
        self.release(pub)
        self.publish2(pub, mid=b'\0\x21')
        self.release(pub, mid=b'\0\x21')

    def test_clean_start_clears_both_directions(self):
        client = self.subscriber()
        self.publish2(client)
        self.accept(client, self.down2(client))
        self.disconnect(client)
        client = self.connect(b'sub', clean=True)
        self.release(client, reason=0x92)
        self.assert_no_delivery(client)

    def test_wrong_ack_type_cannot_remove_unfinished_message(self):
        sub = self.subscriber()
        pub = self.connect(b'pub')
        self.publish2(pub)
        packet = self.down2(sub)
        send(sub, 0x40, packet)
        self.assertEqual(receive(sub), (0xe0, b'\x82\0'))
        self.restart(True)
        sub = self.connect(b'sub', clean=False, present=True)
        self.assertEqual(self.down2(sub, dup=True), packet)

    def test_invalid_ack_reason_zero_identifier_and_reserved_flags(self):
        for index, (kind, body) in enumerate([(0x50, b'\0\0'), (0x62, b'\0\1\x87'),
                                               (0x70, b'\0\1\x10'), (0x60, b'\0\1'),
                                               (0x34, field(self.topic) + b'\0\0\0')]):
            with self.subTest(kind=kind):
                sock = self.connect(f'invalid-{index}'.encode())
                send(sock, kind, body)
                self.assertEqual(receive(sock), (0xe0, b'\x82\0'))

    def test_release_survives_revoked_subscription_and_smaller_packet_limit(self):
        sub = self.subscriber()
        pub = self.connect(b'pub')
        self.publish2(pub, b'x' * 70)
        packet = self.down2(sub, b'x' * 70)
        self.accept(sub, packet)
        self.disconnect(sub)
        self.ctl('acl', 'local', 'allow:pub:local/#')
        self.restart(True)
        sub = self.connect(b'sub', clean=False, present=True, properties=expiry(60) + b'\x27\0\0\0\x30')
        self.assertEqual(receive(sub), (0x62, packet))
        send(sub, 0x70, packet)
        self.assert_no_delivery(sub)

    def test_failed_fanout_allows_retry_without_identifier_leak(self):
        sub = self.subscriber()
        self.disconnect(sub)
        pub = self.connect(b'pub')
        for _ in range(32):
            self.publish2(pub, b'fill')
            self.release(pub)
        self.publish2(pub, b'blocked', retain=True, reason=0x97)
        self.release(pub, reason=0x92)
        late = self.subscriber(b'late')
        self.assert_no_delivery(late)
        self.connect(b'sub', clean=True)
        self.publish2(pub, b'retry')
        self.release(pub)
        self.accept(late, self.down2(late, b'retry'))
