"""MQTT 5 User Properties through real connections, restarts and handoffs."""
import socket
import struct

from test_broker import field, read_exact, receive, send
from test_sessions import SessionFixture, expiry


def pair(name, value):
    return b'\x26' + field(name.encode()) + field(value.encode())


class UserProperties(SessionFixture):
    topic = b'local/data'
    props = pair("tag", "温度") + pair("", "") + pair("tag", "℃") + pair("tag", "℃")

    def test_order_repeated_keys_empty_strings_and_binary_payload(self):
        sub = self.connect(b'sub')
        self.subscribe(sub, self.topic)
        pub = self.connect(b'pub')
        payload = b'\0\x80\xff'
        self.publish(pub, payload, self.props)
        mid, props = self.downlink(sub, payload)
        self.assertEqual(props, self.props)
        send(sub, 0x40, mid)
        self.publish(pub, b'plain')
        mid, props = self.downlink(sub, b'plain')
        self.assertEqual(props, b'')
        send(sub, 0x40, mid)

    def arm(self, props, connection=b'', reason=0):
        sock = socket.create_connection(self.address, timeout=3)
        self.addCleanup(sock.close)
        # Persistent session, QoS 1 retained Will.
        send(sock, 0x10, field(b'MQTT') + b'\x05\xee\0\x1e' + bytes([len(connection)]) + connection
             + field(b'w') + bytes([len(props)]) + props + field(self.topic) + field(b'lost')
             + field(b'local') + field(self.password.encode()))
        kind, body = receive(sock)
        self.assertEqual((kind, body[:2]), (0x20, bytes([0, reason])))
        return sock

    def test_will_properties_survive_crash_separately_from_connect(self):
        sub = self.connect(b'sub', properties=expiry(300))
        self.subscribe(sub, self.topic)
        values = pair('tag', 'a') + pair('tag', 'b')
        self.arm(pair('tag', 'a') + b'\x18\0\0\0\1' + pair('tag', 'b'),
                 pair('conn', '1') + expiry(90) + pair('conn', '2'))
        self.restart(True)
        resumed = self.connect(b'sub', clean=False, present=True, properties=expiry(300))
        mid, props = self.downlink(resumed, b'lost')
        self.assertEqual(props, values)
        send(resumed, 0x40, mid)
        self.restart(False)
        late = self.connect(b'late')
        self.subscribe(late, self.topic)
        kind, body = receive(late)
        prefix = field(self.topic)
        self.assertEqual((kind, body[:len(prefix)]), (0x33, prefix))
        self.assertEqual(body[len(prefix)+2:], bytes([len(values)]) + values + b'lost')

    def test_control_metadata_never_enters_publication(self):
        control = pair('tag', 'control') * 2
        client = self.connect(b'local-test', properties=control + expiry(120))
        subscribe_props = control + b'\x0b\7' + control
        send(client, 0x82, b'\0\1' + bytes([len(subscribe_props)]) + subscribe_props
             + field(self.topic) + b'\2')
        self.assertEqual(receive(client), (0x90, b'\0\1\0\2'))
        pub = self.connect(b'pub', properties=control)
        self.publish(pub, b'plain')
        mid, props = self.downlink(client, b'plain')
        self.assertEqual(props, b'\x0b\7')
        ack = b'\0' + bytes([len(control)]) + control
        send(client, 0x40, mid + ack)
        send(pub, 0x34, field(self.topic) + b'\0\4\0qos2')
        self.assertEqual(receive(pub), (0x50, b'\0\4'))
        send(pub, 0x62, b'\0\4' + ack)
        self.assertEqual(receive(pub), (0x70, b'\0\4'))
        kind, body = receive(client)
        self.assertEqual((kind, body[len(field(self.topic))+2:]), (0x34, b'\2\x0b\7qos2'))
        packet = body[len(field(self.topic)):len(field(self.topic))+2]
        send(client, 0x50, packet + ack)
        self.assertEqual(receive(client), (0x62, packet))
        send(client, 0x70, packet + ack)
        send(client, 0xa2, b'\0\2' + bytes([len(control)]) + control + field(self.topic))
        self.assertEqual(receive(client), (0xb0, b'\0\2\0\0'))
        self.disconnect(client, control + expiry(0) + control)
        self.connect(b'local-test', clean=False, present=False)

    def test_offline_inflight_and_empty_payload_replay(self):
        client = self.connect(b'persist', properties=expiry(300))
        self.subscribe(client, self.topic)
        source = self.connect(b'pub')
        self.publish(source, b'live', self.props)
        mid, data = self.downlink(client, b'live')
        self.assertEqual(data, self.props)
        self.disconnect(client)
        self.publish(source, b'', pair("n", "1"))
        self.publish(source, b'plain')
        self.restart(True)
        # Even the first in-flight message has to fit the new packet budget.
        limit = 7 + len(self.topic) + len(self.props) + len(b'live')
        self.connect(b'persist', clean=False, reason=0x95,
                     properties=expiry(300) + b'\x27' + struct.pack('!I', limit - 1))
        client = self.connect(b'persist', clean=False, present=True,
                              properties=expiry(300) + b'\x27' + struct.pack('!I', limit))
        for body, props, dup in [(b'live', self.props, True), (b'', pair("n", "1"), False),
                                 (b'plain', b'', False)]:
            packet, data = self.downlink(client, body, dup=dup)
            self.assertEqual(data, props)
            if dup:
                self.assertEqual(packet, mid)
            send(client, 0x40, packet)
        self.assert_no_delivery(client)

    def test_alias_subscription_id_and_expiry_keep_only_message_pairs(self):
        client = self.connect(b'sub', properties=b'\x22\0\1')
        send(client, 0x82, b'\0\1\2\x0b\7' + field(self.topic) + b'\1')
        self.assertEqual(receive(client), (0x90, b'\0\1\0\1'))
        pub = self.connect(b'pub')
        a, b = pair('trace', '1'), pair('trace', '2')
        for raw in (self.topic, b''):
            props = a + b'\x23\0\5' + b'\2\0\0\0\x78' + b
            self.publish(pub, b'data', props, topic=raw)
            mid, out = self.downlink(client, b'data', topic=raw)
            self.assertEqual(out[:1], b'\2')
            self.assertTrue(0 < int.from_bytes(out[1:5], 'big') <= 120)
            self.assertEqual(out[5:], b'\x23\0\1\x0b\7' + a + b)
            send(client, 0x40, mid)

    def test_shared_skip_small_member_and_handoff_keeps_metadata(self):
        group = b'$share/jobs/local/#'
        small = self.connect(b'a', properties=b'\x27\0\0\0\x1e')
        b = self.connect(b'b')
        c = self.connect(b'c')
        for client in (small, b, c):
            self.subscribe(client, group)
        self.publish(self.connect(b'pub'), b'task', self.props)
        _, props = self.downlink(b, b'task')
        self.assertEqual(props, self.props)
        self.disconnect(b)
        mid, props = self.downlink(c, b'task')
        self.assertEqual(props, self.props)
        send(c, 0x40, mid)
        self.assert_no_delivery(small)
        self.assert_no_delivery(c)

    def test_qos2_retransmission_keeps_first_properties(self):
        client = self.connect(b'sub', properties=expiry(300))
        self.subscribe(client, self.topic, qos=2, granted=2)
        pub = self.connect(b'pub', properties=expiry(300))
        for kind, props in [(0x34, self.props), (0x3c, pair('other', 'duplicate'))]:
            send(pub, kind, field(self.topic) + b'\0\1' + bytes([len(props)]) + props + b'q2')
            self.assertEqual(receive(pub), (0x50, b'\0\1'))
        prefix = field(self.topic)
        kind, first = receive(client)
        self.assertEqual((kind, first[:len(prefix)]), (0x34, prefix))
        self.assertEqual(first[len(prefix)+2:], bytes([len(self.props)]) + self.props + b'q2')
        mid = first[len(prefix):len(prefix)+2]
        self.assert_no_delivery(client)
        self.restart(True)
        client = self.connect(b'sub', clean=False, present=True, properties=expiry(300))
        self.assertEqual(receive(client), (0x3c, first))
        send(client, 0x50, mid)
        self.assertEqual(receive(client), (0x62, mid))
        send(client, 0x70, mid)
        pub = self.connect(b'pub', clean=False, present=True, properties=expiry(300))
        send(pub, 0x62, b'\0\1')
        self.assertEqual(receive(pub), (0x70, b'\0\1'))
        self.assert_no_delivery(client)

    def test_multibyte_property_lengths_and_maximum_packet(self):
        # MQTT packet lengths are literal to check both independent length fields.
        pub = self.connect(b'pub')
        sub = self.connect(b'sub')
        self.subscribe(sub, self.topic)
        for size, prop_length, remaining in [
                (127, b'\x7f', b'\x8d\1'), (128, b'\x80\1', b'\x8f\1'),
                (16383, b'\xff\x7f', b'\x8e\x80\1'), (16384, b'\x80\x80\1', b'\x90\x80\1'),
                (65516, b'\xec\xff\3', b'\xfc\xff\3')]:
            with self.subTest(size=size):
                props = pair('k', 'x' * (size - 6))
                packet = b'\x30' + remaining + field(self.topic) + prop_length + props + b'v'
                pub.sendall(packet)
                self.assertEqual(read_exact(sub, len(packet)), packet)
        self.assert_no_delivery(sub)

    def test_malformed_pairs_terminate_before_delivery(self):
        for index, props in enumerate([b'\x26', b'\x26\0\0', b'\x26\xff\xffabc',
                                       b'\x26' + field(b'\xc0\x80') + field(b'ok'),
                                       b'\x26' + field(b'key') + field(b'a\0b'),
                                       b'\x26' + field(b'key') + field(b'\xed\xa0\x80')]):
            with self.subTest(index=index):
                client = self.connect(str(index).encode())
                send(client, 0x32, field(self.topic) + b'\0\7' + bytes([len(props)]) + props + b'body')
                self.assertEqual(receive(client), (0xe0, b'\x81\0'))
                self.assertEqual(client.recv(1), b'')
        self.connect(b'bad-connect', properties=b'\x26\0', reason=0x81)
        self.arm(b'\x26\0', reason=0x81)
        self.assertEqual(self.status()['published'], '0')

    def test_zero_length_payload_deletes_retained_value_even_with_properties(self):
        pub = self.connect(b'pub')

        def retain(body):
            send(pub, 0x33, field(self.topic) + b'\0\7' + bytes([len(self.props)]) + self.props + body)
            self.assertEqual(receive(pub), (0x40, b'\0\7'))

        retain(b'old')
        sub = self.connect(b'reader')
        self.subscribe(sub, self.topic)
        kind, body = receive(sub)
        rest = body[len(field(self.topic)):]
        self.assertEqual((kind, rest[2:]), (0x33, bytes([len(self.props)]) + self.props + b'old'))
        send(sub, 0x40, rest[:2])
        retain(b'')
        mid, props = self.downlink(sub, b'')
        self.assertEqual(props, self.props)
        send(sub, 0x40, mid)
        self.restart(True)
        late = self.connect(b'late')
        self.subscribe(late, self.topic)
        self.assert_no_delivery(late)

    def test_alias_binding_budget_counts_extra_property_length_byte(self):
        # 125 property bytes become 128 with an alias. Binding needs 148 bytes.
        sub = self.connect(b'small', properties=b'\x22\0\1\x27\0\0\0\x93')
        self.subscribe(sub, self.topic)
        pub = self.connect(b'pub')
        props = pair('k', 'v' * 119)
        pub.sendall(b'\x32\x8d\1' + field(self.topic) + b'\0\1\x7d' + props + b'v')
        self.assertEqual(receive(pub), (0x40, b'\0\1'))
        self.assertEqual(read_exact(sub, 3), b'\x32\x8d\1')
        self.assertEqual(read_exact(sub, 12), field(self.topic))
        mid = read_exact(sub, 2)
        self.assertEqual(read_exact(sub, 127), b'\x7d' + props + b'v')
        send(sub, 0x40, mid)
        self.publish(pub, b'next', self.props)
        mid, got = self.downlink(sub, b'next')
        self.assertEqual(got, b'\x23\0\1' + self.props)
        send(sub, 0x40, mid)

    def test_metadata_cannot_override_access_rules(self):
        attrs = pair('username', 'admin') + pair('topic', 'local/data')
        pub = self.connect(b'source', properties=attrs)
        self.publish(pub, b'blocked', attrs, topic=b'private/data', reason=0x87)
        sub = self.connect(b'worker')
        self.subscribe(sub, self.topic)
        self.publish(pub, b'allowed', attrs)
        mid, got = self.downlink(sub, b'allowed')
        self.assertEqual(got, attrs)
        send(sub, 0x40, mid)
        self.ctl('acl', 'local', 'deny:pub:local/data', 'allow:pub:local/#', 'allow:sub:local/#')
        self.publish(pub, b'blocked', attrs, reason=0x87)
        self.assert_no_delivery(sub)
