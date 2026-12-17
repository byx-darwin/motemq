"""MQTT 5 Payload Format Indicator and Content Type on live connections."""
import struct

from test_broker import field, read_exact, receive, send
from test_messages import MessageFixture
from test_sessions import expiry


BINARY = b'\x01\x00'
TEXT = b'\x01\x01'


def content(value):
    return b'\x03' + field(value)


def properties(raw):
    assert len(raw) < 128
    return bytes([len(raw)]) + raw


class PayloadFormat(MessageFixture):
    topic = b'local/data'

    def test_preserve_text_binary_and_independent_content_type(self):
        pub = self.connect(b'pub')
        sub = self.connect(b'sub')
        self.subscribe(sub, self.topic)
        for props, data in [
            (TEXT + content(b'application/json'), '{"读数":"21℃"}'.encode()),
            (content(b'application/octet-stream') + BINARY, b'\xff\0\xfe'),
            (content('传感器/自定义'.encode()), b'\x80\0'),
            (content(b''), b'\xc0'),
            (BINARY, b'\x80\xff'),
            (TEXT, b'\xef\xbb\xbf\0ok\r\n'),
            (TEXT, b''),
            (b'', b'\xff\0'),
        ]:
            self.publish(pub, data, props)
            mid, actual = self.downlink(sub, data)
            self.assertEqual(actual, props)
            send(sub, 0x40, mid)

    def test_invalid_text_rejected_by_qos_without_delivery_or_ownership(self):
        sub = self.connect(b'sub')
        self.subscribe(sub, self.topic)
        pub = self.connect(b'pub', properties=expiry(300))
        prefix = field(self.topic)
        bad = properties(TEXT + content(b'application/json')) + b'\xed\xa0\x80'
        for payload in (b'\xff', b'\xc0\x80', b'\xe4\xb8', b'\xf4\x90\x80\x80'):
            self.publish(pub, payload, TEXT, reason=0x99)
        send(pub, 0x35, prefix + b'\0\7' + bad)
        self.assertEqual(receive(pub), (0x50, b'\0\7\x99\0'))
        send(pub, 0x62, b'\0\7')
        self.assertEqual(receive(pub), (0x70, b'\0\7\x92\0'))
        self.assert_no_delivery(sub)
        self.assertEqual(self.status()['published'], '0')
        # Failed QoS 2 must release the packet identifier and leave the connection usable.
        send(pub, 0x34, prefix + b'\0\7' + properties(TEXT) + b'ok')
        self.assertEqual(receive(pub), (0x50, b'\0\7'))
        send(pub, 0x62, b'\0\7')
        self.assertEqual(receive(pub), (0x70, b'\0\7'))
        mid, props = self.downlink(sub, b'ok')
        self.assertEqual(props, TEXT)
        send(sub, 0x40, mid)
        send(pub, 0x31, prefix + bad)
        self.assertEqual(receive(pub), (0xe0, b'\x99\0'))
        self.assertEqual(pub.recv(1), b'')
        self.assert_no_delivery(sub)
        again = self.connect(b'late')
        self.subscribe(again, self.topic)
        self.assert_no_delivery(again)

    def test_validate_will_before_admission_and_restore_retained_utf8(self):
        sub = self.connect(b'reader', properties=expiry(300))
        self.subscribe(sub, self.topic)
        props = content(b'text/plain; charset=utf-8') + TEXT
        self.will(props=props, payload=b'\xc1\x80', retain=True, reason=0x99)
        self.assert_no_delivery(sub)
        value = '离线'.encode()
        self.will(props=b'\x18\0\0\0\1' + props, payload=value,
                  ttl=60, retain=True)
        self.restart(True)
        sub = self.connect(b'reader', clean=False, present=True, properties=expiry(300))
        mid, actual = self.downlink(sub, value)
        self.assertEqual(actual, props)
        send(sub, 0x40, mid)
        self.disconnect(sub)
        self.restart(False)
        late = self.connect(b'late')
        self.subscribe(late, self.topic)
        _, actual = self.delivery(late, value)
        self.assertEqual(actual, props)

    def test_reject_malformed_or_duplicate_publish_and_will_fields(self):
        for n, (props, code) in enumerate([
            (TEXT + BINARY, 0x82), (content(b'') + content(b'x'), 0x82),
            (b'\x01\2', 0x82), (b'\x01\xff', 0x82), (b'\x01', 0x81),
            (content(b'a\0b'), 0x81), (content(b'\xed\xa0\x80'), 0x81),
            (b'\x03\0\3ab', 0x81), (b'\x81\0\1', 0x81),
        ]):
            with self.subTest(properties=props):
                self.will(props=props, reason=code)
                pub = self.connect(str(n).encode())
                send(pub, 0x32, field(self.topic) + b'\0\1' + properties(props) + b'ok')
                self.assertEqual(receive(pub), (0xe0, bytes([code, 0])))
        self.assertEqual(self.status()['published'], '0')

    def test_payload_fields_not_allowed_on_control_packets(self):
        for props in [TEXT, content(b'text/plain')]:
            self.connect(b'bad', properties=props, reason=0x81)
            for kind, prefix, suffix in [
                (0x82, b'\0\1', field(self.topic) + b'\1'),
                (0xa2, b'\0\1', field(self.topic)),
                (0x40, b'\0\1\0', b''),
                (0xe0, b'\0', b''),
            ]:
                client = self.connect(f'test-{props[0]}-{kind}'.encode())
                send(client, kind, prefix + properties(props) + suffix)
                self.assertEqual(receive(client), (0xe0, b'\x81\0'))
        self.assertEqual(self.status()['subscriptions'], 0)

    def test_durable_binary_and_text_obey_new_packet_limit_on_replay(self):
        sub = self.connect(b'sub', properties=expiry(300))
        self.subscribe(sub, self.topic)
        self.disconnect(sub)
        pub = self.connect(b'pub')
        token = b'\x09' + field(b'\x01\x03\xff')
        tag = b'\x26' + field(b'k') + field(b'v')
        props = token + tag + TEXT + content(b'application/json') + tag
        data = '{"value":"正常"}'.encode()
        self.publish(pub, data, props)
        binary = content(b'image/png') + BINARY
        self.publish(pub, b'\x89PNG\0', binary)
        self.restart(False)
        sub = self.connect(b'sub', clean=False, present=True, properties=expiry(300) + b'\x21\0\1')
        mid, actual = self.downlink(sub, data)
        self.assertEqual(actual, props)
        self.restart(True)
        size = 7 + len(self.topic) + len(props) + len(data)
        for limit in (size - 1, size):
            sub = self.connect(b'sub', clean=False, present=limit == size,
                               properties=expiry(300) + b'\x27' + struct.pack('!I', limit),
                               reason=0 if limit == size else 0x95)
        self.assertEqual(self.downlink(sub, data, dup=True), (mid, props))
        send(sub, 0x40, mid)
        mid, actual = self.downlink(sub, b'\x89PNG\0')
        self.assertEqual(actual, binary)
        send(sub, 0x40, mid)
        self.assert_no_delivery(sub)

    def test_qos2_replayed_id_cannot_replace_or_invalidate_an_accepted_message(self):
        pub = self.connect(b'pub', properties=expiry(300))
        sub = self.connect(b'sub', properties=expiry(300))
        self.subscribe(sub, self.topic, qos=2, granted=2)
        prefix = field(self.topic) + b'\0\1'
        props = TEXT + content(b'text/plain')
        send(pub, 0x34, prefix + properties(props) + b'first')
        self.assertEqual(receive(pub), (0x50, b'\0\1'))
        mid, actual = self.delivery(sub, b'first', qos=2, retained=False, ack=False)
        self.assertEqual(actual, props)
        self.restart(True)
        pub = self.connect(b'pub', clean=False, present=True, properties=expiry(300))
        send(pub, 0x3c, prefix + properties(TEXT) + b'\xff')
        self.assertEqual(receive(pub), (0x50, b'\0\1'))
        send(pub, 0x62, b'\0\1')
        self.assertEqual(receive(pub), (0x70, b'\0\1'))
        sub = self.connect(b'sub', clean=False, present=True, properties=expiry(300))
        self.assertEqual(self.delivery(sub, b'first', qos=2, retained=False, dup=True), (mid, props))
        self.assert_no_delivery(sub)

    def test_shared_handoff_changes_subscription_id_not_format(self):
        first, second, pub = [self.connect(name) for name in (b'a', b'b', b'pub')]
        group = b'$share/workers/local/+'
        for client, sid in ((first, 1), (second, 2)):
            send(client, 0x82, b'\0\1\2\x0b' + bytes([sid]) + field(group) + b'\1')
            self.assertEqual(receive(client), (0x90, b'\0\1\0\1'))
        alias = b'\x23\0\7'
        props = b'\x08' + field(b'local/reply') + content(b'text/plain')
        self.publish(pub, b'job', props + alias + TEXT)
        self.assertEqual(self.downlink(first, b'job')[1], b'\x0b\1' + props + TEXT)
        self.assert_no_delivery(second)
        self.disconnect(first)
        mid, actual = self.downlink(second, b'job')
        self.assertEqual(actual, b'\x0b\2' + props + TEXT)
        send(second, 0x40, mid)
        self.publish(pub, b'\xff', alias, topic=b'')
        mid, actual = self.downlink(second, b'\xff')
        self.assertEqual(actual, b'\x0b\2')
        send(second, 0x40, mid)

    def test_rejected_text_cannot_overwrite_retained_and_empty_text_clears_it(self):
        pub = self.connect(b'pub')
        prefix = field(self.topic) + b'\0\1'
        props = content(b'application/json') + TEXT
        # Content Type is an application hint. Even non-JSON UTF-8 must be forwarded.
        send(pub, 0x33, prefix + properties(props) + b'not json')
        self.assertEqual(receive(pub), (0x40, b'\0\1'))
        send(pub, 0x33, prefix + properties(TEXT) + b'\xff')
        self.assertEqual(receive(pub), (0x40, b'\0\1\x99\0'))
        self.restart(True)
        sub = self.connect(b'late')
        self.subscribe(sub, self.topic)
        self.assertEqual(self.delivery(sub, b'not json')[1], props)
        pub = self.connect(b'pub')
        send(pub, 0x33, prefix + properties(props))
        self.assertEqual(receive(pub), (0x40, b'\0\1'))
        self.assertEqual(self.delivery(sub, b'', retained=False)[1], props)
        self.restart(False)
        again = self.connect(b'later')
        self.subscribe(again, self.topic)
        self.assert_no_delivery(again)

    def test_exact_64_kib_including_multibyte_content_type(self):
        sub = self.connect(b'sub')
        self.subscribe(sub, self.topic)
        pub = self.connect(b'pub')
        # Full 65536 bytes. Both lengths need three bytes, including 65516 of properties.
        props = TEXT + content('测'.encode() * 21837)
        packet = b'\x30\xfc\xff\3' + field(self.topic) + b'\xec\xff\3' + props + b'v'
        self.assertEqual(len(packet), 65536)
        pub.sendall(packet)
        self.assertEqual(read_exact(sub, len(packet)), packet)
        # The next larger length must be rejected without waiting for its body.
        pub.sendall(b'\x30\xfd\xff\3')
        self.assertEqual(pub.recv(1), b'')
        self.assert_no_delivery(sub)

    def test_denied_publish_uses_acl_reason_and_never_reaches_subscriber(self):
        sub = self.connect(b'sub')
        self.subscribe(sub, self.topic)
        pub = self.connect(b'pub')
        self.ctl('acl', 'local', 'allow:sub:local/#')
        for data in [b'ok', b'\xff']:
            self.publish(pub, data, TEXT + content(b'text/plain'), reason=0x87)
        self.assert_no_delivery(sub)
