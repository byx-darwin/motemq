"""MQTT 5 request/response over public sockets, durable sessions and restarts."""
import socket
import struct

from test_broker import field, read_exact, receive, send
from test_sessions import SessionFixture, expiry


def response(topic):
    return b'\x08' + field(topic)


def correlation(data):
    return b'\x09' + field(data)


class RequestResponse(SessionFixture):
    command = b'local/device/read'
    reply = 'local/回复/ops'.encode()

    def take(self, client, topic, payload, props, *, ack=True, dup=False):
        mid, actual = self.downlink(client, payload, topic=topic, dup=dup)
        self.assertEqual(actual, props)
        if ack:
            send(client, 0x40, mid)
        return mid

    def test_reverse_order_responses_match_binary_tokens(self):
        requester = self.connect(b'ops')
        device = self.connect(b'device')
        self.subscribe(requester, self.reply)
        self.subscribe(device, self.command)
        requests = [(b'read-a', b'\0\xff\1'), (b'read-b', b'\0\xff\2')]
        for payload, token in requests:
            props = response(self.reply) + correlation(token)
            self.publish(requester, payload, props, topic=self.command)
            self.take(device, self.command, payload, props)
        # PUBACK only acknowledges acceptance. Only the device can supply the result.
        self.assert_no_delivery(requester)
        for payload, token in reversed(requests):
            self.publish(device, b'ok-' + payload, correlation(token), topic=self.reply)
        for payload, token in reversed(requests):
            self.take(requester, self.reply, b'ok-' + payload, correlation(token))
        self.assert_no_delivery(device)

    def arm(self, props, reason=0):
        sock = socket.create_connection(self.address, timeout=3)
        self.addCleanup(sock.close)
        # Clean Start, QoS 1, retained Will with a persistent session.
        send(sock, 0x10, field(b'MQTT') + b'\5\xee\0\x1e\5' + expiry(120) + field(b'w')
             + bytes([len(props)]) + props + field(self.command) + field(b'check')
             + field(b'local') + field(self.password.encode()))
        kind, ack = receive(sock)
        self.assertEqual((kind, ack[:2]), (0x20, bytes([0, reason])))
        return sock

    def test_will_request_survives_restart_and_retained_replay(self):
        device = self.connect(b'device', properties=expiry(300))
        self.subscribe(device, self.command)
        props = response(self.reply) + correlation(b'\xff\0will')
        self.arm(b'\x18\0\0\0\1' + props)
        self.restart(True)
        device = self.connect(b'device', clean=False, present=True, properties=expiry(300))
        self.take(device, self.command, b'check', props)
        self.restart(False)
        late = self.connect(b'late')
        self.subscribe(late, self.command)
        kind, body = receive(late)
        prefix = field(self.command)
        self.assertEqual((kind, body[:len(prefix)]), (0x33, prefix))
        self.assertEqual(body[len(prefix)+2:], bytes([len(props)]) + props + b'check')

    def test_request_properties_rejected_on_control_packets(self):
        for props in (response(self.reply), correlation(b'\0')):
            self.connect(b'bad-connect', properties=props, reason=0x81)
            for kind, prefix, suffix in [(0x82, b'\0\7', field(self.command) + b'\1'),
                                         (0xa2, b'\0\7', field(self.command)),
                                         (0xe0, b'\0', b''), (0x40, b'\0\1\0', b'')]:
                client = self.connect(f'bad-{kind}-{props[0]}'.encode())
                send(client, kind, prefix + bytes([len(props)]) + props + suffix)
                self.assertEqual(receive(client), (0xe0, b'\x81\0'))
        self.connect(b'bad-request-flag', properties=b'\x19\2', reason=0x82)
        self.connect(b'duplicate-request-flag', properties=b'\x19\1\x19\1', reason=0x82)
        self.assertEqual(self.status()['subscriptions'], 0)

    def test_reply_destination_never_grants_publish_or_subscribe_permission(self):
        password = self.password.encode()
        self.ctl('add', 'device', password=password)
        self.ctl('acl', 'device', 'allow:sub:local/device/read', 'allow:pub:local/results/ops')
        device = socket.create_connection(self.address, timeout=4)
        self.addCleanup(device.close)
        send(device, 0x10, field(b'MQTT') + b'\5\xc2\0\x1e\0' + field(b'sensor')
             + field(b'device') + field(password))
        kind, ack = receive(device)
        self.assertEqual((kind, ack[:2]), (0x20, b'\0\0'))
        self.subscribe(device, self.command)
        requester = self.connect(b'ops')
        self.subscribe(requester, b'local/results/#')
        token = correlation(b'opaque')
        for key, reason in [(b'local/results/private', 0x87), (b'local/results/ops', 0)]:
            props = response(key) + token
            self.publish(requester, b'read', props, topic=self.command)
            self.take(device, self.command, b'read', props)
            self.subscribe(device, key, granted=0x87)
            self.publish(device, b'value', token, topic=key, reason=reason)
            if reason:
                self.assert_no_delivery(requester)
            else:
                self.take(requester, key, b'value', token)
        self.ctl('acl', 'device', 'allow:sub:local/device/read')
        self.publish(device, b'revoked', token, topic=b'local/results/ops', reason=0x87)
        self.assert_no_delivery(requester)

    def test_invalid_fields_rejected_for_publish_and_will(self):
        for i, (props, reason) in enumerate([
            (response(b''), 0x90), (response(b'local/+'), 0x90), (response(b'a/#'), 0x90),
            (response(b'local/\0'), 0x81), (response(b'\xc0\x80'), 0x81),
            (response(self.reply) * 2, 0x82), (correlation(b'') * 2, 0x82),
            (b'\x08\0\2x', 0x81), (b'\x09\0\2x', 0x81), (b'\x88\0\0\1t', 0x81),
        ]):
            with self.subTest(index=i):
                self.arm(props, reason=reason)
                client = self.connect(str(i).encode())
                send(client, 0x32, field(self.command) + b'\0\4' + bytes([len(props)]) + props + b'x')
                self.assertEqual(receive(client), (0xe0, bytes([reason, 0])))
                self.assertEqual(client.recv(1), b'')
        self.assertEqual(self.status()['published'], '0')

    def test_absent_empty_and_binary_fields_are_distinct(self):
        sub = self.connect(b'sub')
        self.subscribe(sub, self.command)
        pub = self.connect(b'pub', properties=b'\x19\1')
        for props in (response(self.reply), response(self.reply) + correlation(b''),
                      correlation(b''), correlation(b'\xff\x80\0'), b''):
            send(pub, 0x30, field(self.command) + bytes([len(props)]) + props + b'value')
            self.assertEqual(receive(sub), (0x30, field(self.command) + bytes([len(props)]) + props + b'value'))

    def test_alias_only_reuse_does_not_reuse_request_fields(self):
        readers = [self.connect(client) for client in (b'one', b'two')]
        for reader in readers:
            self.subscribe(reader, self.command, qos=0, granted=0)
        pub = self.connect(b'pub')
        alias = b'\x23\0\x07'
        token = correlation(b'\xff')
        address = response(self.reply)
        tag = b'\x26' + field(b'job') + field(b'1')
        for topic, incoming, expected in [
            (self.command, tag + address + alias + token, tag + address + token),
            (b'', alias + correlation(b''), correlation(b'')),
            (b'', alias, b''),
        ]:
            send(pub, 0x30, field(topic) + bytes([len(incoming)]) + incoming + b'job')
            for reader in readers:
                self.assertEqual(receive(reader), (0x30, field(self.command)
                                                   + bytes([len(expected)]) + expected + b'job'))

    def test_offline_request_and_its_reply_survive_independent_restarts(self):
        device = self.connect(b'device', properties=expiry(300))
        self.subscribe(device, self.command)
        self.disconnect(device)
        requester = self.connect(b'ops', properties=expiry(300))
        self.subscribe(requester, self.reply)
        token = correlation(b'\0\x80\xff')
        props = response(self.reply) + token
        self.publish(requester, b'read', props, topic=self.command)
        self.disconnect(requester)
        self.restart(False)
        device = self.connect(b'device', properties=expiry(300), clean=False, present=True)
        mid = self.take(device, self.command, b'read', props, ack=False)
        self.restart(True)
        # A 1-byte smaller receive limit must not silently strip either field.
        limit = 7 + len(self.command) + len(props) + len(b'read')
        self.connect(b'device', properties=expiry(300) + b'\x27' + struct.pack('!I', limit - 1),
                     clean=False, reason=0x95)
        device = self.connect(b'device', properties=expiry(300) + b'\x27' + struct.pack('!I', limit),
                              clean=False, present=True)
        self.assertEqual(self.take(device, self.command, b'read', props, dup=True), mid)
        self.publish(device, b'42', token, topic=self.reply)
        self.restart(True)
        requester = self.connect(b'ops', properties=expiry(300), clean=False, present=True)
        self.take(requester, self.reply, b'42', token)
        self.assert_no_delivery(requester)

    def test_shared_handoff_preserves_request_and_changes_identifier(self):
        group = b'$share/workers/local/device/+'
        a, b, ops = [self.connect(name) for name in (b'a', b'b', b'ops')]
        for client, sid in ((a, 1), (b, 2)):
            send(client, 0x82, b'\0\1\2\x0b' + bytes([sid]) + field(group) + b'\1')
            self.assertEqual(receive(client), (0x90, b'\0\1\0\1'))
        self.subscribe(ops, self.reply)
        user = b'\x26' + field(b'tag') + field(b'one')
        token = correlation(b'job-1')
        props = user + response(self.reply) + user + token
        self.publish(ops, b'job', props, topic=self.command)
        self.take(a, self.command, b'job', b'\x0b\1' + props, ack=False)
        self.assert_no_delivery(b)
        self.disconnect(a)
        self.take(b, self.command, b'job', b'\x0b\2' + props)
        self.publish(b, b'ok', token, topic=self.reply)
        self.take(ops, self.reply, b'ok', token)
        self.assert_no_delivery(ops)

    def test_qos2_duplicate_cannot_rewrite_response_address(self):
        device = self.connect(b'device', properties=expiry(300) + b'\x22\0\1')
        self.subscribe(device, self.command, qos=2, granted=2)
        pub = self.connect(b'ops', properties=expiry(300))
        original = correlation(b'\0\xff') + response(self.reply)
        for flags, props in [(0x34, original), (0x3c, response(b'local/other'))]:
            send(pub, flags, field(self.command) + b'\0\1' + bytes([len(props)]) + props + b'job')
            self.assertEqual(receive(pub), (0x50, b'\0\1'))
        prefix = field(self.command)
        kind, body = receive(device)
        self.assertEqual((kind, body[:len(prefix)]), (0x34, prefix))
        mid = body[len(prefix):len(prefix)+2]
        self.assertEqual(body[len(prefix)+2:], bytes([len(original)+3]) + b'\x23\0\1' + original + b'job')
        self.assert_no_delivery(device)
        self.restart(True)
        device = self.connect(b'device', clean=False, present=True, properties=expiry(300))
        self.assertEqual(receive(device), (0x3c, prefix + mid + bytes([len(original)]) + original + b'job'))
        send(device, 0x50, mid)
        self.assertEqual(receive(device), (0x62, mid))
        send(device, 0x70, mid)
        pub = self.connect(b'ops', clean=False, present=True, properties=expiry(300))
        send(pub, 0x62, b'\0\1')
        self.assertEqual(receive(pub), (0x70, b'\0\1'))
        self.assert_no_delivery(device)

    def test_large_binary_token_and_response_topic_boundary(self):
        def vbi(number):
            parts = bytearray()
            while number >= 128:
                parts.append(number & 127 | 128)
                number >>= 7
            return bytes(parts + bytes([number]))

        device = self.connect(b'device')
        self.subscribe(device, self.command)
        pub = self.connect(b'ops')
        for size in (512, 513):
            props = response(b'r' * size) + correlation(bytes(range(256)) * 64)
            body = field(self.command) + vbi(len(props)) + props + b'value'
            packet = b'\x30' + vbi(len(body)) + body
            pub.sendall(packet)
            if size == 512:
                self.assertEqual(read_exact(device, len(packet)), packet)
            else:
                self.assertEqual(receive(pub), (0xe0, b'\x90\0'))
                self.assert_no_delivery(device)
