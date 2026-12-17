"""MQTT 5 server-assigned Client IDs observed over the public TCP listener."""
import socket
import struct

from test_broker import field, receive, send
from test_sessions import SessionFixture, expiry


def connack_properties(body):
    """Decode this broker's CONNACK fields without searching binary values for 0x12."""
    assert body[2] == len(body) - 3
    values = {}
    data = body[3:]
    while data:
        key, data = data[0], data[1:]
        assert key not in values
        if key == 0x12:
            length = struct.unpack('!H', data[:2])[0]
            data = data[2:]
        else:
            length = {0x13: 2, 0x21: 2, 0x22: 2, 0x25: 1, 0x27: 4, 0x28: 1, 0x29: 1, 0x2a: 1}[key]
        assert length <= len(data)
        values[key], data = data[:length], data[length:]
    return values


class AssignedId(SessionFixture):
    topic = b'local/data'

    def login(self, name=b'', *, clean=True, props=b'', username=b'local', password=None,
              present=False, reason=0, will=None):
        client = socket.create_connection(self.address, timeout=4)
        self.addCleanup(client.close)
        flags = 0xc0 | (2 if clean else 0) | (0x0c if will is not None else 0)
        msg = field(b'MQTT') + bytes([5, flags, 0, 30, len(props)]) + props + field(name)
        if will is not None:
            msg += b'\0' + field(self.topic) + field(will)
        send(client, 0x10, msg + field(username) + field(password or self.password.encode()))
        kind, ack = receive(client)
        self.assertEqual((kind, ack[:2]), (0x20, bytes([int(present), reason])))
        fields = connack_properties(ack)
        if reason or name:
            self.assertNotIn(0x12, fields)
        else:
            self.assertRegex(fields[0x12], rb'^[a-zA-Z0-9]{23}$')
        if reason:
            self.assertEqual(client.recv(1), b'')
        return client, fields

    def test_empty_connect_assigns_distinct_ids_and_routes_independently(self):
        a, first = self.login()
        b, second = self.login(clean=False)
        self.assertNotEqual(first[0x12], second[0x12])
        self.assertEqual(first[0x22], b'\0\x20')
        self.subscribe(a, self.topic)
        self.publish(b, b'one')
        mid, _ = self.downlink(a, b'one')
        send(a, 0x40, mid)
        self.assert_no_delivery(b)
        self.login(b'explicit')
        self.assertEqual(self.status()['connections'], 3)

    def test_max_packet_reserves_id_before_optional_alias_and_before_admission(self):
        def limit(n):
            return b'\x27' + struct.pack('!I', n)

        reader = self.connect(b'reader')
        self.subscribe(reader, self.topic)
        # 21-byte baseline + 1 property byte + 2 string length bytes + 23 ASCII bytes.
        for n in (5, 46):
            self.login(props=expiry(300) + limit(n), reason=0x95, will=b'should not fire')
        with socket.create_connection(self.address, timeout=3) as tiny:
            send(tiny, 0x10, field(b'MQTT') + b'\5\xc2\0\x1e\5' + limit(4)
                 + field(b'') + field(b'local') + field(self.password.encode()))
            self.assertEqual(tiny.recv(1), b'')
        self.assert_no_delivery(reader)
        self.assertEqual(self.status()['connections'], 1)
        self.assertEqual(self.status()['pendingWills'], 0)
        for n in (47, 49, 50):
            client, props = self.login(props=limit(n))
            self.assertEqual(0x22 in props, n >= 50)
            if n < 50:
                send(client, 0x30, field(self.topic) + b'\3\x23\0\1bad')
                self.assertEqual(receive(client), (0xe0, b'\x94\0'))
            else:
                self.disconnect(client)
        self.assert_no_delivery(reader)

    def test_assigned_id_is_server_only(self):
        forged = b'\x12' + field(b'claimed')
        self.login(props=forged, reason=0x81)
        self.login(b'fixed', props=forged, reason=0x81)
        with socket.create_connection(self.address, timeout=3) as client:
            send(client, 0x10, field(b'MQTT') + b'\5\xce\0\x1e\0' + field(b'')
                 + bytes([len(forged)]) + forged + field(self.topic) + field(b'will')
                 + field(b'local') + field(self.password.encode()))
            self.assertEqual(receive(client), (0x20, b'\0\x81\0'))
        for i, (kind, prefix, suffix) in enumerate([
            (0x30, field(self.topic), b'data'),
            (0x82, b'\0\1', field(self.topic) + b'\1'),
            (0xa2, b'\0\1', field(self.topic)),
            (0x40, b'\0\1\0', b''),
            (0xe0, b'\0', b''),
        ]):
            client = self.connect(str(i).encode())
            send(client, kind, prefix + bytes([len(forged)]) + forged + suffix)
            self.assertEqual(receive(client), (0xe0, b'\x81\0'))
        self.assertEqual(self.status()['published'], '0')

    def test_only_explicit_return_of_the_id_recovers_offline_and_inflight_data(self):
        sub, props = self.login(clean=False, props=expiry(300))
        assigned = props[0x12]
        self.subscribe(sub, self.topic)
        self.disconnect(sub)
        self.publish(self.connect(b'pub'), b'queued')
        self.restart(False)
        other, fields = self.login(clean=False, props=expiry(300))
        self.assertNotEqual(fields[0x12], assigned)
        self.assert_no_delivery(other)
        sub, _ = self.login(assigned, clean=False, props=expiry(300), present=True)
        mid, _ = self.downlink(sub, b'queued')
        self.restart(True)
        sub, _ = self.login(assigned, clean=False, props=expiry(300), present=True)
        self.assertEqual(self.downlink(sub, b'queued', dup=True)[0], mid)
        send(sub, 0x40, mid)
        self.disconnect(sub)
        sub, _ = self.login(assigned, clean=True, props=expiry(300))
        self.assert_no_delivery(sub)
        self.assertEqual(self.status()['subscriptions'], 0)

    def test_assignment_does_not_authorize_other_users_or_lift_bans(self):
        self.login(password=b'wrong', reason=0x86, props=expiry(300))
        self.ctl('add', 'reader', password=self.password.encode())
        self.ctl('acl', 'reader', 'allow:sub:local/#')
        self.login(username=b'reader', will=b'denied', reason=0x87)
        sub, props = self.login(username=b'reader', props=expiry(300))
        assigned = props[0x12]
        self.subscribe(sub, self.topic)
        self.publish(sub, b'denied', reason=0x87)
        self.login(assigned, username=b'reader', reason=0x85)
        self.assert_no_delivery(sub)
        self.disconnect(sub)
        self.publish(self.connect(b'pub'), b'private')
        for clean in (False, True):
            self.login(assigned, clean=clean, reason=0x87)
        sub, _ = self.login(assigned, username=b'reader', clean=False, present=True, props=expiry(300))
        mid, _ = self.downlink(sub, b'private')
        send(sub, 0x40, mid)
        self.ctl('ban', assigned.decode())
        self.assertEqual(receive(sub), (0xe0, b'\x87\0'))
        self.restart(True)
        self.login(assigned, username=b'reader', clean=False, reason=0x8a)
        self.ctl('disable', 'reader')
        self.login(username=b'reader', reason=0x86)

    def test_zero_expiry_removes_the_session_and_preserves_will_routing(self):
        reader = self.connect(b'reader')
        self.subscribe(reader, self.topic)
        sender, props = self.login(will=b'lost')
        self.subscribe(sender, b'local/other')
        sender.close()
        mid, _ = self.downlink(reader, b'lost')
        send(reader, 0x40, mid)
        again, _ = self.login(props[0x12], clean=False)
        self.assert_no_delivery(again)
        self.assertEqual(self.status()['subscriptions'], 1)

    def test_concurrent_empty_id_handshakes_never_share_a_session(self):
        peers = [socket.create_connection(self.address, timeout=4) for _ in range(32)]
        for client in peers:
            self.addCleanup(client.close)
        packet = (field(b'MQTT') + b'\5\xc2\0\x1e\0' + field(b'')
                  + field(b'local') + field(self.password.encode()))
        for client in peers:
            send(client, 0x10, packet)
        ids = set()
        for client in peers:
            kind, body = receive(client)
            self.assertEqual((kind, body[:2]), (0x20, b'\0\0'))
            ids.add(connack_properties(body)[0x12])
        self.assertEqual(len(ids), len(peers))
        self.assertEqual(self.status()['connections'], len(peers))
        for client in peers:
            send(client, 0xc0, b'')
            self.assertEqual(receive(client), (0xd0, b''))

    def test_no_local_uses_real_assigned_id_even_after_retained_replay(self):
        source, source_props = self.login(props=expiry(300))
        other, _ = self.login()
        self.subscribe(source, self.topic, qos=5)
        self.subscribe(other, self.topic, qos=5)
        send(source, 0x33, field(self.topic) + b'\0\1\0online')
        self.assertEqual(receive(source), (0x40, b'\0\1'))
        self.assert_no_delivery(source)
        mid, _ = self.downlink(other, b'online')
        send(other, 0x40, mid)
        self.restart(True)
        source, _ = self.login(source_props[0x12], clean=False, props=expiry(300), present=True)
        self.subscribe(source, self.topic, qos=5)
        self.assert_no_delivery(source)
        late, _ = self.login()
        self.subscribe(late, self.topic, qos=5)
        kind, body = receive(late)
        self.assertEqual(kind, 0x33)
        self.assertTrue(body.endswith(b'\0online'))

    def test_websocket_assigned_id_resumes_on_tcp(self):
        from test_broker import HOST, ports
        from test_websocket import upgrade
        port = ports()[0]
        self.env['MOTEMQ_WS_PORT'] = port
        self.restart(False)
        sock = socket.create_connection((HOST, int(port)), timeout=4)
        self.addCleanup(sock.close)
        web = upgrade(self, sock)
        send(web, 0x10, field(b'MQTT') + b'\5\xc2\0\x1e\5' + expiry(300)
             + field(b'') + field(b'local') + field(self.password.encode()))
        kind, ack = receive(web)
        self.assertEqual((kind, ack[:2]), (0x20, b'\0\0'))
        assigned = connack_properties(ack)[0x12]
        self.subscribe(web, self.topic)
        self.disconnect(web)
        self.publish(self.connect(b'publisher'), b'cross-port')
        tcp, _ = self.login(assigned, clean=False, props=expiry(300), present=True)
        mid, _ = self.downlink(tcp, b'cross-port')
        send(tcp, 0x40, mid)

    def test_shared_consumers_with_empty_ids_split_work(self):
        workers = [self.login()[0] for _ in range(2)]
        for worker in workers:
            self.subscribe(worker, b'$share/auto/local/+')
        pub, _ = self.login()
        for job in [b'one', b'two', b'three', b'four']:
            self.publish(pub, job)
        jobs = []
        for client in workers:
            for _ in range(2):
                kind, body = receive(client)
                prefix = field(self.topic)
                self.assertEqual((kind, body[:len(prefix)]), (0x32, prefix))
                jobs.append(body[len(prefix) + 3:])
                send(client, 0x40, body[len(prefix):len(prefix) + 2])
            self.assert_no_delivery(client)
        self.assertCountEqual(jobs, [b'one', b'two', b'three', b'four'])

    def test_empty_is_distinct_from_missing_malformed_or_oversized_id(self):
        self.login(b'bad\0name', reason=0x81)
        self.login(b'\xff', reason=0x81)
        with socket.create_connection(self.address, timeout=3) as client:
            send(client, 0x10, field(b'MQTT') + b'\5\xc2\0\x1e\0')
            self.assertEqual(receive(client), (0x20, b'\0\x81\0'))
        for length, code in ((128, 0), (129, 0x85)):
            name = b'a' * length
            with socket.create_connection(self.address, timeout=3) as client:
                body = (field(b'MQTT') + b'\5\xc2\0\x1e\0' + field(name)
                        + field(b'local') + field(self.password.encode()))
                client.sendall(bytes([0x10, len(body) & 127 | 128, len(body) >> 7]) + body)
                kind, ack = receive(client)
                self.assertEqual((kind, ack[:2]), (0x20, bytes([0, code])))
                self.assertNotIn(0x12, connack_properties(ack))
