"""MQTT 5 Server Keep Alive through real sockets and broker restarts."""
import socket
import struct
import subprocess
import time

from test_assigned_id import connack_properties
from test_broker import BIN, field, receive, send
from test_sessions import SessionFixture, expiry


SETTING = 'MOTEMQ_SERVER_KEEP_ALIVE'


class ServerKeepAlive(SessionFixture):
    def configure(self):
        super().configure()
        self.env[SETTING] = '1'

    def login(self, name=b'reader', *, interval=30, props=b'', clean=True, present=False,
              reason=0, will=None, password=None, client=None):
        if client is None:
            client = socket.create_connection(self.address, timeout=4)
            self.addCleanup(client.close)
        flags = 0xc0 | (2 if clean else 0) | (0x0c if will is not None else 0)
        msg = field(b'MQTT') + bytes([5, flags]) + struct.pack('!H', interval)
        msg += bytes([len(props)]) + props + field(name)
        if will is not None:
            msg += b'\0' + field(b'local/status') + field(will)
        send(client, 0x10, msg + field(b'local') + field(password or self.password.encode()))
        kind, ack = receive(client)
        self.assertEqual((kind, ack[:2]), (0x20, bytes([int(present), reason])))
        fields = connack_properties(ack)
        if reason or SETTING not in self.env:
            self.assertNotIn(0x13, fields)
        else:
            self.assertEqual(fields.get(0x13), struct.pack('!H', int(self.env[SETTING])))
        return client, fields

    def test_server_can_require_heartbeat_even_when_client_requests_zero(self):
        client, _ = self.login(interval=0)
        start = time.monotonic()
        self.assertEqual(receive(client), (0xe0, b'\x8d\0'))
        self.assertTrue(1.2 < time.monotonic() - start < 3.2)
        self.assertEqual(client.recv(1), b'')

    def test_server_keep_alive_property_is_never_accepted_from_clients(self):
        prop = b'\x13\0\x1e'
        self.login(props=prop, reason=0x81)
        with socket.create_connection(self.address, timeout=3) as client:
            send(client, 0x10, field(b'MQTT') + b'\5\xce\0\x1e\0' + field(b'will')
                 + b'\3' + prop + field(b'local/status') + field(b'lost')
                 + field(b'local') + field(self.password.encode()))
            self.assertEqual(receive(client), (0x20, b'\0\x81\0'))
        for kind, prefix, suffix in [
            (0x30, field(b'local/data'), b'payload'),
            (0x82, b'\0\1', field(b'local/#') + b'\1'),
            (0xa2, b'\0\1', field(b'local/#')),
            (0x40, b'\0\1\0', b''),
            (0xe0, b'\0', b''),
        ]:
            client, _ = self.login(str(kind).encode())
            send(client, kind, prefix + b'\3' + prop + suffix)
            self.assertEqual(receive(client), (0xe0, b'\x81\0'))
        self.assertEqual(self.status()['published'], '0')

    def test_status_and_wire_distinguish_unset_zero_and_maximum(self):
        self.assertEqual(self.status().get("serverKeepAliveSeconds"), 1)
        for seconds in (0, 65535, None):
            if seconds is None:
                del self.env[SETTING]
            else:
                self.env[SETTING] = str(seconds)
            self.restart(False)
            self.assertEqual(self.status().get("serverKeepAliveSeconds"), seconds)
            client, _ = self.login(interval=1)
            if seconds is None:
                self.assertEqual(receive(client), (0xe0, b'\x8d\0'))
            else:
                time.sleep(1.8)
                send(client, 0xc0, b'')
                self.assertEqual(receive(client), (0xd0, b''))
                self.disconnect(client)

    def test_heartbeat_and_publication_both_refresh_the_deadline(self):
        client, _ = self.login(interval=65535)
        for ping in (True, False, True):
            time.sleep(0.7)
            if ping:
                send(client, 0xc0, b'')
                self.assertEqual(receive(client), (0xd0, b''))
            else:
                self.publish(client, b'activity')
        start = time.monotonic()
        self.assertEqual(receive(client), (0xe0, b'\x8d\0'))
        self.assertTrue(1.2 < time.monotonic() - start < 3.2)

    def test_outgoing_qos0_and_partial_incoming_frame_do_not_refresh_deadline(self):
        reader, _ = self.login()
        self.subscribe(reader, b'local/data', qos=0, granted=0)
        start = time.monotonic()
        writer, _ = self.login(b'writer')
        time.sleep(0.55)
        reader.sendall(b'\xc0')  # The Remaining Length byte is missing.
        for payload in (b'first', b'second'):
            self.publish(writer, payload)
            self.assertEqual(receive(reader), (0x30, field(b'local/data') + b'\0' + payload))
            time.sleep(0.32)
        self.assertEqual(receive(reader), (0xe0, b'\x8d\0'))
        self.assertLess(time.monotonic() - start, 2.1)

    def test_timeout_fires_will_and_reconnect_uses_new_policy(self):
        observer, _ = self.login(b'observer')
        self.subscribe(observer, b'local/status')
        device, _ = self.login(b'sensor', props=expiry(300), will=b'lost')
        self.subscribe(device, b'local/data')
        time.sleep(0.75)
        send(observer, 0xc0, b'')
        self.assertEqual(receive(observer), (0xd0, b''))
        self.assertEqual(receive(device), (0xe0, b'\x8d\0'))
        mid, _ = self.downlink(observer, b'lost', topic=b'local/status')
        send(observer, 0x40, mid)
        self.publish(observer, b'offline')
        self.env[SETTING] = '15'
        self.restart(True)
        device, _ = self.login(b'sensor', interval=1, props=expiry(300), clean=False, present=True)
        mid, _ = self.downlink(device, b'offline')
        send(device, 0x40, mid)
        time.sleep(1.8)
        self.assert_no_delivery(device)

    def test_required_interval_and_assigned_id_take_priority_over_alias(self):
        def limit(n):
            return b'\x27' + struct.pack('!I', n)

        for name, minimum in ((b'fixed', 24), (b'', 50)):
            self.login(name, props=limit(minimum - 1) + expiry(60), reason=0x95, will=b'never')
            for n in (minimum, minimum + 2, minimum + 3):
                client, ack = self.login(name, props=limit(n))
                self.assertEqual(0x12 in ack, not name)
                self.assertEqual(0x22 in ack, n == minimum + 3)
                self.disconnect(client)
        self.assertEqual(self.status()['published'], '0')
        self.login(password=b'wrong-password', reason=0x86)

    def test_config_rejects_invalid_interval_before_listening(self):
        self.stop(self.broker)
        wrong = self.env.copy()
        wrong['MOTEMQ_SERVER_KEEPALIVE'] = wrong.pop(SETTING)
        with subprocess.Popen([BIN / 'motemq-broker'], env=wrong, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE) as process:
            try:
                _, err = process.communicate(timeout=2)
            except subprocess.TimeoutExpired:
                self.stop(process)
                self.fail("Misspelled keep-alive setting was silently ignored")
            self.assertNotEqual(process.returncode, 0)
            self.assertIn(SETTING.encode(), err)
        for invalid in ('', '-1', '+1', ' 1', '1s', '0.5', '65536', '１２'):
            with self.subTest(value=invalid):
                result = subprocess.run([BIN / 'motemq-broker'], env={**self.env, SETTING: invalid},
                                        capture_output=True, timeout=3)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(SETTING.encode(), result.stderr)
                self.assertNotIn(b'listening on', result.stdout)

    def test_websocket_ping_is_not_mqtt_traffic(self):
        from test_broker import HOST, ports
        from test_websocket import upgrade
        port = ports()[0]
        self.env['MOTEMQ_WS_PORT'] = port
        self.restart(False)
        with socket.create_connection((HOST, int(port)), timeout=4) as sock:
            ws = upgrade(self, sock)
            self.login(client=ws, interval=0)
            time.sleep(0.8)
            ws.sendall(b'ws', opcode=0x89)
            self.assertEqual(ws.frame(), (0x8a, b'ws'))
            self.assertEqual(receive(ws), (0xe0, b'\x8d\0'))
            self.assertEqual(ws.frame()[0], 0x88)

    def test_packet_limit_refusal_preserves_the_existing_session(self):
        owner, _ = self.login(props=expiry(300))
        self.subscribe(owner, b'local/data')
        self.disconnect(owner)
        pub, _ = self.login(b'pub')
        self.publish(pub, b'queued')
        self.login(props=b'\x27\0\0\0\x17', clean=True, reason=0x95, will=b'not armed')
        sub, _ = self.login(props=expiry(300), clean=False, present=True)
        mid, _ = self.downlink(sub, b'queued')
        send(sub, 0x40, mid)
        self.assertEqual(self.status()['published'], '1')

    def test_no_override_when_unconfigured_and_client_selects_zero(self):
        del self.env[SETTING]
        self.restart(False)
        client, _ = self.login(interval=0)
        time.sleep(1.8)
        send(client, 0xc0, b'')
        self.assertEqual(receive(client), (0xd0, b''))
