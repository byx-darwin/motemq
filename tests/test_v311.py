"""Independent MQTT 3.1.1 frames, MQTT 5 peers and isolated device listeners."""
import secrets
import socket
import subprocess
import unittest

from test_broker import BIN, HOST, field, ports, receive, send
from test_clients import ClientCLI
from test_sessions import SessionFixture, publish_frame
from test_tls import TlsFixture
from test_websocket import upgrade

TOPIC = field(b'local/data')


class Legacy(ClientCLI):
    def raw(self, address=None):
        sock = socket.create_connection(address or self.address, timeout=3)
        self.addCleanup(sock.close)
        return sock

    def device(self, client=b'sensor', *, clean=True, present=False, password=None,
               username=b'local', reason=0, will=b'', sock=None):
        sock = sock or self.raw()
        flags = 0xc0 | (2 if clean else 0) | (12 if will else 0)
        send(sock, 0x10, field(b'MQTT') + bytes([4, flags, 0, 17]) + field(client) + will
             + field(username) + field(password or self.password.encode()))
        self.assertEqual(receive(sock), (0x20, bytes([int(present), reason])))
        if reason:
            self.assertEqual(sock.recv(1), b'')
        return sock

    def listen(self, sock, qos=1):
        send(sock, 0x82, b'\0\2' + TOPIC + bytes([qos]))
        self.assertEqual(receive(sock), (0x90, bytes([0, 2, qos])))

    def delivery(self, sock, payload, kind=0x32):
        header, body = receive(sock)
        self.assertEqual(header, kind)
        packet_id = body[len(TOPIC):len(TOPIC)+2]
        self.assertNotEqual(packet_id, b'\0\0')
        self.assertEqual(body, TOPIC + packet_id + payload)
        return packet_id

    def leave(self, sock):
        send(sock, 0xe0, b'')
        self.assertEqual(sock.recv(1), b'')
        sock.close()


class Mixed(Legacy, SessionFixture):
    def test_legacy_burst_stops_on_first_denial(self):
        sub = self.connect(b'console')
        self.subscribe(sub, b'local/data')
        device = self.device()
        device.sendall(publish_frame(1, b'first', legacy=True)
                       + publish_frame(2, b'valid', legacy=True)
                       + publish_frame(3, b'denied', topic=b'private/data', legacy=True)
                       + publish_frame(4, b'never', legacy=True))
        for n in (1, 2):
            self.assertEqual(receive(device), (0x40, bytes([0, n])))
        self.assertEqual(device.recv(1), b'')
        for value in (b'first', b'valid'):
            send(sub, 0x40, self.downlink(sub, value)[0])
        self.assert_no_delivery(sub)

    def test_binary_both_directions_and_unsubscribe(self):
        device = self.device()
        peer = self.connect(b'console')
        self.subscribe(peer, b'local/+')
        for data in (b'', b'\0\xff', b'\x80\xffabc'):
            send(device, 0x30, TOPIC + data)
            self.assertEqual(receive(peer), (0x30, TOPIC + b'\0' + data))
        send(device, 0x32, TOPIC + b'\0\3\xff\x01')
        self.assertEqual(receive(device), (0x40, b'\0\3'))
        mid, props = self.downlink(peer, b'\xff\x01')
        self.assertEqual(props, b'')
        send(peer, 0x40, mid)
        send(peer, 0xa2, b'\0\1\0' + field(b'local/+'))
        self.assertEqual(receive(peer), (0xb0, b'\0\1\0\0'))
        self.listen(device)
        self.publish(peer, b'\0\xff', props=b'\x02\0\0\0\x3c\x26' + field(b'k') + field(b'v'))
        send(device, 0x40, self.delivery(device, b'\0\xff'))
        send(device, 0xa2, b'\0\4' + TOPIC)
        self.assertEqual(receive(device), (0xb0, b'\0\4'))
        self.publish(peer, b'gone')
        self.assert_no_delivery(device)
        self.leave(device)

    def test_durable_offline_and_inflight_across_two_crashes(self):
        sensor = self.device(clean=False)
        self.listen(sensor)
        self.leave(sensor)
        self.publish(self.connect(b'console'), b'offline')
        self.restart(True)
        first = self.device(clean=False, present=True)
        packet_id = self.delivery(first, b'offline')
        self.restart(True)
        again = self.device(clean=False, present=True)
        self.assertEqual(self.delivery(again, b'offline', 0x3a), packet_id)
        send(again, 0x40, packet_id)
        self.leave(again)
        self.leave(self.device())
        self.assert_no_delivery(self.device(clean=False))

    def test_qos_two_both_directions_and_duplicate_release(self):
        device = self.device()
        self.listen(device, 2)
        send(device, 0x34, TOPIC + b'\0\7\xff')
        self.assertEqual(receive(device), (0x50, b'\0\7'))
        mid = self.delivery(device, b'\xff', 0x34)
        for _ in range(2):
            send(device, 0x62, b'\0\7')
            self.assertEqual(receive(device), (0x70, b'\0\7'))
        send(device, 0x50, mid)
        self.assertEqual(receive(device), (0x62, mid))
        send(device, 0x70, mid)
        self.assert_no_delivery(device)

    def test_retained_and_will(self):
        peer = self.connect(b'console')
        self.subscribe(peer, b'local/data')
        device = self.device(will=TOPIC + field(b'\0lost'))
        device.close()
        send(peer, 0x40, self.downlink(peer, b'\0lost')[0])
        send(peer, 0x31, TOPIC + b'\0retained')
        self.assertEqual(receive(peer), (0x30, TOPIC + b'\0retained'))
        reader = self.device(b'reader')
        self.listen(reader)
        self.assertEqual(receive(reader), (0x31, TOPIC + b'retained'))

    def test_refusals_suback_acl_and_kick(self):
        self.device(password=b'wrong', reason=4)
        self.device(b'', clean=False, reason=2)
        self.leave(self.device(b''))
        self.ctl('ban', 'blocked')
        self.device(b'blocked', reason=5)
        reader = self.device()
        send(reader, 0x82, b'\0\2' + TOPIC + b'\2' + field(b'private/#') + b'\1')
        self.assertEqual(receive(reader), (0x90, b'\0\2\2\x80'))
        send(reader, 0x32, field(b'private/topic') + b'\0\1denied')
        self.assertEqual(reader.recv(1), b'')
        other = self.device(b'other')
        connection = self.clients('get', 'other')['client']['connection']
        self.clients('kick', 'other', connection['connectionId'])
        self.assertEqual(other.recv(1), b'')

    def test_protocol_violations_do_not_emit_mqtt5_frames(self):
        for kind, body in [(0xe0, b'\0'), (0xf0, b''), (0x40, b'\0\1\0'),
                           (0x82, b'\0\2' + TOPIC + b'\5'), (0x30, b'\0\0\0')]:
            with self.subTest(kind=kind):
                sensor = self.device(str(kind).encode())
                send(sensor, kind, body)
                self.assertEqual(sensor.recv(1), b'')
        for flags in [0xc3, 0x42]:
            sock = self.raw()
            send(sock, 0x10, field(b'MQTT') + bytes([4, flags, 0, 30]) + field(b'bad'))
            self.assertEqual(sock.recv(1), b'')

    def test_version_and_keep_alive_are_per_connection(self):
        self.env.update(MOTEMQ_SERVER_KEEP_ALIVE='60')
        self.restart(False)
        self.device()
        self.connect(b'console')
        clients = {c['clientId']: c['connection'] for c in self.clients('list')['clients']}
        self.assertEqual([(net['protocolVersion'], net['keepAlive']) for net in
                          (clients['sensor'], clients['console'])], [('3.1.1', 17), ('5.0', 60)])

    def test_session_upgrade_then_downgrade_with_pending_message(self):
        first = self.device(clean=False)
        self.listen(first)
        self.leave(first)
        console = self.connect(b'console')
        self.publish(console, b'\x11first')
        modern = self.connect(b'sensor', clean=False, present=True, properties=b'\x11\0\0\0\x3c')
        send(modern, 0x40, self.downlink(modern, b'\x11first')[0])
        self.publish(console, b'next', props=b'\x03' + field(b'text/plain'))
        mid, props = self.downlink(modern, b'next')
        self.assertTrue(props)
        self.disconnect(modern)
        again = self.device(clean=False, present=True)
        self.assertEqual(self.delivery(again, b'next', 0x3a), mid)
        send(again, 0x40, mid)
        self.assert_no_delivery(again)

    def test_loopback_default_and_opt_in_device_port(self):
        listeners = self.status()['mqttListeners']
        self.assertEqual([(item['address'], item['port']) for item in listeners], [self.address])
        device = (HOST, int(ports()[0]))
        self.env['MOTEMQ_DEVICE_BIND'] = f'{HOST}:{device[1]}'
        self.restart(False)
        sensor = self.device(sock=self.raw(device))
        self.listen(sensor)
        self.publish(self.connect(b'writer'), b'job')
        send(sensor, 0x40, self.delivery(sensor, b'job'))
        self.assertEqual(self.clients('get', 'sensor')['client']['connection']['port'], device[1])
        self.assertEqual([(item['address'], item['port']) for item in self.status()['mqttListeners']],
                         [self.address, device])

    def test_malformed_filters_cannot_partially_change_a_persistent_session(self):
        for op in (0x82, 0xa2):
            with self.subTest(op=op):
                sensor = self.device(str(op).encode(), clean=False)
                if op == 0xa2:
                    self.listen(sensor)
                opts = b'\1' if op == 0x82 else b''
                send(sensor, op, b'\0\4' + TOPIC + opts + field(b'local/#/invalid') + opts)
                self.assertEqual(sensor.recv(1), b'')
                net = self.clients('get', str(op))['client']
                self.assertEqual(net['subscriptionCount'], int(op == 0xa2))

    def test_named_account_revocation_and_owner_isolation(self):
        pwd = secrets.token_hex(16).encode()
        self.ctl('add', 'meter', password=pwd)
        self.ctl('acl', 'meter', 'allow:sub:local/data')
        sensor = self.device(clean=False, username=b'meter', password=pwd)
        self.listen(sensor)
        source = self.connect(b'console')
        self.publish(source, b'job')
        send(sensor, 0x40, self.delivery(sensor, b'job'))
        self.assert_no_delivery(sensor)
        self.ctl('disable', 'meter')
        self.assertEqual(sensor.recv(1), b'')
        self.device(username=b'meter', password=pwd, reason=4)
        self.connect(b'sensor', reason=0x87)

    def test_unsupported_protocol_level(self):
        sock = self.raw()
        send(sock, 0x10, field(b'MQTT') + b'\x06\xc2\0\x1e' + field(b'bad'))
        self.assertEqual(receive(sock), (0x20, b'\0\1'))
        self.assertEqual(sock.recv(1), b'')


class DevicePorts(Legacy, TlsFixture):
    def test_device_port_inherits_mutual_tls_and_wss_routes(self):
        device, wss, _ = ports()
        self.env.update(MOTEMQ_DEVICE_BIND=f'{HOST}:{device}', MOTEMQ_WSS_PORT=wss)
        self.start_bound_client()
        address = (HOST, int(device))
        info = {entry['port']: entry for entry in self.status()['mqttListeners']}
        self.assertEqual((info[int(device)]['address'], info[int(device)]['transport'],
                          info[int(device)]['mutualTls']), (HOST, 'mTLS', True))
        self.device(sock=self.secure('writer', address=address), reason=5)
        sensor = self.device(sock=self.secure('reader', address=address))
        self.listen(sensor)
        browser = self.device(b'wss', sock=upgrade(self, self.secure('reader', address=(HOST, int(wss)))))
        send(browser, 0x32, TOPIC + b'\0\5\xff')
        self.assertEqual(receive(browser), (0x40, b'\0\5'))
        send(sensor, 0x40, self.delivery(sensor, b'\xff'))

    def test_bad_device_config_fails_before_starting(self):
        for value in ('', '0.0.0.0:1883', '203.0.113.10:1883', 'localhost:1883', '10.0.0.1:0',
                      '127.0.0.1', f'{HOST}:{self.address[1]}', f'{HOST}:{self.env["MOTEMQ_STATUS_PORT"]}',
                      f'{HOST}:{self.env["MOTEMQ_API_PORT"]}'):
            with self.subTest(value=value):
                result = subprocess.run([BIN / 'motemq-broker'], capture_output=True, timeout=4,
                                        env=dict(self.env, MOTEMQ_DEVICE_BIND=value))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(b'MOTEMQ_DEVICE_BIND', result.stderr)


if __name__ == '__main__':
    unittest.main()
