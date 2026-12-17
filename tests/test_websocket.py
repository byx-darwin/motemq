"""MQTT 5 over real RFC 6455 sockets, independently of the broker codec."""
import base64
import hashlib
import os
import socket
import ssl
import subprocess
import struct

from test_broker import BIN, HOST, field, ports, read_exact, receive, send
from test_sessions import SessionFixture
from test_tls import TlsFixture


def upgrade(test, sock, path='/mqtt', protocol='mqtt', origin=None, status=101):
    key = base64.b64encode(os.urandom(16)).decode()
    request = (f'GET {path} HTTP/1.1\r\nHost: {HOST}:{sock.getpeername()[1]}\r\n'
               'Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n'
               f'Sec-WebSocket-Key: {key}\r\n')
    if protocol is not None:
        request += f'Sec-WebSocket-Protocol: {protocol}\r\n'
    if origin is not None:
        request += f'Origin: {origin}\r\n'
    sock.sendall((request + '\r\n').encode())
    response = bytearray()
    while not response.endswith(b'\r\n\r\n'):
        response.extend(read_exact(sock, 1))
        test.assertLess(len(response), 8192)
    lines = response.decode().split('\r\n')
    test.assertEqual(int(lines[0].split()[1]), status)
    if status == 101:
        headers = {k.lower(): v.strip() for k, v in (line.split(':', 1) for line in lines[1:-2])}
        accept = hashlib.sha1((key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').encode()).digest()
        test.assertEqual(headers['sec-websocket-accept'], base64.b64encode(accept).decode())
        test.assertEqual(headers['sec-websocket-protocol'], 'mqtt')
    return WebSocket(sock)


class WebSocket:
    def __init__(self, sock):
        self.sock = sock
        self.buffer = bytearray()

    def sendall(self, data, opcode=0x82):
        size = len(data)
        length = (bytes([128 + size]) if size < 126 else
                  b'\xfe' + struct.pack('!H', size) if size < 65536 else
                  b'\xff' + struct.pack('!Q', size))
        key = os.urandom(4)
        masked = bytes(b ^ key[i % 4] for i, b in enumerate(data))
        self.sock.sendall(bytes([opcode]) + length + key + masked)

    def frame(self):
        kind, size = read_exact(self.sock, 2)
        assert not size & 128, 'masked server frame'
        if size in (126, 127):
            size = int.from_bytes(read_exact(self.sock, 2 if size == 126 else 8), 'big')
        assert size <= 256 * 1024
        return kind, read_exact(self.sock, size)

    def recv(self, size):
        while not self.buffer:
            kind, data = self.frame()
            if kind == 0x88:
                return b''
            assert kind == 0x82, kind
            self.buffer.extend(data)
        chunk = bytes(self.buffer[:size])
        del self.buffer[:size]
        return chunk

    def close(self):
        self.sock.close()

    def fileno(self):
        return self.sock.fileno()


class WebSockets(SessionFixture):
    def configure(self):
        super().configure()
        self.ws_port = int(ports()[0])
        self.env['MOTEMQ_WS_PORT'] = str(self.ws_port)

    def ws(self, **options):
        sock = socket.create_connection((HOST, self.ws_port), timeout=3)
        self.addCleanup(sock.close)
        return upgrade(self, sock, **options)

    def login_ws(self, client=b'web'):
        sock = self.ws(protocol='other, mqtt')
        send(sock, 0x10, field(b'MQTT') + b'\5\xc2\0\x1e\0'
             + field(client) + field(b'local') + field(self.password.encode()))
        kind, ack = receive(sock)
        self.assertEqual((kind, ack[:2]), (0x20, b'\0\0'))
        return sock

    def test_tcp_and_ws_share_one_router(self):
        web = self.login_ws()
        tcp = self.connect(b'tcp')
        self.subscribe(web, b'local/data')
        self.publish(tcp, b'to web')
        send(web, 0x40, self.downlink(web, b'to web')[0])
        self.subscribe(tcp, b'local/from-web')
        self.publish(web, b'to tcp', topic=b'local/from-web')
        send(tcp, 0x40, self.downlink(tcp, b'to tcp', topic=b'local/from-web')[0])
        self.assertEqual(self.status()['connections'], 2)
        self.disconnect(web)

    def test_split_and_batched_packets_fragmented_messages_and_ping(self):
        web = self.ws()
        body = (field(b'MQTT') + b'\5\xc2\0\x1e\0'
                + field(b'partial') + field(b'local') + field(self.password.encode()))
        web.sendall(b'\x10')
        web.sendall(bytes([len(body)]) + body[:3], 0x02)
        web.sendall(b'hello', 0x89)
        self.assertEqual(web.frame(), (0x8a, b'hello'))
        web.sendall(body[3:] + b'\xc0\0\xc0\0', 0x80)
        self.assertEqual(receive(web)[0], 0x20)
        self.assertEqual(receive(web), (0xd0, b''))
        self.assertEqual(receive(web), (0xd0, b''))
        self.subscribe(web, b'local/data')
        web.sendall(b'\xc0')
        self.publish(self.connect(b'source'), b'live')
        mid, _ = self.downlink(web, b'live')
        web.sendall(b'\0\x40\2' + mid)
        self.assertEqual(receive(web), (0xd0, b''))

    def test_invalid_handshake_and_non_binary_data(self):
        for options in [dict(path='/invalid', status=404), dict(protocol=None, status=400),
                        dict(protocol='MQTT', status=400), dict(protocol='mqtt-old', status=400),
                        dict(origin='https://other.invalid', status=403),
                        dict(origin='null', status=403)]:
            with self.subTest(**options):
                self.ws(**options).close()
        web = self.login_ws()
        web.sendall(b'text', 0x81)
        kind, reason = web.frame()
        self.assertEqual((kind, reason[:2]), (0x88, b'\x03\xeb'))

    def test_origin_allowlist_and_websocket_close(self):
        self.env['MOTEMQ_WS_ORIGINS'] = 'https://console.example, http://localhost:4200'
        self.restart(False)
        for origin in ('https://console.example', 'http://localhost:4200', None):
            web = self.ws(origin=origin)
            web.sendall(b'\x03\xe8', 0x88)
            self.assertEqual(web.frame(), (0x88, b'\x03\xe8'))
        self.ws(origin='https://console.example.other', status=403).close()
        self.ws(origin=f'http://localhost:{self.ws_port}', status=403).close()

    def test_limits_and_shutdown_with_stalled_handshake(self):
        active = self.login_ws()
        stalled = socket.create_connection((HOST, self.ws_port), timeout=2)
        self.addCleanup(stalled.close)
        stalled.sendall(b'GET /mqtt HTTP/1.1\r\n')
        # Only the length is needed to reject an oversized frame.
        big = self.ws()
        big.sock.sendall(b'\x82\xff' + struct.pack('!Q', 256 * 1024 + 1) + b'abcd')
        kind, body = big.frame()
        self.assertEqual((kind, body[:2]), (0x88, b'\x03\xf1'))
        wrong = self.ws()
        wrong.sock.sendall(b'\x82\2\xc0\0')
        kind, body = wrong.frame()
        self.assertEqual((kind, body[:2]), (0x88, b'\x03\xea'))
        send(active, 0xc0, b'')
        self.assertEqual(receive(active), (0xd0, b''))
        self.broker.terminate()
        self.assertEqual(receive(active), (0xe0, b'\x8b\0'))
        self.assertEqual(active.frame()[0], 0x88)
        self.assertEqual(self.broker.wait(timeout=3), 0)

    def test_reject_collisions_and_mistyped_settings_before_listening(self):
        self.stop(self.broker)
        for changes in (dict(MOTEMQ_WS_PORT=self.env['MOTEMQ_STATUS_PORT']),
                        dict(MOTEMQ_WS_PORT=self.env['MOTEMQ_MQTT_PORT']),
                        dict(MOTEMQ_WS_PORT='0'), dict(MOTEMQ_WSS_P0RT='8084'),
                        dict(MOTEMQ_WS_ORIGINS='*'), dict(MOTEMQ_WS_ORIGINS='https://example.org/path')):
            with self.subTest(changes=changes):
                result = subprocess.run([BIN / 'motemq-broker'], env={**self.env, **changes},
                                        capture_output=True, timeout=3)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn(b'listening on', result.stdout)

    def test_explicit_wss_without_tls_fails_on_startup(self):
        self.stop(self.broker)
        self.env['MOTEMQ_WSS_PORT'] = str(ports()[0])
        invalid = self.start('motemq-broker')
        self.assertNotEqual(invalid.wait(timeout=2), 0)


class SecureWebSockets(TlsFixture):
    def setUp(self):
        super().setUp()
        self.tcp_port, self.ws_port, self.wss_port = map(int, ports())
        self.env.update(MOTEMQ_TCP_PORT=str(self.tcp_port), MOTEMQ_WS_PORT=str(self.ws_port),
                        MOTEMQ_WSS_PORT=str(self.wss_port))

    def wss(self, identity=None):
        return upgrade(self, self.secure(identity, address=(HOST, self.wss_port)))

    def test_four_listeners_share_subscriptions_and_session_ownership(self):
        self.start_tls()
        a = self.login(self.wss(), b'a')
        b = self.login(self.secure(), b'b')
        tcp = socket.create_connection((HOST, self.tcp_port), timeout=3)
        self.addCleanup(tcp.close)
        self.login(tcp, b'tcp')
        raw = socket.create_connection((HOST, self.ws_port), timeout=3)
        self.addCleanup(raw.close)
        ws = self.login(upgrade(self, raw), b'ws')
        for worker in (a, b):
            self.subscribe(worker, b'$share/workers/local/+')
        for source, target in ((tcp, a), (ws, b), (tcp, a), (ws, b)):
            self.publish(source, b'job')
            send(target, 0x40, self.downlink(target, b'job')[0])
        self.login(self.wss(), b'ws', reason=0x85)
        self.assertEqual(self.status()['connections'], 4)
        listeners = self.status()['mqttListeners']
        self.assertCountEqual([(e['transport'], e['port'], e['path'], e['mutualTls']) for e in listeners],
                              [('TCP', self.tcp_port, '', False), ('TLS', self.address[1], '', False),
                               ('WS', self.ws_port, '/mqtt', False), ('WSS', self.wss_port, '/mqtt', False)])

    def test_wss_recovery_over_tls_and_qos_two_completion(self):
        self.start_tls()
        sub = self.login(self.wss(), b'persist')
        self.subscribe(sub, b'local/data', qos=2, granted=2)
        pub = self.login(self.secure(), b'pub')
        send(pub, 0x34, field(b'local/data') + b'\0\7\0job')
        self.assertEqual(receive(pub), (0x50, b'\0\7'))
        send(pub, 0x62, b'\0\7')
        self.assertEqual(receive(pub), (0x70, b'\0\7'))
        kind, packet = receive(sub)
        self.assertEqual(kind, 0x34)
        mid = packet[len(field(b'local/data')):][:2]
        self.restart(True)
        sub = self.login(self.secure(), b'persist', resume=True)
        self.assertEqual(receive(sub), (0x3c, packet))
        send(sub, 0x50, mid)
        self.assertEqual(receive(sub), (0x62, mid))
        self.restart(False)
        sub = self.login(self.wss(), b'persist', resume=True)
        self.assertEqual(receive(sub), (0x62, mid))
        send(sub, 0x70, mid)
        self.assert_no_delivery(sub)

    def test_wss_only_accepts_tls_with_the_expected_server_certificate(self):
        self.start_tls()
        for change in (dict(host='wrong.invalid'), dict(ca='other')):
            with self.assertRaises(ssl.SSLError):
                self.secure(address=(HOST, self.wss_port), **change)
        with socket.create_connection((HOST, self.wss_port), timeout=2) as raw:
            raw.sendall(b'GET /mqtt HTTP/1.1\r\nHost: localhost\r\n\r\n')
            try:
                self.assertNotIn(b'101', raw.recv(1024))
            except ConnectionResetError:
                pass
        self.login(self.wss(), b'secure')
        self.assertEqual(self.status()['connections'], 1)

    def test_mutual_wss_requires_bound_certificate_password_and_acl(self):
        self.start_bound_client()
        for identity in (None, 'untrusted'):
            with self.subTest(identity=identity), self.assertRaises((ssl.SSLError, OSError, EOFError)):
                self.wss(identity)
        self.login(self.wss('writer'), b'unbound', reason=0x87)
        self.login(self.wss('reader'), b'wrong', password=b'incorrect', reason=0x86)
        raw = socket.create_connection((HOST, self.ws_port), timeout=3)
        self.addCleanup(raw.close)
        self.login(upgrade(self, raw), b'plain', reason=0x87)
        sub = self.login(self.wss('reader'), b'authorized')
        self.subscribe(sub, b'private/data', granted=0x87)
        self.publish(sub, b'forbidden', topic=b'private/data', reason=0x87)
        self.subscribe(sub, b'local/data')
        self.publish(self.login(self.secure('reader'), b'source'), b'authorized')
        send(sub, 0x40, self.downlink(sub, b'authorized')[0])
        self.ctl('ban', 'authorized')
        self.assertEqual(receive(sub), (0xe0, b'\x87\0'))
        self.assertEqual(sub.recv(1), b'')
        listeners = self.status()['mqttListeners']
        self.assertTrue(next(e for e in listeners if e['transport'] == 'WSS')['mutualTls'])
