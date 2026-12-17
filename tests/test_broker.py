"""MQTT 5 wire checks. No client SDK, external network or shared services."""
from contextlib import ExitStack
import http.client
import json
import os
from pathlib import Path
import secrets
import socket
import struct
import subprocess
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")) / "debug"
HOST = "127.0.0.1"


def ports():
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(3)]
        for sock in sockets:
            sock.bind((HOST, 0))
        return [str(sock.getsockname()[1]) for sock in sockets]


def field(value):
    return struct.pack("!H", len(value)) + value


def read_exact(socket_, size):
    data = b""
    while len(data) < size:
        chunk = socket_.recv(size - len(data))
        if not chunk:
            raise EOFError("unexpected EOF")
        data += chunk
    return data


def send(sock, kind, body):
    assert len(body) < 128
    sock.sendall(bytes([kind, len(body)]) + body)


def receive(sock):
    kind, size = read_exact(sock, 2)
    assert size < 128
    return kind, read_exact(sock, size)


class BrokerFixture(unittest.TestCase):
    def start(self, name, *args):
        proc = subprocess.Popen([BIN / name, *args], env=self.env, cwd=ROOT)
        self.addCleanup(self.stop, proc)
        return proc

    @staticmethod
    def stop(proc):
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    def configure(self):
        self.password = secrets.token_hex(16)
        mqtt, status, api = ports()
        data_dir = tempfile.TemporaryDirectory(prefix='motemq-test-')
        self.addCleanup(data_dir.cleanup)
        self.env = dict(PATH=os.environ["PATH"], HOME=os.environ["HOME"],
                        MOTEMQ_DATA_DIR=data_dir.name, MOTEMQ_MQTT_PORT=mqtt, MOTEMQ_STATUS_PORT=status,
                        MOTEMQ_API_PORT=api, MOTEMQ_MQTT_PASSWORD=self.password,
                        MOTEMQ_STATUS_TOKEN=secrets.token_hex(32),
                        MOTEMQ_ADMIN_PASSWORD=secrets.token_hex(16))
        self.address = (HOST, int(mqtt))

    def setUp(self):
        self.configure()
        self.broker = self.start("motemq-broker")
        self.wait_for(self.broker, self.address)

    def wait_for(self, proc, address):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            self.assertIsNone(proc.poll(), "child process exited during startup")
            try:
                with socket.create_connection(address, timeout=1):
                    return
            except OSError:
                time.sleep(0.04)
        self.fail("listener unavailable")

    def connect(self, client, password=None, properties=b'', *, clean=True, present=False, reason=0):
        sock = socket.create_connection(self.address, timeout=3)
        self.addCleanup(sock.close)
        send(sock, 0x10, field(b"MQTT") + bytes([5, 0xC2 if clean else 0xC0, 0, 30, len(properties)]) + properties
             + field(client) + field(b"local") + field((password or self.password).encode()))
        kind, ack = receive(sock)
        self.assertEqual(kind, 0x20)
        self.assertEqual(ack[:2], bytes([int(present), 0x86 if password else reason]))
        if not password and not reason:
            self.assertNotIn(b"\x24", ack[3:])  # No Maximum QoS property means QoS 2
            self.assertIn(b"\x21\x00\x20", ack[3:])
            self.assertIn(bytes([0x2a, 1]), ack[3:])  # Shared Subscription Available
            self.assertIn(bytes([0x28, 1]), ack[3:])  # Wildcard Subscription Available
            self.assertIn(bytes([0x25, 1]), ack[3:])  # Retain Available
        return sock

    def start_admin(self):
        proc = self.start('motemq-server', 'serve')
        self.wait_for(proc, (HOST, int(self.env['MOTEMQ_API_PORT'])))
        return proc

    def ctl(self, *args, password=None, reject=False):
        proc = subprocess.run([BIN / 'motemqctl', 'auth', *args], env=self.env,
                              input=(password or b'') + b'\n', capture_output=True, timeout=10)
        if password:
            self.assertNotIn(password, proc.stdout + proc.stderr)
        if reject:
            self.assertNotEqual(proc.returncode, 0)
            return
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout)

    def status(self, **override):
        result = subprocess.run([BIN / 'motemqctl', 'status'], capture_output=True,
                                env={**self.env, **override}, timeout=4)
        if override:
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(result.stdout)
        else:
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)

    def subscribe(self, client, topic, qos=1, granted=1):
        send(client, 0x82, b'\x00\x07\x00' + field(topic) + bytes([qos]))
        self.assertEqual(receive(client), (0x90, bytes([0, 7, 0, granted])))


class Broker(BrokerFixture):
    def test_credentials_and_keepalive(self):
        denied = self.connect(b"rejected", "wrong")
        self.assertEqual(denied.recv(1), b"")
        client = self.connect(b"valid")
        send(client, 0xC0, b"")
        self.assertEqual(receive(client), (0xD0, b""))

    def test_live_delivery_and_scope(self):
        subscriber = self.connect(b'subscriber')
        publisher = self.connect(b'publisher')
        topic = b'local/sensor '
        self.subscribe(subscriber, b'private/sensor', granted=0x87)
        self.subscribe(subscriber, topic)
        send(publisher, 0x32, field(b'private/sensor') + b'\0\1\0secret')
        self.assertEqual(receive(publisher), (0x40, b'\0\1\x87\0'))
        for payload in [b' ', b'', b'\xff\0']:
            message = field(topic) + b'\0' + payload
            send(publisher, 0x30, message)
            self.assertEqual(receive(subscriber), (0x30, message))
        send(publisher, 0x32, field(topic) + b'\0\x19\0hello')
        self.assertEqual(receive(publisher), (0x40, b'\0\x19'))
        kind, body = receive(subscriber)
        self.assertEqual(kind, 0x32)
        packet_id = body[len(field(topic)):][:2]
        self.assertNotEqual(packet_id, b'\0\0')
        self.assertEqual(body, field(topic) + packet_id + b'\0hello')
        send(subscriber, 0x40, packet_id)
        send(subscriber, 0xA2, b'\0\x08\0' + field(topic))
        self.assertEqual(receive(subscriber), (0xB0, b'\0\x08\0\0'))
        snapshot = self.status()
        self.assertEqual((snapshot['connections'], snapshot['subscriptions']), (2, 0))
        self.assertEqual((snapshot['published'], snapshot['delivered']), ('4', '4'))
        self.status(MOTEMQ_STATUS_TOKEN=secrets.token_hex(32))

    def test_qos1_receive_window(self):
        sub = self.connect(b'one', properties=b'\x21\0\1')
        pub = self.connect(b'two')
        topic = b'local/q'
        self.subscribe(sub, topic)
        for index in (1, 2):
            send(pub, 0x32, field(topic) + bytes([0, index, 0, index]))
            self.assertEqual(receive(pub), (0x40, bytes([0, index])))
        kind, first = receive(sub)
        self.assertEqual((kind, first[-1]), (0x32, 1))
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))
        send(sub, 0x40, first[len(field(topic)):][:2])
        self.assertEqual(receive(sub)[1][-1], 2)

    def test_malformed_and_duplicate_clients(self):
        client = self.connect(b'unique')
        second = socket.create_connection(self.address, timeout=3)
        with second:
            send(second, 0x10, field(b'MQTT') + b'\x05\xc2\0\x1e\0'
                 + field(b'unique') + field(b'local') + field(self.password.encode()))
            self.assertNotEqual(receive(second)[1][1], 0)
        client.sendall(b'\x30\x80\x80\x80\x80')
        self.assertIn(client.recv(1), (b'', b'\xe0'))

    def request(self, path, expected, cookie='', data=None, binary=False, extra=None):
        connection = http.client.HTTPConnection(HOST, int(self.env['MOTEMQ_API_PORT']), timeout=4)
        try:
            headers = {'Cookie': cookie, 'Content-Type': 'application/x-protobuf' if binary
                       else 'application/json', 'X-MoteMQ-Console': '1'}
            headers.update(extra or {})
            connection.request('GET' if data is None else 'POST', path, data, headers)
            response = connection.getresponse()
            body = response.read()
            self.assertEqual(response.status, expected, body[:150])
            return response, body
        finally:
            connection.close()

    def login(self):
        path = '/api/admin/v1/AuthService/Login'
        self.request(path, 401, data=json.dumps(dict(username='admin', password=self.password)))
        response, _ = self.request(path, 200, data=json.dumps(
            dict(username='admin', password=self.env['MOTEMQ_ADMIN_PASSWORD'])))
        cookie = response.getheader('Set-Cookie')
        self.assertIn('HttpOnly', cookie)
        return cookie.split(';')[0]

    def test_separate_process_lifetimes_and_both_transports(self):
        client = self.connect(b'live')
        admin = self.start_admin()
        rpc = '/admin/v1/MonitorService/GetOverview'
        api, pb = '/api' + rpc, '/pb' + rpc
        self.request(api, 401)
        self.request(pb, 401)
        self.request('/api/unknown', 404)
        self.request('/pb/unknown', 404)
        cookie = self.login()
        headers, body = self.request(api, 200, cookie)
        self.assertEqual(headers.getheader('Cache-Control'), 'no-store')
        self.assertEqual(json.loads(body)['data']['connections'], 1)
        headers, body = self.request(pb, 200, cookie)
        self.assertIn('application/x-protobuf', headers.getheader('Content-Type'))
        self.assertIn(b'\x18\x01', body)
        self.request('/api/admin/v1/AuthService/Logout', 200, cookie, b'{}')
        self.request(api, 401, cookie)
        cookie = self.login()
        self.stop(admin)
        send(client, 0xC0, b'')
        self.assertEqual(receive(client), (0xd0, b''))
        self.start_admin()
        self.request(api, 401, cookie)
        cookie = self.login()
        self.stop(self.broker)
        self.request('/health', 200)
        self.request(api, 503, cookie)
        self.request(pb, 503, cookie)
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)
        self.assertEqual(json.loads(self.request(api, 200, cookie)[1])['data']['connections'], 0)

    def test_cross_protocol_sessions_and_login_limit(self):
        self.start_admin()
        login = '/pb/admin/v1/AuthService/Login'
        json_session = '/api/admin/v1/AuthService/GetSession'
        password = self.env['MOTEMQ_ADMIN_PASSWORD'].encode()
        body = b'\x0a\x05admin\x12' + bytes([len(password)]) + password
        self.request(login, 403, data=body, binary=True, extra={'Origin': 'https://example.invalid'})
        self.request(login, 400, data=body, binary=False)
        self.request(login, 403, data=body, binary=True, extra={'X-MoteMQ-Console': ''})
        response, view = self.request(login, 200, data=body, binary=True)
        self.assertIn(b'monitor:read', view)
        cookie = response.getheader('Set-Cookie').split(';')[0]
        self.assertEqual(json.loads(self.request(json_session, 200, cookie)[1])['data'],
                         {'username': 'admin', 'permissions': ['monitor:read']})
        self.request('/pb/admin/v1/AuthService/Logout', 200, cookie, b'', binary=True)
        self.request(json_session, 401, cookie)
        for _ in range(8):
            self.request(login, 401, data=b'\x0a\x05admin', binary=True)
        self.request('/api/admin/v1/AuthService/Login', 429, data=b'{}')

    def test_partial_input_survives_outbound_traffic(self):
        sub = self.connect(b'slow-writer')
        pub = self.connect(b'sender')
        self.subscribe(sub, b'local/data', qos=0, granted=0)
        sub.sendall(b'\xc0')
        message = field(b'local/data') + b'\0hello'
        send(pub, 0x30, message)
        self.assertEqual(receive(sub), (0x30, message))
        sub.sendall(b'\0')
        self.assertEqual(receive(sub), (0xd0, b''))
        self.subscribe(sub, b'local/#', granted=1)
        self.subscribe(sub, b'$share/group/local/data', granted=1)

    def test_unsupported_features_and_keep_alive_timeout(self):
        client = self.connect(b'invalid-qos')
        send(client, 0x36, field(b'local/x') + b'\0\1\0unsupported')
        self.assertEqual(receive(client), (0xe0, b'\x81\0'))
        with socket.create_connection(self.address, timeout=4) as idle:
            send(idle, 0x10, field(b'MQTT') + b'\x05\xc2\0\1\0' + field(b'idle')
                 + field(b'local') + field(self.password.encode()))
            self.assertEqual(receive(idle)[1][:2], b'\0\0')
            self.assertEqual(receive(idle), (0xe0, b'\x8d\0'))

    def test_missing_credentials_fail_closed(self):
        for name, args, key in [('motemq-server', ['serve'], 'MOTEMQ_ADMIN_PASSWORD'),
                                ('motemq-broker', [], 'MOTEMQ_MQTT_PASSWORD'),
                                ('motemqctl', ['status'], 'MOTEMQ_STATUS_TOKEN')]:
            env = self.env.copy()
            env.pop(key)
            result = subprocess.run([BIN / name, *args], env=env, cwd=ROOT,
                                    capture_output=True, timeout=3)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(key.encode(), result.stderr)
