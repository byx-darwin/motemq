"""Exercise TLS at the MQTT TCP boundary using short-lived, isolated certificates."""
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import unittest

from test_broker import BIN, ROOT, field, ports, receive, send
from test_sessions import SessionFixture, expiry, publish_frame


def certificates(directory):
    """Issue a test CA, broker and client certificates. Never use existing keys."""
    def run(*args):
        result = subprocess.run(['openssl', *args], cwd=directory, capture_output=True, timeout=10)
        if result.returncode:
            raise RuntimeError(result.stderr.decode())

    def keypair(name):
        run('ecparam', '-name', 'prime256v1', '-genkey', '-noout', '-out', name + '.key')
        (directory / (name + '.key')).chmod(0o600)

    for ca in ('root', 'other'):
        keypair(ca)
        (directory / 'root.cnf').write_text(
            '[req]\ndistinguished_name=dn\n[dn]\n[ca]\nbasicConstraints=critical,CA:TRUE\n'
            'keyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\n')
        run('req', '-new', '-x509', '-key', ca + '.key', '-sha256', '-days', '2',
            '-subj', '/CN=' + ca, '-config', 'root.cnf', '-extensions', 'ca', '-out', ca + '.crt')
    for index, name in enumerate(('broker', 'reader', 'writer', 'renewed', 'untrusted'), 1):
        ca = 'other' if name == 'untrusted' else 'root'
        keypair(name)
        run('req', '-new', '-key', name + '.key', '-subj', '/CN=' + name,
            '-config', 'root.cnf', '-out', 'request.csr')
        usage = ('extendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n'
                 if name == 'broker' else 'extendedKeyUsage=clientAuth\n')
        (directory / 'leaf.cnf').write_text(
            'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n'
            'subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid\n' + usage)
        run('x509', '-req', '-in', 'request.csr', '-sha256', '-days', '1', '-set_serial', str(index),
            '-CA', ca + '.crt', '-CAkey', ca + '.key', '-extfile', 'leaf.cnf', '-out', name + '.crt')


class TlsFixture(SessionFixture):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory(prefix='motemq-pki-')
        cls.addClassCleanup(folder.cleanup)
        cls.pki = Path(folder.name)
        certificates(cls.pki)

    def setUp(self):
        self.configure()
        self.env.update(MOTEMQ_TLS_MODE='server', MOTEMQ_TLS_CERT=str(self.pki / 'broker.crt'),
                        MOTEMQ_TLS_KEY=str(self.pki / 'broker.key'))

    def start_tls(self, mutual=False):
        if mutual:
            self.env.update(MOTEMQ_TLS_MODE='mutual', MOTEMQ_TLS_CLIENT_CA=str(self.pki / 'root.crt'))
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)

    def secure(self, identity=None, ca='root', host='localhost', version=None, address=None):
        ctx = ssl.create_default_context(cafile=str(self.pki / (ca + '.crt')))
        if version is not None:
            ctx.minimum_version = ctx.maximum_version = version
        if identity:
            ctx.load_cert_chain(str(self.pki / (identity + '.crt')), str(self.pki / (identity + '.key')))
        raw = socket.create_connection(address or self.address, timeout=3)
        self.addCleanup(raw.close)
        tls = ctx.wrap_socket(raw, server_hostname=host)
        self.addCleanup(tls.close)
        return tls

    def login(self, sock, client, username='local', password=None, resume=False, reason=0):
        flags = 0xc0 if resume else 0xc2
        send(sock, 0x10, field(b'MQTT') + bytes([5, flags, 0, 30, 5]) + expiry(600)
             + field(client) + field(username.encode()) + field(password or self.password.encode()))
        kind, body = receive(sock)
        self.assertEqual((kind, body[:2]), (0x20, bytes([int(resume and not reason), reason])))
        return sock

    def start_bound_client(self):
        self.start_tls(mutual=True)
        self.ctl('bind-cert', 'local', self.pki / 'reader.crt')


class Tls(TlsFixture):
    def test_pipelined_large_publishes_share_tls_writes_and_preserve_ack_order(self):
        from mqtt_load import frame

        self.start_tls()
        pub = self.login(self.secure(), b'producer')
        ids = [bytes([1, n]) for n in range(16, 0, -1)]
        packets = [frame(0x32, field(b'local/data') + mid + b'\0' + bytes(512)) for mid in ids]
        pub.sendall(b''.join(packets))
        expected = b''.join(b'\x40\2' + mid for mid in ids)
        replies = bytearray()
        largest = 0
        while len(replies) < len(expected):
            # SSLSocket.recv reads at most one TLS application record.
            chunk = pub.recv(1024)
            self.assertTrue(chunk)
            largest = max(largest, len(chunk))
            replies.extend(chunk)
        self.assertEqual(replies, expected)
        self.assertGreater(largest, 4)
        send(pub, 0xc0, b'')
        self.assertEqual(receive(pub), (0xd0, b''))

    def test_persistent_publisher_grows_read_buffer_after_consuming_a_prefix(self):
        self.start_tls()
        sub = self.login(self.secure(), b'consumer')
        pub = self.login(self.secure(), b'producer')
        self.subscribe(sub, b'local/data')
        before = int(self.status()['mqttStorage']['commits'])
        for batch in range(32):
            # Eight 21-byte frames cross the initial 128-byte read boundary.
            # The last buffered packet is consumed by the prefix parser.
            bodies = [bytes([batch, n, 0, 0]) for n in range(8)]
            pub.sendall(b''.join(publish_frame(n, body) for n, body in enumerate(bodies, 1)))
            for n in range(1, 9):
                self.assertEqual(receive(pub), (0x40, bytes([0, n])))
            ids = [self.downlink(sub, body)[0] for body in bodies]
            sub.sendall(b''.join(b'\x40\2' + mid for mid in (ids[::2] if batch == 31 else ids)))
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], 4)
        self.assertLessEqual(int(stats['commits']) - before, 32 * 2)
        self.restart(True)
        sub = self.login(self.secure(), b'consumer', resume=True)
        for body, mid in zip(bodies[1::2], ids[1::2]):
            self.assertEqual(self.downlink(sub, body, dup=True)[0], mid)
            send(sub, 0x40, mid)
        self.assert_no_delivery(sub)

    @unittest.skipUnless(os.name == 'posix', 'local development launcher')
    def test_launcher_forwards_tls_and_rejects_typos(self):
        # Keep generated development secrets and storage out of the user's directory.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'scripts').mkdir()
            script = shutil.copy(ROOT / 'scripts' / 'dev.py', root / 'scripts')
            (root / 'debug').symlink_to(BIN.resolve(), target_is_directory=True)
            ws, wss, tcp = ports()
            device = ports()[0]
            env = dict(self.env, CARGO_TARGET_DIR=tmp, MOTEMQ_SERVER_KEEP_ALIVE="90", MOTEMQ_LIMIT_PUBLISH_PER_SECOND="99",
                       MOTEMQ_WS_PORT=ws, MOTEMQ_DEVICE_BIND=f"127.0.0.1:{device}",
                       MOTEMQ_WSS_PORT=wss, MOTEMQ_TCP_PORT=tcp)
            args = [sys.executable, script]
            proc = subprocess.Popen([*args, 'broker'], env=env)
            try:
                self.wait_for(proc, self.address)
                info = json.loads(subprocess.check_output([*args, 'status'], env=env, timeout=4))
                self.assertEqual((info['mqttTransport'], info['mqttPort']), ('TLS', self.address[1]))
                self.assertEqual(info['serverKeepAliveSeconds'], 90)
                self.assertEqual(info['mqttLimits']['publishPerSecond'], 99)
                self.assertCountEqual([item['port'] for item in info['mqttListeners']],
                                      [self.address[1], int(ws), int(wss), int(tcp), int(device)])
                self.secure()
            finally:
                self.stop(proc)
            env['MOTEMQ_TLS_CLIENT_CA_FILE'] = str(self.pki / 'root.crt')
            proc = subprocess.Popen([*args, 'broker'], env=env, stderr=subprocess.PIPE)
            try:
                _, error = proc.communicate(timeout=4)
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn(b'unknown TLS setting', error)
            finally:
                self.stop(proc)

    def test_server_tls_validates_identity_and_recovers_qos_one(self):
        self.start_tls()
        sub = self.login(self.secure(), b'tls-sub')
        self.assertEqual(self.status()['mqttTransport'], 'TLS')
        self.subscribe(sub, b'local/data')
        pub = self.login(self.secure(), b'tls-pub')
        self.publish(pub, b'first')
        number, _ = self.downlink(sub, b'first')
        self.disconnect(sub)
        self.publish(pub, b'second')
        self.restart(True)
        resumed = self.login(self.secure(), b'tls-sub', resume=True)
        self.assertEqual(self.downlink(resumed, b'first', dup=True)[0], number)
        send(resumed, 0x40, number)
        send(resumed, 0x40, self.downlink(resumed, b'second')[0])
        self.assert_no_delivery(resumed)
        self.restart(False)
        self.assert_no_delivery(self.login(self.secure(), b'tls-sub', resume=True))

    def test_tls_rejects_invalid_server_and_plaintext(self):
        self.start_tls()
        for options in ({'host': 'wrong.invalid'}, {'ca': 'other'}):
            with self.subTest(**options), self.assertRaises(ssl.SSLError):
                self.secure(**options)
        with socket.create_connection(self.address, timeout=2) as raw:
            send(raw, 0x10, field(b'MQTT') + b'\x05\xc2\0\x1e\0' + field(b'p')
                 + field(b'local') + field(self.password.encode()))
            try:
                self.assertNotEqual(raw.recv(1), b'\x20')
            except ConnectionResetError:
                pass
        self.login(self.secure(), b'bad-password', password=b'wrong', reason=0x86)
        self.assertEqual(self.status()['connections'], 0)

    def test_incomplete_tls_config_fails_without_plaintext_fallback(self):
        for key, value in [('MOTEMQ_TLS_MODE', None), ('MOTEMQ_TLS_MODE', 'mutual'),
                           ('MOTEMQ_TLS_MODE', 'invalid'), ('MOTEMQ_TLS_KEY', None),
                           ('MOTEMQ_TLS_CERT', str(self.pki / 'root.cnf')),
                           ('MOTEMQ_TLS_KEY', str(self.pki / 'reader.key')),
                           ('MOTEMQ_TLS_CLIENT_CA', str(self.pki / 'root.crt'))]:
            env = self.env.copy()
            if value is None:
                env.pop(key)
            else:
                env[key] = value
            with self.subTest(key=key, value=value):
                result = subprocess.run([BIN / 'motemq-broker'], env=env, timeout=3, capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn(b'listening on', result.stdout)
                self.assertNotIn(b'BEGIN PRIVATE KEY', result.stderr)

    def test_tls_versions_and_idle_handshake_shutdown(self):
        self.start_tls()
        versions = [(ssl.TLSVersion.TLSv1_2, 'TLSv1.2')]
        if ssl.HAS_TLSv1_3:
            versions.append((ssl.TLSVersion.TLSv1_3, 'TLSv1.3'))
        with socket.create_connection(self.address, timeout=2) as stalled:
            stalled.sendall(b'\x16\x03')
            for version, label in versions:
                with self.subTest(version=label):
                    sock = self.login(self.secure(version=version), b'check')
                    self.assertEqual(sock.version(), label)
                    self.disconnect(sock)
            self.broker.terminate()
            self.assertEqual(self.broker.wait(timeout=3), 0)

    def test_mutual_tls_rejects_missing_untrusted_and_unbound_identity(self):
        self.start_tls(mutual=True)
        self.assertEqual(self.status()['mqttTransport'], 'mTLS')
        for identity in (None, 'untrusted', 'broker'):
            with self.subTest(identity=identity):
                try:
                    stream = self.secure(identity)
                    send(stream, 0x10, field(b'MQTT') + b'\x05\xc2\0\x1e\0' + field(b'sink')
                         + field(b'local') + field(self.password.encode()))
                    self.assertEqual(stream.recv(1), b'')
                except (ssl.SSLError, ConnectionResetError, BrokenPipeError):
                    pass
        self.login(self.secure('reader'), b'unbound', reason=0x87)
        self.assertEqual(self.status()['connections'], 0)

    @unittest.skipUnless(os.name == 'posix', 'certificate administration uses Unix sockets')
    def test_mutual_tls_binding_acl_rotation_and_restart(self):
        self.start_tls(mutual=True)
        password = secrets.token_hex(16).encode()
        self.ctl('add', 'reader', password=password)
        self.ctl('acl', 'reader', 'allow:sub:local/data')
        self.ctl('bind-cert', 'reader', self.pki / 'reader.crt')
        self.ctl('bind-cert', 'local', self.pki / 'writer.crt')
        self.ctl('bind-cert', 'local', self.pki / 'reader.crt', reject=True)
        self.ctl('bind-cert', 'reader', self.pki / 'reader.key', reject=True)
        self.login(self.secure('writer'), b'sink', 'reader', password, reason=0x87)
        self.login(self.secure('reader'), b'sink', 'reader', b'wrong', reason=0x86)
        sub = self.login(self.secure('reader'), b'sink', 'reader', password)
        self.subscribe(sub, b'local/data')
        self.publish(sub, b'wrong-way', reason=0x87)
        pub = self.login(self.secure('writer'), b'pub')
        self.publish(pub, b'pending')
        number, _ = self.downlink(sub, b'pending')
        old = self.ctl('list')['users']['reader']['certificates'][0]
        der = ssl.PEM_cert_to_DER_cert((self.pki / 'reader.crt').read_text())
        self.assertEqual(old, hashlib.sha256(der).hexdigest())
        self.ctl('bind-cert', 'reader', self.pki / 'renewed.crt')
        self.assert_no_delivery(sub)
        second = self.login(self.secure('renewed'), b'second', 'reader', password)
        result = self.ctl('unbind-cert', 'reader', old)
        self.assertEqual(result['disconnects_requested'], 1)
        self.assertEqual(receive(sub), (0xe0, b'\x87\0'))
        self.assert_no_delivery(second)
        self.login(self.secure('reader'), b'sink', 'reader', password, resume=True, reason=0x87)
        self.publish(pub, b'queued')
        self.restart(True)
        next_sub = self.login(self.secure('renewed'), b'sink', 'reader', password, resume=True)
        self.assertEqual(self.downlink(next_sub, b'pending', dup=True)[0], number)
        send(next_sub, 0x40, number)
        send(next_sub, 0x40, self.downlink(next_sub, b'queued')[0])
        self.assert_no_delivery(next_sub)
        self.ctl('ban', 'sink')
        self.assertEqual(receive(next_sub), (0xe0, b'\x87\0'))
        self.login(self.secure('renewed'), b'sink', 'reader', password, resume=True, reason=0x8a)

    @unittest.skipUnless(os.name == 'posix', 'certificate administration uses Unix sockets')
    def test_bound_identity_cannot_downgrade_to_password_only(self):
        self.start_tls(mutual=True)
        self.ctl('bind-cert', 'local', self.pki / 'reader.crt')
        self.stop(self.broker)
        self.env.pop('MOTEMQ_TLS_CLIENT_CA')
        self.env['MOTEMQ_TLS_MODE'] = 'server'
        self.start_tls()
        self.login(self.secure(), b'downgrade', reason=0x87)
        fingerprint = self.ctl('list')['users']['local']['certificates'][0]
        self.ctl('unbind-cert', 'local', fingerprint)
        for name in ['MODE', 'CERT', 'KEY']:
            self.env.pop('MOTEMQ_TLS_' + name)
        self.restart(False)
        self.connect(b'plain', reason=0x87)
