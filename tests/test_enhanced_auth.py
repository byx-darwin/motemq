"""Independent MQTT 5 SCRAM client driving a real broker with managed accounts."""
from base64 import b64decode, b64encode
import hashlib
import hmac
import os
import secrets
import socket
import time
import unittest

from test_broker import HOST, ports, field, read_exact, receive, send
from test_sessions import SessionFixture, expiry
from test_tls import TlsFixture
from test_websocket import upgrade


METHOD = b'\x15' + field(b'SCRAM-SHA-256')
FIRST = b'n,,n=station,r=9Z/cQ+8bOxS1Ux9LXnn6y0MB'


def size(n):
    return bytes([n]) if n < 128 else bytes([128 | (n & 127)]) + size(n >> 7)


def transmit(sock, kind, body):
    sock.sendall(bytes([kind]) + size(len(body)) + body)


def packet(sock):
    kind = read_exact(sock, 1)[0]
    length = 0
    for shift in range(0, 28, 7):
        n = read_exact(sock, 1)[0]
        length |= (n & 127) << shift
        if n < 128:
            return kind, read_exact(sock, length)
    raise ValueError('invalid MQTT Remaining Length')


def data(value):
    return b'\x16' + field(value)


def auth(sock, reason, message, method=METHOD, extra=b''):
    props = method + data(message) + extra
    transmit(sock, 0xf0, bytes([reason]) + size(len(props)) + props)


def begin(sock, client=b'client', first=FIRST, extra=b'', method=METHOD, flags=2, tail=b''):
    props = method + (data(first) if first is not None else b'') + extra
    transmit(sock, 0x10, field(b'MQTT') + bytes([5, flags, 0, 30]) + size(len(props))
             + props + field(client) + tail)


def answer(test, sock, password, first=FIRST):
    kind, body = packet(sock)
    test.assertEqual((kind, body[:1]), (0xf0, b'\x18'))
    start = 2
    while body[start - 1] & 128:
        start += 1
    props = body[start:]
    test.assertEqual(body[1:], size(len(props)) + props)
    server = props[len(METHOD)+3:]
    test.assertEqual(props, METHOD + data(server))
    nonce, salt, count = server.split(b',')
    test.assertTrue(nonce.startswith(first.split(b',')[3]))
    test.assertTrue(salt.startswith(b's=') and count.startswith(b'i='))
    test.assertEqual(int(count[2:]), 600_000)
    salted = hashlib.pbkdf2_hmac('sha256', password, b64decode(salt[2:], validate=True), int(count[2:]))
    key = hmac.digest(salted, b'Client Key', 'sha256')
    final = b'c=' + b64encode(first[:3]) + b',' + nonce
    message = b','.join((first[3:], server, final))
    signature = hmac.digest(hashlib.sha256(key).digest(), message, 'sha256')
    proof = bytes(a ^ b for a, b in zip(key, signature))
    server_key = hmac.digest(salted, b'Server Key', 'sha256')
    expected = b'v=' + b64encode(hmac.digest(server_key, message, 'sha256'))
    return final + b',p=' + b64encode(proof), expected


def login_scram(test, sock, secret, first=FIRST, present=False, **kwargs):
    begin(sock, first=first, **kwargs)
    proof, expected = answer(test, sock, secret, first)
    auth(sock, 0x18, proof)
    kind, ack = packet(sock)
    test.assertEqual((kind, ack[:2]), (0x20, bytes([int(present), 0])))
    test.assertIn(METHOD + data(expected), ack)
    return ack


@unittest.skipUnless(os.name == 'posix', 'local account provisioning uses Unix sockets')
class EnhancedAuth(SessionFixture):
    def test_explicit_enrollment_survives_restart_without_password_fallback(self):
        secret = secrets.token_hex(16).encode()
        self.ctl('add', 'station', password=secret)
        self.ctl('passwd', 'station', '--scram', password=secret)
        self.ctl('add', 'second', '--scram', password=secret)
        self.ctl('passwd', 'station', password=secret, reject=True)
        self.ctl('add', 'bad', '--scram', password=b'tiny', reject=True)
        self.ctl('add', 'invalid', '--scram', password=secret + b'\xff', reject=True)
        self.restart(True)
        view = self.ctl('list')
        for name in ('station', 'second'):
            self.assertEqual(view['users'][name]['authentication_method'], 'SCRAM-SHA-256')
        for key in ('salt', 'digest', 'stored_key', 'server_key'):
            self.assertNotIn(key, str(view))
        sock = socket.create_connection(self.address, timeout=3)
        self.addCleanup(sock.close)
        send(sock, 0x10, field(b'MQTT') + b'\5\xc2\0\x1e\0' + field(b'a')
             + field(b'station') + field(secret))
        self.assertEqual(receive(sock), (0x20, b'\0\x86\0'))

    def enroll(self, name='station'):
        secret = secrets.token_hex(16).encode()
        self.ctl('add', name, '--scram', password=secret)
        return secret

    def raw(self):
        sock = socket.create_connection(self.address, timeout=5)
        self.addCleanup(sock.close)
        return sock

    def test_authenticated_delivery_and_crash_resume(self):
        secret = self.enroll()
        self.ctl('acl', 'station', 'allow:sub:local/data')
        sub = self.raw()
        login_scram(self, sub, secret, extra=expiry(600))
        self.publish(sub, b'denied', reason=0x87)
        self.subscribe(sub, b'local/data')
        self.disconnect(sub)
        self.publish(self.connect(b'source'), b'persisted')
        self.restart(True)
        bad = self.raw()
        begin(bad)
        wrong, _ = answer(self, bad, b'incorrect')
        auth(bad, 0x18, wrong)
        self.assertEqual(packet(bad), (0x20, b'\0\x87\0'))
        self.assertEqual(bad.recv(1), b'')
        restored = self.raw()
        login_scram(self, restored, secret, present=True, flags=0, extra=expiry(600))
        mid, _ = self.downlink(restored, b'persisted')
        send(restored, 0x40, mid)
        self.assert_no_delivery(restored)

    def test_reauthenticate_preserves_inflight_and_interleaves_traffic(self):
        secret = self.enroll()
        self.ctl('acl', 'station', 'allow:sub:local/data')
        sub = self.raw()
        login_scram(self, sub, secret, extra=b'\x21\0\1')
        self.subscribe(sub, b'local/data')
        pub = self.connect(b'publisher')
        self.publish(pub, b'before')
        mid, _ = self.downlink(sub, b'before')
        previous = None
        for _ in range(2):
            auth(sub, 0x19, FIRST)
            proof, expected = answer(self, sub, secret)
            self.assertNotEqual(proof, previous)
            previous = proof
            send(sub, 0xc0, b'')
            self.assertEqual(receive(sub), (0xd0, b''))
            self.publish(pub, b'pending')
            send(sub, 0x40, mid)
            mid, _ = self.downlink(sub, b'pending')
            auth(sub, 0x18, proof, extra=b'\x1f\0\2ok\x26\0\1k\0\1v')
            props = METHOD + data(expected)
            self.assertEqual(packet(sub), (0xf0, b'\0' + size(len(props)) + props))
        send(sub, 0x40, mid)
        self.assert_no_delivery(sub)
        auth(sub, 0x19, FIRST)
        answer(self, sub, secret)
        auth(sub, 0x18, previous)
        self.assertEqual(packet(sub), (0xe0, b'\x87\0'))
        self.assertEqual(sub.recv(1), b'')

    def test_connect_rejects_malformed_or_ambiguous_authentication(self):
        for kwargs, reason in [
            (dict(method=b'\x15' + field(b'unsupported')), 0x8c),
            (dict(method=b''), 0x82),
            (dict(extra=METHOD), 0x82),
            (dict(extra=data(b'second')), 0x82),
            (dict(method=b'\x15\0\1\xff'), 0x81),
            (dict(flags=0xc2, tail=field(b'local') + field(self.password.encode())), 0x82),
            (dict(first=None), 0x87),
            (dict(first=b'n,,n=station,r='), 0x87),
            (dict(first=b'n,,m=unknown,n=station,r=abc'), 0x87),
            (dict(first=b'n,a=admin,n=station,r=abc'), 0x87),
            (dict(first=b'p=tls-unique,,n=station,r=abc'), 0x87),
        ]:
            with self.subTest(kwargs=list(kwargs), reason=reason):
                sock = self.raw()
                begin(sock, **kwargs)
                self.assertEqual(packet(sock), (0x20, bytes([0, reason, 0])))
                self.assertEqual(sock.recv(1), b'')
        sock = self.connect(b'plain')
        auth(sock, 0x19, FIRST)
        self.assertEqual(packet(sock), (0xe0, b'\x82\0'))

    def test_pre_auth_packets_cannot_publish_or_arm_will(self):
        self.enroll()
        self.ctl('acl', 'station', 'allow:pub:local/#')
        listener = self.connect(b'listener')
        self.subscribe(listener, b'local/#')
        for kind, body, reason in [
            (0x30, field(b'local/data') + b'\0payload', 0x82),
            (0xc0, b'', 0x82),
            (0xf0, b'', 0x82),
            (0xf1, b'\x18\0', 0x81),
            (0xf0, b'\x18\0', 0x82),
            (0xf0, b'\x19\0', 0x82),
            (0xf0, b'\x18\4\x15\0\1X', 0x82),
            (0xf0, b'\x18\3\x13\0\1', 0x81),
            (0xf0, b'\x18\3\x16\0\1', 0x81),
            (0xf0, b'\x18\6\x15\0\0\x15\0\0', 0x82),
        ]:
            with self.subTest(kind=kind, body=body):
                sock = self.raw()
                begin(sock, flags=0x0e, tail=b'\0' + field(b'local/will') + field(b'will'))
                self.assertEqual(packet(sock)[0], 0xf0)
                transmit(sock, kind, body)
                self.assertEqual(packet(sock), (0x20, bytes([0, reason, 0])))
                self.assertEqual(sock.recv(1), b'')
        sock = self.raw()
        begin(sock)
        self.assertEqual(packet(sock)[0], 0xf0)
        self.disconnect(sock)
        self.assert_no_delivery(listener)

    def test_password_rotation_ban_and_revocation_during_exchanges(self):
        secret = self.enroll()
        next_secret = secrets.token_hex(16).encode()
        pending = self.raw()
        begin(pending)
        proof, _ = answer(self, pending, secret)
        self.ctl('passwd', 'station', '--scram', password=next_secret)
        auth(pending, 0x18, proof)
        self.assertEqual(packet(pending), (0x20, b'\0\x87\0'))
        pending = self.raw()
        begin(pending)
        proof, _ = answer(self, pending, next_secret)
        self.ctl('ban', 'client')
        auth(pending, 0x18, proof)
        self.assertEqual(packet(pending), (0x20, b'\0\x8a\0'))
        self.ctl('unban', 'client')
        live = self.raw()
        login_scram(self, live, next_secret)
        auth(live, 0x19, FIRST)
        self.assertEqual(packet(live)[0], 0xf0)
        self.ctl('disable', 'station')
        self.assertEqual(packet(live), (0xe0, b'\x87\0'))

    def test_reauthentication_cannot_change_user_method_or_overlap(self):
        secret = self.enroll()
        self.enroll('station2')
        for reason, method, first, pending, code in [
            (0x19, METHOD, FIRST.replace(b'station', b'station2'), False, 0x87),
            (0x19, b'\x15\0\1X', FIRST, False, 0x82),
            (0x18, METHOD, FIRST, False, 0x82),
            (0x19, METHOD, FIRST, True, 0x82),
            (0x18, METHOD, b'garbage', True, 0x87),
            (0x18, b'\x15\0\1X', FIRST, True, 0x82),
            (0, METHOD, b'', False, 0x82),
        ]:
            with self.subTest(reason=reason, method=method, first=first):
                sock = self.raw()
                login_scram(self, sock, secret, client=secrets.token_hex(5).encode())
                if pending:
                    auth(sock, 0x19, FIRST)
                    self.assertEqual(packet(sock)[0], 0xf0)
                auth(sock, reason, first, method)
                self.assertEqual(packet(sock), (0xe0, bytes([code, 0])))
                self.assertEqual(sock.recv(1), b'')

    def test_escaped_name_property_lengths_and_assigned_id(self):
        name = '工位,=3D'
        secret = self.enroll(name)
        first = 'y,,n=工位=2C=3D3D,r='.encode() + b'Z' * 200 + b',x=other'
        bad = self.raw()
        begin(bad, first=first, flags=0x82, tail=field(b'local'))
        self.assertEqual(packet(bad), (0x20, b'\0\x87\0'))
        sock = self.raw()
        ack = login_scram(self, sock, secret, client=b'', first=first,
                          flags=0x82, tail=field(name.encode()))
        self.assertIn(b'\x12\0\x17', ack)
        self.disconnect(sock)

    def test_limits_apply_to_challenge_connack_and_reauth(self):
        secret = self.enroll()
        limit = b'\x27\0\0\0\x6a'
        tiny = self.raw()
        begin(tiny, extra=limit)
        self.assertEqual(packet(tiny), (0x20, b'\0\x95\0'))
        short = b'n,,n=station,r=z'
        pending = self.raw()
        begin(pending, client=b'', first=short, extra=limit)
        proof, _ = answer(self, pending, secret, short)
        auth(pending, 0x18, proof)
        self.assertEqual(packet(pending), (0x20, b'\0\x95\0'))
        sock = self.raw()
        login_scram(self, sock, secret, first=short, extra=limit)
        auth(sock, 0x19, FIRST)
        self.assertEqual(packet(sock), (0xe0, b'\x95\0'))

    def test_incomplete_auth_times_out_even_with_ping(self):
        secret = self.enroll()
        active = self.raw()
        login_scram(self, active, secret)
        pending = self.raw()
        begin(pending)
        self.assertEqual(packet(pending)[0], 0xf0)
        auth(active, 0x19, FIRST)
        self.assertEqual(packet(active)[0], 0xf0)
        time.sleep(2)
        send(active, 0xc0, b'')
        self.assertEqual(receive(active), (0xd0, b''))
        active.settimeout(4.5)
        self.assertEqual(packet(active), (0xe0, b'\x87\0'))
        self.assertEqual(pending.recv(1), b'')


@unittest.skipUnless(os.name == 'posix', 'local account provisioning uses Unix sockets')
class SecureEnhancedAuth(TlsFixture):
    def test_certificate_binding_tls_ws_wss_and_restart(self):
        tcp, ws, wss = ports()
        self.env.update(MOTEMQ_TCP_PORT=tcp, MOTEMQ_WS_PORT=ws, MOTEMQ_WSS_PORT=wss)
        self.start_tls(mutual=True)
        secret = secrets.token_hex(16).encode()
        self.ctl('add', 'station', '--scram', password=secret)
        raw = socket.create_connection((HOST, int(ws)), timeout=4)
        self.addCleanup(raw.close)
        sock = upgrade(self, raw)
        login_scram(self, sock, secret)
        self.ctl('bind-cert', 'station', self.pki / 'reader.crt')
        self.assertEqual(packet(sock), (0xe0, b'\x87\0'))
        self.restart(True)
        for sock in (self.secure('writer'), socket.create_connection((HOST, int(tcp)), timeout=4)):
            self.addCleanup(sock.close)
            begin(sock)
            self.assertEqual(packet(sock), (0x20, b'\0\x87\0'))
        tls = self.secure('reader')
        login_scram(self, tls, secret)
        client = upgrade(self, self.secure('reader', address=(HOST, int(wss))))
        login_scram(self, client, secret, client=b'web')
        auth(client, 0x19, FIRST)
        proof, expected = answer(self, client, secret)
        auth(client, 0x18, proof)
        props = METHOD + data(expected)
        self.assertEqual(packet(client), (0xf0, b'\0' + size(len(props)) + props))
        view = self.ctl('list')
        pin, = view['users']['station']['certificates']
        self.ctl('unbind-cert', 'station', pin)
        for sock in (client, tls):
            self.assertEqual(packet(sock), (0xe0, b'\x87\0'))
