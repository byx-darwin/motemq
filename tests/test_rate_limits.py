"""Admission and publication quotas through real MQTT listeners and the status API."""
import socket
import time

from test_broker import HOST, field, ports, receive, send
from test_sessions import SessionFixture, publish_frame
from test_websocket import upgrade


def login(sock, client, user, password, reason=0):
    send(sock, 0x10, field(b'MQTT') + b'\5\xc2\0\x1e\0' +
         field(client) + field(user) + field(password))
    kind, ack = receive(sock)
    if kind != 0x20 or ack[:2] != bytes([0, reason]):
        raise AssertionError((kind, ack, reason))
    return sock


class Limits(SessionFixture):
    def configure(self):
        super().configure()
        self.ws = (HOST, int(ports()[0]))
        self.env['MOTEMQ_WS_PORT'] = str(self.ws[1])
        self.env['MOTEMQ_LIMIT_CONNECTIONS'] = '2'

    def raw(self, address=None):
        sock = socket.create_connection(address or self.address, timeout=4)
        self.addCleanup(sock.close)
        return sock

    def test_concurrent_limit_covers_pending_handshakes_across_listeners(self):
        active = self.connect(b'already-in')
        other = upgrade(self, self.raw(self.ws))
        excess = self.raw()
        excess.settimeout(0.5)
        self.assertEqual(excess.recv(1), b'')
        state = self.status()
        self.assertEqual(state['connections'], 1)
        self.assertEqual(state['mqttLimits']['occupiedConnections'], 2)
        self.assertEqual(state['mqttLimits']['rejectedConnections'], '1')
        send(active, 0xc0, b'')
        self.assertEqual(receive(active), (0xd0, b''))
        other.sendall(b'', opcode=0x88)
        self.assertEqual(other.recv(1), b'')
        self.disconnect(self.connect(b'after-release'))

    def test_connect_rate_fails_before_login_and_refills_without_restarting(self):
        self.env.update(MOTEMQ_LIMIT_CONNECT_PER_SECOND='1', MOTEMQ_LIMIT_CONNECTIONS='8')
        self.restart(False)
        active = self.connect(b'first')
        ws = upgrade(self, self.raw(self.ws))
        login(ws, b'second', b'local', self.password.encode(), reason=0x9f)
        self.assertEqual(self.status()['connections'], 1)
        self.assertEqual(self.status()['mqttLimits']['throttledConnects'], '1')
        self.assert_no_delivery(active)
        time.sleep(1.05)
        self.disconnect(self.connect(b'second'))

    def test_pipelined_publishes_charge_only_allowed_frames_once_each(self):
        self.env['MOTEMQ_LIMIT_PUBLISH_PER_SECOND'] = '3'
        self.restart(False)
        pub = self.connect(b'producer')
        pub.sendall(b''.join(publish_frame(n, b'data', topic=b'private/data' if n == 3
                                           else b'local/data') for n in range(1, 7)))
        for n, reason in enumerate((0, 0, 0x87, 0, 0x97, 0x97), 1):
            extra = bytes([reason, 0]) if reason else b''
            self.assertEqual(receive(pub), (0x40, bytes([0, n]) + extra))
        status = self.status()
        self.assertEqual(status['published'], '3')
        self.assertEqual(status['mqttLimits']['throttledPublishes'], '2')

    def test_publish_rejects_whole_message_without_breaking_qos2(self):
        self.env.update(MOTEMQ_LIMIT_PUBLISH_PER_SECOND='1', MOTEMQ_LIMIT_CONNECTIONS='8')
        self.restart(False)
        sub = self.connect(b'sub')
        self.subscribe(sub, b'local/data')
        pub = self.connect(b'pub')
        first = field(b'local/data') + b'\0\7\0accepted'
        send(pub, 0x34, first)
        self.assertEqual(receive(pub), (0x50, b'\0\7'))
        mid, _ = self.downlink(sub, b'accepted')
        send(sub, 0x40, mid)
        send(pub, 0x3c, first)
        self.assertEqual(receive(pub), (0x50, b'\0\7'))
        send(pub, 0x62, b'\0\7')
        self.assertEqual(receive(pub), (0x70, b'\0\7'))
        send(pub, 0x35, field(b'local/data') + b'\0\10\0not-stored')
        self.assertEqual(receive(pub), (0x50, b'\0\10\x97\0'))
        self.publish(pub, b'blocked', reason=0x97)
        send(pub, 0x30, field(b'local/data') + b'\0blocked')
        self.assertEqual(receive(pub), (0xe0, b'\x96\0'))
        self.assert_no_delivery(sub)
        self.assertEqual(self.status()['retainedMessages'], 0)
        time.sleep(1.05)
        self.publish(self.connect(b'retry'), b'after-refill')
        self.downlink(sub, b'after-refill')

    def test_account_limit_survives_new_ids_and_does_not_spend_node_budget_on_denial(self):
        self.env.update(MOTEMQ_LIMIT_PUBLISH_PER_SECOND='2',
                        MOTEMQ_LIMIT_ACCOUNT_PUBLISH_PER_SECOND='1', MOTEMQ_LIMIT_CONNECTIONS='8')
        self.restart(False)
        password = b'example-for-other-user'
        self.ctl('add', 'device', password=password)
        self.ctl('acl', 'device', 'allow:pub:local/data')
        device = login(self.raw(), b'device1', b'device', password)
        user = self.connect(b'first')
        self.publish(user, b'accepted')
        self.disconnect(user)
        ws = upgrade(self, self.raw(self.ws))
        login(ws, b'new-id', b'local', self.password.encode())
        self.publish(ws, b'same-account', reason=0x97)
        self.publish(device, b'unauthorized', topic=b'other', reason=0x87)
        self.publish(device, b'other-account')
        self.assertEqual(self.status()['published'], '2')

    def test_password_failures_are_bounded_per_account_and_unknown_names_are_pooled(self):
        self.env.update(MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE='2', MOTEMQ_LIMIT_CONNECTIONS='8')
        self.restart(False)
        password = b'example-for-other-user'
        self.ctl('add', 'device', password=password)
        self.connect(b'bad', 'wrong')
        healthy = self.connect(b'healthy')
        self.connect(b'bad-again', 'wrong')
        self.connect(b'locked', reason=0x97)
        self.assert_no_delivery(healthy)
        for name, reason in [(b'unknown1', 0x86), (b'unknown2', 0x86), (b'unknown3', 0x97)]:
            login(self.raw(), name, name, b'bad', reason=reason)
        self.disconnect(login(self.raw(), b'device', b'device', password))
        self.restart(True)
        self.disconnect(self.connect(b'after-restart'))

    def test_scram_login_and_online_reauthentication_share_the_failure_budget(self):
        from test_enhanced_auth import FIRST, auth, begin, login_scram, packet
        self.env.update(MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE='2', MOTEMQ_LIMIT_CONNECTIONS='8')
        self.restart(False)
        secret = b'scram-test-account-secret'
        self.ctl('add', 'station', '--scram', password=secret)
        live = self.raw()
        login_scram(self, live, secret)
        pending = self.raw()
        begin(pending, client=b'second')
        self.assertEqual(packet(pending)[0], 0xf0)
        auth(pending, 0x18, b'bad-proof')
        self.assertEqual(packet(pending), (0x20, b'\0\x87\0'))
        auth(live, 0x19, FIRST)
        self.assertEqual(packet(live)[0], 0xf0)
        auth(live, 0x18, b'bad-proof')
        self.assertEqual(packet(live), (0xe0, b'\x87\0'))
        blocked = self.raw()
        begin(blocked)
        self.assertEqual(packet(blocked), (0x20, b'\0\x97\0'))
        self.disconnect(self.connect(b'local-ok'))

    def test_status_separates_authentication_rejections_from_rate_blocks(self):
        self.env.update(MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE='1',
                        MOTEMQ_LIMIT_PUBLISH_PER_SECOND='1', MOTEMQ_LIMIT_CONNECTIONS='4')
        self.restart(False)
        live = self.connect(b'live')
        self.connect(b'wrong', 'bad')
        self.connect(b'blocked', reason=0x97)
        self.publish(live, b'accepted')
        self.publish(live, b'drop', reason=0x97)
        self.assert_no_delivery(live)
        state = self.status()
        self.assertEqual(state['mqttLimits'], dict(
            maxConnections=4, occupiedConnections=1, connectPerSecond=0, authFailuresPerMinute=1,
            publishPerSecond=1, accountPublishPerSecond=0,
            rejectedConnections='0', throttledConnects='0', throttledPublishes='1',
            authFailures='1', throttledAuth='1'))
        self.assertEqual((state['published'], state['dropped']), ('1', '1'))

    def test_failure_budget_refills_and_session_conflicts_do_not_spend_it(self):
        self.env.update(MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE='12', MOTEMQ_LIMIT_CONNECTIONS='32')
        self.restart(False)
        live = self.connect(b'active')
        self.connect(b'active', reason=0x85)
        for _ in range(12):
            self.connect(b'bad', 'wrong')
        self.connect(b'paused', reason=0x97)
        time.sleep(5.1)
        self.disconnect(self.connect(b'allowed'))
        self.disconnect(live)

    def test_ten_thousand_connections_are_opt_in(self):
        del self.env['MOTEMQ_LIMIT_CONNECTIONS']
        self.restart(False)
        self.assertEqual(self.status()['mqttLimits']['maxConnections'], 256)
        self.env['MOTEMQ_LIMIT_CONNECTIONS'] = '10000'
        self.restart(False)
        self.disconnect(self.connect(b'meter'))
        self.assertEqual(self.status()['mqttLimits']['maxConnections'], 10000)

    def test_invalid_limits_never_silently_disable_enforcement(self):
        import subprocess
        from test_broker import BIN
        self.stop(self.broker)
        for key, value in [('CONNECTIONS', '0'), ('CONNECTIONS', '10001'), ('PUBLISH_PER_SECOND', ''),
                           ('ACCOUNT_PUBLISH_PER_SECOND', '-1'), ('CONNECT_PER_SECOND', '1000001'),
                           ('AUTH_FAILURES_PER_MINUTE', ' 1'), ('PUBLISH_PER_SEC', '1')]:
            with self.subTest(key=key, value=value):
                setting = 'MOTEMQ_LIMIT_' + key
                proc = subprocess.Popen([BIN / 'motemq-broker'], env={**self.env, setting: value},
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                try:
                    _, error = proc.communicate(timeout=4)
                    self.assertNotEqual(proc.returncode, 0)
                    self.assertIn(setting.encode(), error)
                finally:
                    self.stop(proc)

    def test_simultaneous_publishers_share_the_last_slot(self):
        self.env.update(MOTEMQ_LIMIT_PUBLISH_PER_SECOND='1', MOTEMQ_LIMIT_CONNECTIONS='32')
        self.restart(False)
        clients = [self.connect(f'source-{n}'.encode()) for n in range(16)]
        for sock in clients:
            send(sock, 0x32, field(b'local/data') + b'\0\1\0payload')
        replies = [receive(sock) for sock in clients]
        self.assertEqual(replies.count((0x40, b'\0\1')), 1)
        self.assertEqual(replies.count((0x40, b'\0\1\x97\0')), 15)
        state = self.status()
        self.assertEqual(state['mqttLimits']['throttledPublishes'], '15')
        self.assertEqual(state['published'], '1')

    def test_concurrent_password_checks_cannot_overdraw_last_failure(self):
        self.env.update(MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE='1', MOTEMQ_LIMIT_CONNECTIONS='16')
        self.restart(False)
        self.ctl('add', 'device', password=b'example-for-a-device')
        candidates = [self.raw() for _ in range(8)]
        for i, sock in enumerate(candidates):
            send(sock, 0x10, field(b'MQTT') + b'\5\xc2\0\x1e\0' + field(str(i).encode())
                 + field(b'device') + field(b'invalid-password'))
        replies = [receive(sock) for sock in candidates]
        self.assertEqual(replies.count((0x20, b'\0\x86\0')), 1)
        self.assertEqual(replies.count((0x20, b'\0\x97\0')), 7)
        state = self.status()['mqttLimits']
        self.assertEqual((state['authFailures'], state['throttledAuth']), ('1', '7'))
