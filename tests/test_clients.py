"""Client management via the Unix owner CLI and authenticated management APIs."""
import json
import os
import secrets
import socket
import subprocess
import time
import unittest

import test_broker
from test_broker import field, receive, send
from test_enhanced_auth import login_scram
from test_tls import TlsFixture
from test_websocket import upgrade
from test_messages import MessageFixture
from test_sessions import SessionFixture, expiry


class ClientCLI:
    def clients(self, *args, reject=False):
        result = subprocess.run([test_broker.BIN / 'motemqctl', 'clients', *args], env=self.env,
                                capture_output=True, timeout=8)
        if reject:
            self.assertNotEqual(result.returncode, 0)
            return
        self.assertEqual(result.returncode, 0, result.stderr)
        for key in ('MOTEMQ_MQTT_PASSWORD', 'MOTEMQ_STATUS_TOKEN', 'MOTEMQ_ADMIN_PASSWORD'):
            self.assertNotIn(self.env[key].encode(), result.stdout)
        return json.loads(result.stdout)


@unittest.skipUnless(os.name == 'posix', 'client management requires local Unix peer credentials')
class ClientTransports(ClientCLI, TlsFixture):
    def test_mixed_websockets_report_real_authentication_and_kick_independently(self):
        ws, wss, _ = test_broker.ports()
        self.env.update(MOTEMQ_WS_PORT=ws, MOTEMQ_WSS_PORT=wss, MOTEMQ_SERVER_KEEP_ALIVE='45')
        self.start_tls(mutual=True)
        secret = secrets.token_hex(16).encode()
        self.ctl('add', 'station', '--scram', password=secret)
        self.ctl('bind-cert', 'station', self.pki / 'reader.crt')
        raw = socket.create_connection((test_broker.HOST, int(ws)), timeout=4)
        self.addCleanup(raw.close)
        plain = self.login(upgrade(self, raw), b'plain')
        secure = upgrade(self, self.secure('reader', address=(test_broker.HOST, int(wss))))
        login_scram(self, secure, secret, client=b'secure', extra=b'\x21\0\x04')
        page = self.clients('list', 'online')
        self.assertNotIn(secret.decode(), str(page))
        by_id = {row['clientId']: row['connection'] for row in page['clients']}
        for name, scheme, port, auth in [('plain', 'WS', ws, 'password'), ('secure', 'WSS', wss, 'SCRAM-SHA-256')]:
            net = by_id[name]
            self.assertEqual((net['transport'], net['port'], net['authentication']), (scheme, int(port), auth))
            self.assertEqual(net['mutualTls'], scheme == 'WSS')
            self.assertEqual(net['keepAlive'], 45)
        self.assertEqual(by_id['secure']['receiveMaximum'], 4)
        generation = by_id['secure']['connectionId']
        self.clients('kick', 'plain', generation, reject=True)
        self.clients('kick', 'secure', generation)
        self.assertEqual(receive(secure), (0xe0, b'\x98\0'))
        self.assert_no_delivery(plain)


@unittest.skipUnless(os.name == 'posix', 'client management requires local Unix peer credentials')
class Clients(ClientCLI, MessageFixture):
    def test_list_and_inspect_without_payloads(self):
        a = self.connect(b'plant-A', properties=expiry(600))
        b = self.connect(b'plant-B')
        self.subscribe(a, b'$share/ops/local/+')
        send(a, 0x82, b'\0\x05\x02\x0b\x2a' + field(b'local/data') + b'\x0d')
        self.assertEqual(receive(a), (0x90, b'\0\x05\0\1'))
        self.publish(b, b'private-data')
        page = self.clients('list')
        self.assertEqual((page['total'], page['online'], page['offline']), (2, 2, 0))
        self.assertEqual([item['clientId'] for item in page['clients']], ['plant-A', 'plant-B'])
        self.assertEqual(self.clients('list', 'online', 'plant-B')['total'], 1)
        self.assertEqual(self.clients('list', 'all', '127.0.0.1')['total'], 2)
        self.assertEqual(self.clients('list', 'online', 'local')['total'], 2)
        detail = self.clients('get', 'plant-A')
        self.assertNotIn('private-data', str(detail))
        client = detail['client']
        self.assertEqual((client['username'], client['sessionExpiry'], client['subscriptionCount']),
                         ('local', 600, 2))
        net = client['connection']
        self.assertEqual((net['transport'], net['ip'], net['port'], net['keepAlive']),
                         ('TCP', '127.0.0.1', self.address[1], 30))
        self.assertRegex(net['connectionId'], r'^[0-9a-f]{32}$')
        shared, plain = detail['subscriptions']
        self.assertEqual(shared['filter'], '$share/ops/local/+')
        self.assertTrue(plain['noLocal'] and plain['retainAsPublished'])
        self.assertEqual((plain['filter'], plain['qos'], plain['identifier']), ('local/data', 1, 42))
        self.clients('get', 'missing', reject=True)

    def test_pages_exclude_expired_sessions_and_clamp_out_of_range(self):
        for n in reversed(range(21)):
            self.connect(f'page-{n:02}'.encode())
        first = self.clients('list', 'all', 'page-')
        self.assertEqual((first['total'], first['pageSize'], first['page']), (21, 20, 1))
        self.assertEqual([c['clientId'] for c in first['clients']], [f'page-{n:02}' for n in range(20)])
        last = self.clients('list', 'online', 'page-', '100')
        self.assertEqual(last['page'], 2)
        self.assertEqual([c['clientId'] for c in last['clients']], ['page-20'])
        self.disconnect(self.connect(b'expiring', properties=expiry(1)))
        self.assertEqual(self.clients('list', 'offline')['total'], 1)
        time.sleep(1.1)
        self.assertEqual(self.clients('list', 'offline')['total'], 0)
        self.clients('get', 'expiring', reject=True)
        self.clients('list', 'all', 'q' * 129, reject=True)

    def test_kick_temporary_session_fires_will_and_allows_new_login(self):
        observer = self.connect(b'observer')
        self.subscribe(observer, self.topic)
        target = self.will(payload=b'private-will')
        info = self.clients('get', 'sensor')['client']
        self.assertTrue(info['hasWill'])
        self.assertNotIn('private-will', str(info))
        self.clients('kick', 'sensor', info['connection']['connectionId'])
        self.assertEqual(receive(target), (0xe0, b'\x98\0'))
        self.assertEqual(target.recv(1), b'')
        self.delivery(observer, b'private-will', retained=False)
        self.clients('get', 'sensor', reject=True)
        self.assert_no_delivery(observer)
        self.assert_no_delivery(self.connect(b'sensor'))

    def test_kick_transfers_unacked_shared_job_only_when_session_ends(self):
        group = b'$share/workers/local/+'
        first = self.connect(b'a')
        saved = self.connect(b'b', properties=expiry(300))
        self.subscribe(first, group)
        self.subscribe(saved, group)
        self.publish(self.connect(b'source'), b'task')
        self.downlink(first, b'task')
        info = self.clients('get', 'a')['client']
        self.assertEqual(info['inflight'], 1)
        self.clients('kick', 'a', info['connection']['connectionId'])
        self.assertEqual(receive(first), (0xe0, b'\x98\0'))
        packet, _ = self.downlink(saved, b'task')
        spare = self.connect(b'c')
        self.subscribe(spare, group)
        generation = self.clients('get', 'b')['client']['connection']['connectionId']
        self.clients('kick', 'b', generation)
        self.assertEqual(receive(saved), (0xe0, b'\x98\0'))
        self.assertEqual(saved.recv(1), b'')
        self.assert_no_delivery(spare)
        resumed = self.connect(b'b', clean=False, present=True, properties=expiry(300))
        self.assertEqual(self.downlink(resumed, b'task', dup=True)[0], packet)
        send(resumed, 0x40, packet)
        self.assert_no_delivery(resumed)
        self.assert_no_delivery(spare)

    def test_kick_only_target_connection_and_recover_offline_after_restart(self):
        old = self.connect(b'reader', properties=expiry(300))
        self.subscribe(old, b'local/data')
        before = self.clients('get', 'reader')['client']['connection']['connectionId']
        source = self.connect(b'writer')
        self.assertTrue(self.clients('kick', 'reader', before)['requested'])
        self.assertEqual(receive(old), (0xe0, b'\x98\0'))
        self.assertEqual(old.recv(1), b'')
        self.clients('kick', 'reader', before, reject=True)
        self.publish(source, b'keep-this')
        self.restart(True)
        result = self.clients('list', 'offline')
        self.assertEqual((result['total'], result['offline']), (1, 1))
        saved, = result['clients']
        self.assertIsNone(saved['connection'])
        self.assertEqual(saved['queued'], 1)
        self.assertTrue(int(saved['expiresAtMs']) > 0)
        resumed = self.connect(b'reader', properties=expiry(300), clean=False, present=True)
        mid, _ = self.downlink(resumed, b'keep-this')
        send(resumed, 0x40, mid)
        current = self.clients('get', 'reader')['client']['connection']['connectionId']
        self.assertNotEqual(current, before)
        self.clients('kick', 'reader', before, reject=True)
        self.assert_no_delivery(resumed)
        self.clients('kick', 'reader', current)
        self.assertEqual(receive(resumed), (0xe0, b'\x98\0'))


@unittest.skipUnless(os.name == 'posix', 'management requires the owner control socket')
class ClientAPI(SessionFixture):
    request = test_broker.Broker.request
    login = test_broker.Broker.login
    rpc = '/api/admin/v1/ClientService/'
    pb = '/pb/admin/v1/ClientService/'

    def test_read_only_filtering_and_dual_protocol_authorization(self):
        self.start_admin()
        active = self.connect(b'online')
        self.subscribe(active, b'local/#')
        self.disconnect(self.connect(b'saved', properties=expiry(100)))
        self.request(self.rpc + 'ListClients', 401, data='{}')
        cookie = self.login()
        headers, raw = self.request(self.rpc + 'ListClients', 200, cookie, '{"status":"offline"}')
        self.assertEqual(headers.getheader('Cache-Control'), 'no-store')
        page = json.loads(raw)['data']
        self.assertEqual((page['online'], page['offline'], page['total']), (1, 1, 1))
        self.assertEqual(page['clients'][0]['clientId'], 'saved')
        self.assertIsNone(page['clients'][0].get('connection'))
        _, raw = self.request(self.rpc + 'GetClient', 200, cookie, '{"clientId":"online"}')
        detail = json.loads(raw)['data']
        self.assertEqual(detail['subscriptions'][0]['filter'], 'local/#')
        generation = detail['client']['connection']['connectionId']
        _, wire = self.request(self.pb+'GetClient', 200, cookie, b'\x0a\x06online', binary=True)
        self.assertIn(generation.encode(), wire)
        self.request(self.rpc+'ListClients', 400, cookie, '{"status":"all-users"}')
        self.request(self.rpc+'GetClient', 404, cookie, '{"clientId":"gone"}')
        self.request(self.rpc+'KickClient', 403, cookie,
                     json.dumps(dict(clientId='online', connectionId=generation)))
        self.request(self.pb+'KickClient', 403, cookie, b'\x0a\x06online\x12\x20'+generation.encode(), True)
        self.assert_no_delivery(active)
        self.stop(self.broker)
        self.request(self.rpc + 'ListClients', 503, cookie, '{}')

    def test_kick_needs_explicit_grant_origin_and_current_connection(self):
        self.env['MOTEMQ_ALLOW_CLIENT_KICK'] = '1'
        self.start_admin()
        live = self.connect(b'live')
        cookie = self.login()
        _, raw = self.request(self.rpc+'GetClient', 200, cookie, '{"clientId":"live"}')
        generation = json.loads(raw)['data']['client']['connection']['connectionId']
        kick = self.rpc+'KickClient'
        body = json.dumps(dict(clientId='live', connectionId=generation))
        self.request(kick, 401, data=body)
        self.request(kick, 403, cookie, body, extra={'Origin': 'https://example.invalid'})
        self.request(kick, 403, cookie, body, extra={'X-MoteMQ-Console': ''})
        self.request(kick, 400, cookie, '{"clientId":"live"}')
        self.assert_no_delivery(live)
        _, ok = self.request(kick, 200, cookie, body)
        self.assertTrue(json.loads(ok)['data']['requested'])
        self.assertEqual(receive(live), (0xe0, b'\x98\0'))
        self.assertEqual(live.recv(1), b'')
        new = self.connect(b'live')
        self.request(kick, 409, cookie, body)
        self.assert_no_delivery(new)
