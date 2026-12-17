"""Exercise the management APIs against live MQTT connections and the owner CLI."""
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
import secrets
import unittest

import test_auth
import test_broker
from test_broker import receive
from test_sessions import SessionFixture


@unittest.skipUnless(os.name == 'posix', 'local MQTT policy uses the owner socket')
class ConsoleAuth(SessionFixture):
    request = test_broker.Broker.request
    login = test_broker.Broker.login
    mqtt_login = test_auth.Auth.login
    rpc = '/api/admin/v1/MqttAuthService/'
    pb = '/pb/admin/v1/MqttAuthService/'

    def dashboard(self, mode='WRITE'):
        self.env['MOTEMQ_ALLOW_MQTT_AUTH_' + mode] = '1'
        server = self.start_admin()
        self.cookie = self.login()
        return server

    def call(self, method, status=200, **fields):
        _, body = self.request(self.rpc + method, status, self.cookie, json.dumps(fields))
        return json.loads(body).get('data')

    def test_explicit_read_grant_non_secret_policy_and_no_write(self):
        self.env['MOTEMQ_ALLOW_RETAINED_WRITE'] = '1'
        server = self.start_admin()
        self.request(self.rpc+'GetPolicy', 401, data='{}')
        self.cookie = self.login()
        self.call('GetPolicy', 403)
        self.stop(server)
        self.dashboard('READ')
        secret = secrets.token_hex(16).encode()
        self.ctl('add', 'remote', '--scram', password=secret)
        self.ctl('acl', 'remote', 'deny:pub:a/b', 'allow:pub:a/#')
        result = self.ctl('ban', 'area-01')
        headers, raw = self.request(self.rpc+'GetPolicy', 200, self.cookie, '{}')
        self.assertEqual(headers.getheader('Cache-Control'), 'no-store')
        _, binary = self.request(self.pb+'GetPolicy', 200, self.cookie, b'', True)
        self.assertIn(b'area-01', binary)
        for value in (secret, b'digest', b'salt', b'stored_key', b'server_key'):
            self.assertNotIn(value, raw + binary)
        policy = json.loads(raw)['data']
        self.assertEqual(policy['version'], str(result['version']))
        self.assertEqual(policy['banned'], ['area-01'])
        local, remote = policy['accounts']
        self.assertEqual((local['username'], local['local']), ('local', True))
        self.assertEqual((remote['username'], remote['scram'], remote['enabled']), ('remote', True, True))
        self.assertEqual(remote['rules'], [
            dict(action='pub', allow=False, filter='a/b'), dict(action='pub', allow=True, filter='a/#')])
        for method in ['CreateAccount', 'ResetPassword', 'SetAccountEnabled', 'SetAcl', 'SetBan']:
            self.call(method, 403)
            self.request(self.pb + method, 403, self.cookie, b'', True)
        self.stop(self.broker)
        self.call('GetPolicy', 503)

    def test_create_reset_disable_and_recover_with_version_checks(self):
        self.dashboard()
        self.assertEqual(self.call('GetPolicy')['version'], '0')
        user = 'meter'
        old, new = secrets.token_hex(16), secrets.token_hex(16)
        create = dict(expectedVersion='0', username=user, password=old, scram=False)
        for invalid in [dict(password='tiny'), dict(username='local'), dict(username=''),
                        dict(scram=None), dict(expectedVersion=None)]:
            self.call('CreateAccount', 400, **{**create, **invalid})
        self.request(self.rpc+'CreateAccount', 403, self.cookie, json.dumps(create),
                     extra={'Origin': 'https://elsewhere.invalid'})
        created = self.call('CreateAccount', **create)
        self.assertEqual(created['version'], '1')
        self.assertNotIn(old, json.dumps(created))
        client = self.mqtt_login(user, old.encode(), b'device')
        self.subscribe(client, b'local/#', granted=0x87)
        self.publish(client, b'blocked', reason=0x87)
        self.ctl('ban', 'different-client')
        reset = dict(create, password=new, expectedVersion='1')
        self.call('ResetPassword', 409, **reset)
        self.assertEqual(self.call('GetPolicy')['version'], '2')
        self.call('ResetPassword', 400, **dict(reset, username='local', expectedVersion='2'))
        self.call('CreateAccount', 400, **dict(create, expectedVersion='2'))
        rotated = self.call('ResetPassword', **dict(reset, expectedVersion='2'))
        self.assertEqual((rotated['disconnectsRequested'], rotated['version']), (1, '3'))
        self.assertEqual(receive(client), (0xe0, b'\x87\0'))
        self.mqtt_login(user, old.encode(), b'device', reason=0x86)
        again = self.mqtt_login(user, new.encode(), b'device')
        self.call('SetAccountEnabled', 400, username=user, expectedVersion='3')
        self.call('SetAccountEnabled', username=user, expectedVersion='3', enabled=False)
        self.assertEqual(receive(again), (0xe0, b'\x87\0'))
        self.restart(True)
        self.mqtt_login(user, new.encode(), b'device', reason=0x86)
        self.request(self.pb+'SetAccountEnabled', 200, self.cookie, b'\x08\x04\x12\x05meter\x18\x01', True)
        self.mqtt_login(user, new.encode(), b'device')
        self.assertEqual(self.ctl('list')['version'], 5)

    def test_ordered_acl_explicit_clear_and_revoked_offline_messages(self):
        self.dashboard()
        secret = secrets.token_hex(16).encode()
        self.ctl('add', 'reader', password=secret)
        target = dict(username='reader', expectedVersion='1')
        allow = dict(action='sub', allow=True, filter='local/+')
        deny = dict(action='sub', allow=False, filter='local/private')
        for rule in [dict(allow, allow=None), dict(allow, action='bad'),
                     dict(allow, filter='$share/g/a'), dict(allow, filter='a/#/b')]:
            self.call('SetAcl', 400, **target, rules=[rule])
        self.call('SetAcl', 400, **target, rules=[allow]*129)
        self.call('SetAcl', 400, **target, rules=[allow], clear=True)
        self.call('SetAcl', **target, rules=[deny, allow])
        reader = self.mqtt_login('reader', secret, b'r')
        self.subscribe(reader, b'local/private', granted=0x87)
        self.subscribe(reader, b'local/+')
        self.disconnect(reader)
        writer = self.connect(b'writer')
        self.publish(writer, b'blocked', topic=b'local/private')
        self.publish(writer, b'queued', topic=b'local/data')
        self.call('SetAcl', 400, username='reader', expectedVersion='2', rules=[])
        self.call('SetAcl', 409, **target, clear=True)
        cleared = self.call('SetAcl', username='reader', expectedVersion='2', clear=True)
        self.assertEqual((cleared['removedFilters'], cleared['removedUnsent']), (1, 1))
        self.restart(True)
        self.assertEqual(self.ctl('list')['users']['reader']['rules'], [])
        restored = self.mqtt_login('reader', secret, b'r', clean=False, present=True)
        self.assert_no_delivery(restored)
        self.subscribe(restored, b'local/+', granted=0x87)

    def test_ban_and_unban_exact_client_and_optimistic_concurrency(self):
        self.dashboard()
        client = self.connect(b'panel')
        other = self.connect(b'panel-2')
        self.call('SetBan', 400, expectedVersion='0', clientId='panel')
        self.call('SetBan', 400, expectedVersion='0', clientId='', banned=True)
        self.request(self.pb+'SetBan', 200, self.cookie, b'\x08\x00\x12\x05panel\x18\x01', True)
        self.assertEqual(receive(client), (0xe0, b'\x87\0'))
        self.subscribe(other, b'local/#')
        self.restart(True)
        self.connect(b'panel', reason=0x8a)
        self.call('SetBan', expectedVersion='1', clientId='panel', banned=False)
        self.connect(b'panel')

        def change(client_id):
            conn = http.client.HTTPConnection(test_broker.HOST, int(self.env['MOTEMQ_API_PORT']), timeout=4)
            try:
                headers = {'Cookie': self.cookie, 'Content-Type': 'application/json', 'X-MoteMQ-Console': '1'}
                payload = json.dumps(dict(expectedVersion='2', clientId=client_id, banned=True))
                conn.request('POST', self.rpc+'SetBan', payload, headers)
                return conn.getresponse().status
            finally:
                conn.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(change, ['a', 'b']))
        self.assertCountEqual(results, [200, 409])
        policy = self.call('GetPolicy')
        self.assertEqual((policy['version'], policy['banned']), ('3', ['ab'[results.index(200)]]))

    def test_scram_creation_rotation_and_downgrade_denial(self):
        import socket
        from test_enhanced_auth import login_scram
        self.dashboard()
        old, new = secrets.token_hex(16), secrets.token_hex(16)
        self.call('CreateAccount', username='station', scram=True, password=old, expectedVersion='0')
        first = socket.create_connection(self.address, timeout=4)
        self.addCleanup(first.close)
        login_scram(self, first, old.encode())
        self.call('ResetPassword', 400, username='station', scram=False, password=new, expectedVersion='1')
        self.call('ResetPassword', username='station', scram=True, password=new, expectedVersion='1')
        self.assertEqual(receive(first), (0xe0, b'\x87\0'))
        self.restart(True)
        self.mqtt_login('station', new.encode(), b'plain', reason=0x86)
        second = socket.create_connection(self.address, timeout=4)
        self.addCleanup(second.close)
        login_scram(self, second, new.encode())
