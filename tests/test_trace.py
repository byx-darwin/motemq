"""Single-node trace tasks viewed through the console, driven over real MQTT sockets."""
import json
import os
import time
import unittest

import test_broker
from test_broker import field, send, receive
from test_sessions import SessionFixture
from test_v311 import Legacy


@unittest.skipUnless(os.name == 'posix', 'requires local control socket')
class Trace(Legacy, SessionFixture):
    request = test_broker.Broker.request
    login = test_broker.Broker.login
    api = '/api/admin/v1/TraceService/'
    pb = '/pb/admin/v1/TraceService/'

    def enable(self):
        self.env.update(MOTEMQ_ALLOW_DIAGNOSTIC='1', MOTEMQ_ALLOW_SUBSCRIPTION_WRITE='1')
        self.start_admin()
        self.cookie = self.login()

    def call(self, status=200, *, cookie=None, **params):
        path = self.api + ('ChangeTrace' if 'action' in params else 'ListTraces')
        headers, body = self.request(path, status, cookie or self.cookie, json.dumps(params))
        if status == 200:
            self.assertEqual(headers.getheader('Cache-Control'), 'no-store')
            return json.loads(body)['data']

    def start_trace(self, value='reader', kind='client', name='trace'):
        result = self.call(action='start', kind=kind, value=value, name=name)
        self.assertEqual(result['events'], [])
        return result['selectedId']

    def test_legacy_wire_reasons_and_acl_decision(self):
        self.enable()
        task = self.start_trace()
        self.device(b'reader', password=b'wrong', reason=4)
        reader = self.device(b'reader')
        send(reader, 0x82, b'\0\5' + field(b'private/#') + b'\1')
        self.assertEqual(receive(reader), (0x90, b'\0\5\x80'))
        send(reader, 0xa2, b'\0\6' + field(b'local/data'))
        self.assertEqual(receive(reader), (0xb0, b'\0\6'))
        self.leave(reader)
        events = self.events(task)
        self.assertEqual([(e['operation'], e.get('reason')) for e in events if e['direction'] == 'out'],
                         [('CONNACK', 4), ('CONNACK', 0), ('SUBACK', 128), ('UNSUBACK', None)])
        self.assertTrue(any(e['operation'] == 'SUBSCRIBE' and e['result'] == 'denied' for e in events))

    def test_access_and_lifecycle(self):
        server = self.start_admin()
        self.request(self.api+'ListTraces', 401, data='{}')
        cookie = self.login()
        self.request(self.api+'ChangeTrace', 403, cookie, '{}')
        self.request(self.pb+'ListTraces', 403, cookie, b'', True)
        self.stop(server)
        self.enable()
        self.request(self.api+'ChangeTrace', 403, self.cookie, '{}', extra={'Origin':'http://other.invalid'})
        for kind, value in [('topic','a/#/bad'), ('topic',''), ('client','a'*129), ('other','a')]:
            self.call(400, action='start', kind=kind, value=value, name='invalid')
        task = self.start_trace()
        _, raw = self.request(self.pb+'ListTraces', 200, self.cookie, b'', True)
        self.assertIn(task.encode(), raw)
        self.call(409, action='start', kind='topic', value='local/#', name='trace')
        other = self.login()
        self.assertEqual(self.call(cookie=other)['tasks'], [])
        self.call(404, id=task, cookie=other)
        self.call(404, action='delete', id=task, cookie=other)
        expires = self.call(action='pause', id=task)['tasks'][0]['expiresMs']
        self.assertAlmostEqual(int(expires) / 1000 - time.time(), 900, delta=10)
        reader = self.connect(b'reader')
        self.assertEqual(self.call(id=task)['events'], [])
        self.assertEqual(self.call(action='resume', id=task)['tasks'][0]['expiresMs'], expires)
        self.subscribe(reader, b'local/+')
        self.assertTrue(self.call(id=task)['events'])
        self.assertEqual(self.call(action='clear', id=task)['events'], [])
        self.call(action='delete', id=task)
        self.call(404, id=task)
        self.start_trace()
        self.restart(False)
        self.assertEqual(self.call()['tasks'], [])

    def events(self, task):
        return list(reversed(self.call(id=task)['events']))

    def test_real_packets_directions_qos2_and_no_credentials_or_payload(self):
        self.enable()
        client = self.start_trace()
        topic = self.start_trace('local/+', 'topic', 'traffic')
        sub = self.connect(b'reader')
        self.subscribe(sub, b'local/jobs', qos=2, granted=2)
        pub = self.connect(b'writer')
        self.publish(pub, b'wrong-level', topic=b'local/jobs/more')
        self.publish(pub, b'secret-message', topic=b'local/other')
        prefix = field(b'local/jobs')
        send(pub, 0x34, prefix+b'\0\x14\0secret-message')
        self.assertEqual(receive(pub), (0x50, b'\0\x14'))
        send(pub, 0x62, b'\0\x14')
        self.assertEqual(receive(pub), (0x70, b'\0\x14'))
        kind, body = receive(sub)
        self.assertEqual(kind, 0x34)
        mid = body[len(prefix):len(prefix)+2]
        send(sub, 0x50, mid)
        self.assertEqual(receive(sub), (0x62, mid))
        send(sub, 0x70, mid + b'\x92\0')
        self.disconnect(sub)
        events = self.events(client)
        self.assertEqual([(e['direction'],e['operation']) for e in events], [
            ('in','CONNECT'), ('out','CONNACK'), ('in','SUBSCRIBE'), ('out','SUBACK'),
            ('out','PUBLISH'), ('in','PUBREC'), ('out','PUBREL'), ('in','PUBCOMP'), ('in','DISCONNECT')])
        self.assertTrue(all(e['clientId']=='reader' for e in events))
        self.assertEqual(events[-2]['reason'], 0x92)
        self.assertEqual(events[3]['reason'], 2)
        matched = self.events(topic)
        self.assertTrue(all(e['topic'] in ['local/other','local/jobs'] for e in matched))
        self.assertEqual([e['operation'] for e in matched if e['clientId']=='writer' and e['packetId']==20],
                         ['PUBLISH','PUBREC','PUBREL','PUBCOMP'])
        for secret in [self.password, self.env['MOTEMQ_ADMIN_PASSWORD'], 'secret-message']:
            self.assertNotIn(secret, json.dumps(events+matched))
        self.assertEqual([e['operation'] for e in matched if e['clientId']=='reader'],
                         ['SUBSCRIBE','SUBACK','PUBLISH','PUBREC','PUBREL','PUBCOMP'])

    def test_distinguishes_denials_and_administrative_changes(self):
        self.enable()
        task = self.start_trace()
        self.connect(b'reader', password='bad-secret')
        reader = self.connect(b'reader')
        self.subscribe(reader, b'private/#', granted=0x87)
        self.publish(reader, b'secret-body', reason=0x87, topic=b'private/demo')
        _, raw = self.request('/api/admin/v1/ClientService/GetClient', 200, self.cookie, '{"clientId":"reader"}')
        ver = json.loads(raw)['data']['client']['subscriptionVersion']
        self.request('/api/admin/v1/SubscriptionService/SetSubscription', 200, self.cookie,
                     json.dumps(dict(clientId='reader', subscriptionVersion=ver, filter='local/#', qos=1)))
        self.ctl('ban', 'reader')
        self.assertEqual(receive(reader), (0xe0, b'\x87\0'))
        events = self.events(task)
        self.assertNotIn('bad-secret', json.dumps(events))
        self.assertNotIn('secret-body', json.dumps(events))
        self.assertEqual([(e['operation'], e['reason']) for e in events if e['result']=='denied'],
                         [('CONNECT',134),('SUBSCRIBE',135),('PUBLISH',135)])
        self.assertEqual([e['reason'] for e in events if e['operation']=='SUBACK'], [135])
        managed, = [e for e in events if e['category']=='management']
        self.assertEqual((managed['actor'],managed['operation'],managed['topic'],managed['result']),
                         ('admin','SET_SUBSCRIPTION','local/#','added'))
        self.assertTrue(any(e['category']=='authorization' and e['operation']=='BAN'
                            and e['actor']=='local' and e['result']=='ok' for e in events))

    def test_bounded_task_count_and_history(self):
        self.enable()
        reader = self.connect(b'reader')
        task = self.start_trace()
        for n in range(3):
            self.start_trace(name=str(n))
        self.call(429, action='start', name='overflow', kind='client', value='reader')
        for _ in range(54):
            send(reader, 0xc0, b'')
            self.assertEqual(receive(reader), (0xd0, b''))
        self.disconnect(reader)
        events = self.events(task)
        self.assertEqual([int(e['sequence']) for e in events], list(range(10,110)))
        self.assertEqual(self.call()['events'], [])
        self.assertEqual(self.call()['tasks'][0]['total'], '109')
        self.request('/api/admin/v1/AuthService/Logout', 200, self.cookie, '{}')
        self.call(401, id=task)

    def test_logout_releases_only_the_owners_slots_at_node_capacity(self):
        self.enable()
        cookies = [self.cookie]
        for _ in range(8):
            response, _ = self.request('/api/admin/v1/AuthService/Login', 200, data=json.dumps(
                dict(username='admin', password=self.env['MOTEMQ_ADMIN_PASSWORD'])))
            cookies.append(response.getheader('Set-Cookie').split(';')[0])
        for cookie in cookies[:-1]:
            for n in range(4):
                self.call(cookie=cookie, action='start', name=str(n), kind='topic', value='local/#')
        self.call(429, cookie=cookies[-1], action='start', name='full', kind='topic', value='local/#')
        self.request('/api/admin/v1/AuthService/Logout', 200, cookies[0], '{}')
        for n in range(4):
            self.call(cookie=cookies[-1], action='start', name=str(n), kind='topic', value='local/#')
        self.assertEqual(len(self.call(cookie=cookies[1])['tasks']), 4)

    def test_shared_filter_management_change_and_committed_revocation(self):
        self.enable()
        reader = self.connect(b'worker')
        key = '$share/workers/local/+'
        task = self.start_trace('local/#', 'topic')
        self.subscribe(reader, key.encode(), qos=0, granted=0)
        _, raw = self.request('/api/admin/v1/ClientService/GetClient', 200, self.cookie, '{"clientId":"worker"}')
        ver = json.loads(raw)['data']['client']['subscriptionVersion']
        self.request('/api/admin/v1/SubscriptionService/SetSubscription', 200, self.cookie,
                     json.dumps(dict(clientId='worker', subscriptionVersion=ver, filter=key, qos=2)))
        self.ctl('acl','local','allow:sub:bad/#/filter',reject=True)
        self.ctl('acl','local','allow:pub:local/#')
        events = self.events(task)
        self.assertEqual([e['operation'] for e in events], [
            'SUBSCRIBE', 'SUBACK', 'SET_SUBSCRIPTION', 'REVOKE_SUBSCRIPTION'])
        self.assertTrue(all(e['topic']==key for e in events))
        self.assertEqual((events[2]['previousQos'], events[2]['qos']), (0,2))
        self.assertEqual((events[3]['actor'],events[3]['previousQos']), ('local',2))
        self.assert_no_delivery(reader)

    def test_scram_packet_metadata_excludes_challenge_and_proof(self):
        import secrets
        import socket
        import test_enhanced_auth as scram
        self.enable()
        secret = secrets.token_hex(16).encode()
        self.ctl('add', 'station', '--scram', password=secret)
        task = self.start_trace()
        with socket.create_connection(self.address, timeout=5) as client:
            scram.login_scram(self, client, secret, client=b'reader')
            scram.auth(client, 0x19, scram.FIRST)
            proof, expected = scram.answer(self, client, secret)
            scram.auth(client, 0x18, proof)
            self.assertIn(expected, scram.packet(client)[1])
        events = self.events(task)
        self.assertEqual([(e['direction'],e['reason']) for e in events if e['operation']=='AUTH'],
                         [('out',24),('in',24),('in',25),('out',24),('in',24),('out',0)])
        for token in [secret,scram.FIRST,proof,expected]:
            self.assertNotIn(token, json.dumps(events).encode())
