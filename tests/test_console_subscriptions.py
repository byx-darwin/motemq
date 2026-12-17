"""Console permissions and optimistic subscription writes over both RPC encodings."""
import json
import os
import unittest

import test_broker
from test_broker import field, receive, send
from test_sessions import SessionFixture


@unittest.skipUnless(os.name == 'posix', 'requires a local broker control socket')
class SubscriptionAPI(SessionFixture):
    request = test_broker.Broker.request
    login = test_broker.Broker.login
    rpc = '/api/admin/v1/SubscriptionService/'
    pb = '/pb/admin/v1/SubscriptionService/'

    def test_kick_permission_does_not_grant_subscription_writes(self):
        self.env['MOTEMQ_ALLOW_CLIENT_KICK'] = '1'
        self.start_admin()
        reader = self.connect(b'live')
        self.subscribe(reader, b'$share/crew/local/#', qos=0, granted=0)
        self.request(self.rpc + 'ListSubscriptions', 401, data='{}')
        cookie = self.login()
        headers, raw = self.request(self.rpc + 'ListSubscriptions', 200, cookie, '{"qos":0,"group":"crew"}')
        self.assertEqual(headers.getheader('Cache-Control'), 'no-store')
        row, = json.loads(raw)['data']['subscriptions']
        self.assertEqual((row['clientId'], row['online'], row['qos']), ('live', True, 0))
        _, binary = self.request(self.pb + 'ListSubscriptions', 200, cookie, b'\x20\0', True)
        self.assertIn(row['filter'].encode(), binary)
        for action in ('SetSubscription', 'RemoveSubscription'):
            self.request(self.rpc + action, 403, cookie, '{}')
            self.request(self.pb + action, 403, cookie, b'', True)
        self.request(self.rpc + 'ListSubscriptions', 400, cookie, '{"qos":3}')
        self.stop(self.broker)
        self.request(self.rpc + 'ListSubscriptions', 503, cookie, '{}')

    def test_writes_require_both_permissions_and_fresh_version(self):
        self.env['MOTEMQ_ALLOW_SUBSCRIPTION_WRITE'] = '1'
        self.start_admin()
        reader = self.connect(b'live')
        cookie = self.login()
        _, raw = self.request('/api/admin/v1/AuthService/GetSession', 200, cookie)
        self.assertCountEqual(json.loads(raw)['data']['permissions'], ['monitor:read', 'subscription:write'])
        _, raw = self.request('/api/admin/v1/ClientService/GetClient', 200, cookie, '{"clientId":"live"}')
        ver = json.loads(raw)['data']['client']['subscriptionVersion']
        item = dict(clientId='live', subscriptionVersion=ver, filter='local/data')
        change = self.rpc + 'SetSubscription'
        body = json.dumps(dict(item, qos=1))
        self.request(change, 401, data=body)
        self.request(change, 403, cookie, body, extra={'Origin': 'https://other.invalid'})
        self.request(change, 403, cookie, body, extra={'X-MoteMQ-Console': ''})
        self.request(change, 400, cookie, json.dumps(item))
        self.request(change, 400, cookie, json.dumps(dict(item, qos=1, filter='local/#/bad')))
        self.request(change, 403, cookie, json.dumps(dict(item, qos=1, filter='$share/g/private/#')))
        _, added = self.request(change, 200, cookie, body)
        self.assertEqual(json.loads(added)['data']['result'], 'added')
        self.request(change, 409, cookie, body)
        self.request(self.rpc+'RemoveSubscription', 409, cookie, json.dumps(item))
        source = self.connect(b'writer')
        self.publish(source, b'first')
        send(reader, 0x40, self.downlink(reader, b'first')[0])

        def versioned():
            _, raw = self.request(self.rpc + 'ListSubscriptions', 200, cookie, '{}')
            row, = json.loads(raw)['data']['subscriptions']
            return b'\x0a\x04live\x12\x20' + row['subscriptionVersion'].encode() + b'\x1a\x0alocal/data'

        _, updated = self.request(self.pb+'SetSubscription', 200, cookie, versioned() + b'\x20\0', True)
        self.assertIn(b'updated', updated)
        self.publish(source, b'next')
        self.assertEqual(receive(reader), (0x30, field(b'local/data') + b'\0next'))
        _, removed = self.request(self.pb+'RemoveSubscription', 200, cookie, versioned(), True)
        self.assertIn(b'removed', removed)
        self.publish(source, b'last')
        self.assert_no_delivery(reader)
