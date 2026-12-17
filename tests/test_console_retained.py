"""Retained metadata, body and independent write grants over both management RPC protocols."""
import base64
import json
import os
import unittest

import test_broker
from test_messages import MessageFixture


@unittest.skipUnless(os.name == 'posix', 'Unix management sockets')
class RetainedAPI(MessageFixture):
    request = test_broker.Broker.request
    login = test_broker.Broker.login
    rpc = '/api/admin/v1/RetainedService/'
    pb = '/pb/admin/v1/RetainedService/'
    target = '{"topic":"local/status"}'

    def test_default_metadata_only_and_payload_read_is_independent(self):
        self.retain(self.connect(b'sensor'), b'\xff\0secret')
        self.env['MOTEMQ_ALLOW_SUBSCRIPTION_WRITE'] = '1'
        server = self.start_admin()
        self.request(self.rpc+'ListRetained', 401, data='{}')
        cookie = self.login()
        headers, raw = self.request(self.rpc+'ListRetained', 200, cookie, '{}')
        self.assertEqual(headers.getheader('Cache-Control'), 'no-store')
        self.assertNotIn(b'payload', raw)
        self.assertNotIn(base64.b64encode(b'\xff\0secret'), raw)
        row, = json.loads(raw)['data']['messages']
        self.assertEqual(row['size'], 8)
        for action in ('GetRetained', 'PublishRetained', 'DeleteRetained'):
            self.request(self.rpc+action, 403, cookie, self.target)
            self.request(self.pb+action, 403, cookie, b'', True)
        self.stop(server)
        self.env['MOTEMQ_ALLOW_RETAINED_READ'] = '1'
        self.start_admin()
        cookie = self.login()
        _, raw = self.request(self.rpc+'GetRetained', 200, cookie, self.target)
        self.assertEqual(base64.b64decode(json.loads(raw)['data']['payload']), b'\xff\0secret')
        _, raw = self.request(self.pb+'GetRetained', 200, cookie, b'\x0a\x0clocal/status', True)
        self.assertIn(b'\xff\0secret', raw)
        self.request(self.rpc+'GetRetained', 404, cookie, '{"topic":"missing"}')
        self.request(self.rpc+'DeleteRetained', 403, cookie, '{}')
        self.request(self.rpc+'PublishRetained', 403, cookie, '{}')

    def test_write_only_large_body_conflicts_and_binary_delete(self):
        self.env['MOTEMQ_ALLOW_RETAINED_WRITE'] = '1'
        self.start_admin()
        cookie = self.login()
        publish = self.rpc+'PublishRetained'
        remove = self.pb+'DeleteRetained'
        item = dict(topic='local/status', expectedVersion='new', qos=2,
                    payload=base64.b64encode(b'x'*64000).decode())
        body = json.dumps(item)
        self.request(publish, 401, data=body)
        self.request(publish, 403, cookie, body, extra={'Origin':'https://elsewhere.invalid'})
        self.request(publish, 403, cookie, body, extra={'X-MoteMQ-Console':''})
        for change in [dict(topic='a/+'), dict(expectedVersion=''), dict(payload=''), dict(qos=3),
                       dict(expirySeconds=0), dict(payload='@'), dict(payload='eHh4'*22000)]:
            self.request(publish, 400, cookie, json.dumps({**item, **change}))
        self.request(publish, 200, cookie, body)
        self.request(publish, 409, cookie, body)
        self.request(self.rpc+'GetRetained', 403, cookie, self.target)
        _, raw = self.request(self.rpc+'ListRetained', 200, cookie, '{}')
        row, = json.loads(raw)['data']['messages']
        self.assertEqual((row['size'], row['managed'], row['qos']), (64000, True, 2))
        target = b'\x0a\x0clocal/status\x12\x20'+row['version'].encode()
        _, result = self.request(remove, 200, cookie, target, True)
        self.assertIn(b'deleted', result)
        self.request(remove, 409, cookie, target, True)
        self.request(self.pb+'PublishRetained', 200, cookie,
                     b'\x0a\x0clocal/status\x12\x03new\x18\0\x22\x03abc', True)
        reader = self.connect(b'reader')
        self.subscribe(reader, self.topic)
        self.delivery(reader, b'abc', qos=0)
        self.stop(self.broker)
        self.request(self.rpc+'ListRetained', 503, cookie, '{}')
