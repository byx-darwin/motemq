"""Retained management over live MQTT, the owner socket and Fjall recovery."""
import base64
import json
import os
import subprocess
import unittest

import test_broker
from test_broker import field, receive, send
from test_messages import MessageFixture
from test_sessions import expiry


@unittest.skipUnless(os.name == 'posix', 'local management requires Unix peer credentials')
class RetainedManagement(MessageFixture):
    def manage(self, *args, body=b'', reject=False):
        result = subprocess.run([test_broker.BIN / 'motemqctl', 'retained', *args], input=body,
                                env=self.env, capture_output=True, timeout=8)
        if reject:
            self.assertNotEqual(result.returncode, 0)
            return result.stderr.decode()
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_summary_and_binary_detail_survive_crash_without_property_prefix(self):
        pub = self.connect(b'sensor')
        props = b'\x03' + field(b'application/octet-stream') + b'\x02\0\0\0\x78'
        value = b'\0private-body\xff'
        send(pub, 0x33, field(self.topic) + b'\0\1' + bytes([len(props)]) + props + value)
        self.assertEqual(receive(pub), (0x40, b'\0\1'))
        self.retain(pub, b'different', b'local/other', qos=0)
        page = self.manage('list', 'status')
        self.assertEqual(page['total'], 1)
        row, = page['messages']
        self.assertNotIn('payload', row)
        self.assertEqual((row['topic'], row['source'], row['size'], row['qos']),
                         ('local/status', 'sensor', len(value), 1))
        self.assertEqual(int(row['expiresAtMs']) - int(row['publishedAtMs']), 120000)
        self.assertRegex(row['version'], '^[0-9a-f]{32}$')
        self.restart(True)
        detail = self.manage('get', 'local/status')
        self.assertEqual(detail['message'], row)
        self.assertEqual(base64.b64decode(detail['payload']), value)
        self.manage('get', 'local/missing', reject=True)

    def test_create_replace_delete_and_stale_confirmation_against_live_publish(self):
        observer = self.connect(b'observer')
        self.subscribe(observer, self.topic)
        topic = self.topic.decode()
        created = self.manage('publish', topic, 'new', '1', body=b'first')
        self.assertEqual(created['result'], 'created')
        self.delivery(observer, b'first', retained=False)
        old = self.manage('get', topic)['message']
        self.assertTrue(old['managed'])
        self.assertEqual(old['source'], '')
        pub = self.connect(b'sensor')
        self.retain(pub, b'first')
        self.delivery(observer, b'first', retained=False)
        current = self.manage('get', topic)['message']
        self.assertNotEqual(old['version'], current['version'])
        for version in ['new', old['version']]:
            self.assertIn('conflict', self.manage('publish', topic, version, '0', body=b'bad', reject=True))
        self.assertIn('conflict', self.manage('delete', topic, old['version'], reject=True))
        self.assert_no_delivery(observer)
        self.manage('publish', topic, current['version'], '0', '60', body=b'next')
        self.delivery(observer, b'next', qos=0, retained=False)
        new = self.connect(b'new')
        self.subscribe(new, self.topic)
        self.delivery(new, b'next', qos=0)
        version = self.manage('get', topic)['message']['version']
        self.manage('delete', topic, version)
        for sock in (observer, new):
            self.delivery(sock, b'', qos=0, retained=False)
        self.restart(True)
        self.assertEqual(self.manage('list')['total'], 0)
        other = self.connect(b'other')
        self.subscribe(other, self.topic)
        self.assert_no_delivery(other)

    def test_pagination_and_expiry_including_downtime(self):
        pub = self.connect(b'source')
        for n in reversed(range(21)):
            self.retain(pub, b'v', f'local/sensor/{n:02}'.encode())
        last = self.manage('list', 'sensor/', '20')
        self.assertEqual((last['total'], last['pageSize'], last['page']), (21, 20, 2))
        self.assertEqual([r['topic'] for r in last['messages']], ['local/sensor/20'])
        self.manage('publish', 'local/ttl', 'new', '2', '1', body=b'expires')
        version = self.manage('get', 'local/ttl')['message']['version']
        self.restart(True, downtime=1.1)
        self.assertEqual(self.manage('list', 'ttl')['total'], 0)
        self.manage('get', 'local/ttl', reject=True)
        self.manage('publish', 'local/ttl', 'new', '1', body=b'fresh')
        self.assertIn('conflict', self.manage('delete', 'local/ttl', version, reject=True))

    def test_queue_pressure_does_not_erase_or_partially_publish(self):
        pub = self.connect(b'pub')
        topic = self.topic.decode()
        self.retain(pub, b'original')
        version = self.manage('get', topic)['message']['version']
        slow = self.connect(b'slow', properties=expiry(300))
        self.subscribe(slow, self.topic, qos=0x21)
        self.disconnect(slow)
        for _ in range(32):
            self.publish(pub, b'queued', topic=self.topic)
        other = self.connect(b'other')
        self.subscribe(other, self.topic, qos=0x21)
        self.assertIn('capacity', self.manage('delete', topic, version, reject=True))
        self.assertIn('capacity', self.manage('publish', topic, version, '2', body=b'new', reject=True))
        self.assert_no_delivery(other)
        self.restart(True)
        self.assertEqual(self.manage('get', topic)['message']['version'], version)
        reader = self.connect(b'reader')
        self.subscribe(reader, self.topic)
        self.delivery(reader, b'original')

    def test_binary_qos2_shared_delivery_and_node_rate_limit(self):
        self.env['MOTEMQ_LIMIT_PUBLISH_PER_SECOND'] = '1'
        self.restart(False)
        a = self.connect(b'a')
        b = self.connect(b'b')
        for sock in (a, b):
            self.subscribe(sock, b'$share/work/local/#', qos=2, granted=2)
        self.manage('publish', 'local/status', 'new', '2', body=b'\x80\0\xfe')
        self.delivery(a, b'\x80\0\xfe', qos=2, retained=False)
        self.assertIn('limited', self.manage('publish', 'local/other', 'new', '0', body=b'v', reject=True))
        self.assert_no_delivery(b)
        self.assertEqual(self.manage('list')['total'], 1)
        self.assert_no_delivery(a)
