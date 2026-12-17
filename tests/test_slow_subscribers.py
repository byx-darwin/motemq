"""Live downstream pressure observed over MQTT and the public client monitor."""
import json
import os
import time
import unittest

import test_broker
from test_broker import receive, send
from test_sessions import SessionFixture, expiry


@unittest.skipUnless(os.name == 'posix', 'local client monitor requires a control socket')
class SlowSubscribers(SessionFixture):
    request = test_broker.Broker.request
    login = test_broker.Broker.login
    endpoint = '/api/admin/v1/ClientService/ListClients'

    def setUp(self):
        super().setUp()
        self.start_admin()
        self.cookie = self.login()

    def clients(self, status='slow', **filters):
        headers, body = self.request(self.endpoint, 200, self.cookie, json.dumps(dict(status=status, **filters)))
        self.assertEqual(headers.getheader('Cache-Control'), 'no-store')
        return json.loads(body)['data']

    def test_online_backlog_at_threshold_and_recovery_without_affecting_fast_reader(self):
        slow = self.connect(b'slow-reader', properties=b'\x21\0\1')
        fast = self.connect(b'fast-reader')
        saved = self.connect(b'offline-reader', properties=expiry(300))
        for reader in (slow, fast, saved):
            self.subscribe(reader, b'local/+')
        self.disconnect(saved)
        pub = self.connect(b'writer')
        for i in range(9):
            self.publish(pub, b'private-body')
            mid, _ = self.downlink(fast, b'private-body')
            send(fast, 0x40, mid)
            if i == 0:
                first, _ = self.downlink(slow, b'private-body')
            if i == 7:
                self.assertEqual(self.clients()['total'], 0)
        page = self.clients()
        self.assertNotIn('private-body', str(page))
        self.assertEqual((page['online'], page['offline'], page['slow'], page['total']), (3, 1, 1, 1))
        self.assertEqual(page['queueThreshold'], 8)
        row, = page['clients']
        self.assertEqual((row['clientId'], row['queued'], row['inflight']), ('slow-reader', 8, 1))
        self.assertEqual(self.clients(query='offline')['slow'], 0)
        self.assertEqual(self.clients('all')['slow'], 1)
        self.assertEqual(self.clients(queueThreshold=9)['slow'], 0)
        send(slow, 0x40, first)
        for _ in range(8):
            mid, _ = self.downlink(slow, b'private-body')
            send(slow, 0x40, mid)
        send(slow, 0xc0, b'')
        self.assertEqual(receive(slow), (0xd0, b''))
        self.assertEqual(self.clients(queueThreshold=1)['slow'], 0)

    def test_oldest_unanswered_publish_is_specific_to_this_connection(self):
        sub = self.connect(b'device', properties=expiry(120))
        self.subscribe(sub, b'local/data')
        pub = self.connect(b'producer')
        self.publish(pub, b'one')
        first, _ = self.downlink(sub, b'one')
        self.publish(pub, b'two')
        second, _ = self.downlink(sub, b'two')
        time.sleep(0.16)
        page = self.clients(ackTimeoutMs=100)
        self.assertEqual((page['overdue'], page['backlogged'], page['slow']), (1, 0, 1))
        self.assertEqual(self.clients()['ackTimeoutMs'], 5000)
        self.assertEqual(self.clients()['slow'], 0)
        wait = page['clients'][0]['oldestAck']
        self.assertEqual((wait['packetId'], wait['expected']), (int.from_bytes(first, 'big'), 'PUBACK'))
        self.assertGreaterEqual(int(wait['elapsedMs']), 100)
        send(sub, 0x40, first)
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))
        wait = self.clients(ackTimeoutMs=100)['clients'][0]['oldestAck']
        self.assertEqual(wait['packetId'], int.from_bytes(second, 'big'))
        self.disconnect(sub)
        self.assertEqual(self.clients(ackTimeoutMs=100)['slow'], 0)
        row, = self.clients('offline')['clients']
        self.assertEqual(row['inflight'], 1)
        self.assertIsNone(row.get('oldestAck'))
        sub = self.connect(b'device', clean=False, present=True, properties=expiry(120))
        self.assertEqual(self.downlink(sub, b'two', dup=True)[0], second)
        self.assertEqual(self.clients(ackTimeoutMs=100)['slow'], 0)
        send(sub, 0x40, second)
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))
        self.assertIsNone(self.clients('online', query='device')['clients'][0].get('oldestAck'))

    def test_qos2_repeated_pubrec_does_not_reset_pubcomp_timer_and_restart_replays_release(self):
        from test_qos2 import QoS2
        sub = self.connect(b'worker', properties=expiry(120))
        self.subscribe(sub, b'$share/workers/local/+', qos=2, granted=2)
        pub = self.connect(b'producer')
        QoS2.publish2(self, pub)
        QoS2.release(self, pub)
        packet = QoS2.down2(self, sub)
        time.sleep(0.15)
        wait = self.clients(ackTimeoutMs=100)['clients'][0]['oldestAck']
        self.assertEqual(wait['expected'], 'PUBREC')
        QoS2.accept(self, sub, packet)
        time.sleep(0.15)
        QoS2.accept(self, sub, packet)
        wait = self.clients(ackTimeoutMs=100)['clients'][0]['oldestAck']
        self.assertEqual((wait['expected'], wait['packetId']), ('PUBCOMP', int.from_bytes(packet, 'big')))
        self.restart(True)
        self.assertEqual(self.clients(ackTimeoutMs=100)['slow'], 0)
        sub = self.connect(b'worker', properties=expiry(120), clean=False, present=True)
        self.assertEqual(receive(sub), (0x62, packet))
        time.sleep(0.15)
        wait = self.clients(ackTimeoutMs=100)['clients'][0]['oldestAck']
        self.assertEqual(wait['expected'], 'PUBCOMP')
        send(sub, 0x70, packet)
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))
        self.assertEqual(self.clients(ackTimeoutMs=100)['slow'], 0)

    def test_query_bounds_access_overlap_and_binary_response(self):
        from test_clients import ClientCLI
        self.request(self.endpoint, 401, data='{"status":"slow"}')
        self.request(self.endpoint, 403, self.cookie, '{}', extra={'Origin': 'http://other.invalid'})
        for invalid in [dict(ackTimeoutMs=99), dict(ackTimeoutMs=3600001),
                        dict(queueThreshold=0), dict(queueThreshold=33)]:
            self.request(self.endpoint, 400, self.cookie, json.dumps(invalid))
        reader = self.connect(b'edge-reader', properties=b'\x21\0\1')
        self.subscribe(reader, b'local/#')
        pub = self.connect(b'producer')
        for _ in range(9):
            self.publish(pub, b'private-body')
        self.downlink(reader, b'private-body')
        time.sleep(0.15)
        page = self.clients(ackTimeoutMs=100, queueThreshold=8)
        self.assertEqual((page['backlogged'], page['overdue'], page['slow']), (1, 1, 1))
        _, raw = self.request(self.endpoint.replace('/api/', '/pb/'), 200, self.cookie,
                              b'\x12\x04slow\x20\x08\x28\x64', binary=True)
        self.assertIn(b'edge-reader', raw)
        self.assertIn(b'PUBACK', raw)
        self.assertNotIn(b'private-body', raw)
        self.assertEqual(ClientCLI.clients(self, 'list', 'slow')['clients'][0]['clientId'], 'edge-reader')

    def test_expired_backlog_disappears_while_first_publish_stays_inflight(self):
        sub = self.connect(b'expiry', properties=b'\x21\0\1')
        self.subscribe(sub, b'local/data')
        pub = self.connect(b'producer')
        self.publish(pub, b'first')
        packet, _ = self.downlink(sub, b'first')
        self.publish(pub, b'short-lived', props=b'\x02\0\0\0\1')
        self.assertEqual(self.clients(queueThreshold=1)['backlogged'], 1)
        time.sleep(1.1)
        page = self.clients('online', queueThreshold=1, query='expiry', ackTimeoutMs=60000)
        self.assertEqual((page['slow'], page['clients'][0]['inflight']), (0, 1))
        send(sub, 0x40, packet)
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))

    def test_filter_and_order_by_longest_wait_before_paging(self):
        pub = self.connect(b'sender')
        readers = []
        for n in range(21):
            sock = self.connect(f'worker-{n:02}'.encode())
            self.subscribe(sock, f'local/job-{n}'.encode())
            readers.append(sock)
        for n in reversed(range(21)):
            topic = f'local/job-{n}'.encode()
            self.publish(pub, b'task', topic=topic)
            self.downlink(readers[n], b'task', topic=topic)
            if n in (20, 1):
                time.sleep(0.025)
        time.sleep(0.16)
        first = self.clients(query='worker-', ackTimeoutMs=100)
        self.assertEqual((first['total'], first['pageSize'], first['overdue']), (21, 20, 21))
        self.assertEqual(first['clients'][0]['clientId'], 'worker-20')
        last = self.clients(page=100, ackTimeoutMs=100)
        self.assertEqual(last['page'], 2)
        self.assertEqual([r['clientId'] for r in last['clients']], ['worker-00'])
        self.assertEqual(self.clients(query='worker-1', ackTimeoutMs=100)['total'], 10)
