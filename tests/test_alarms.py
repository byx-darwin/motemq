"""Broker alarms through real MQTT sockets and the authenticated operator API."""
import json
import os
import socket
import time
import unittest

import test_broker
from test_broker import receive, send
from test_sessions import SessionFixture


@unittest.skipUnless(os.name == 'posix', 'requires local broker control')
class Alarms(SessionFixture):
    request = test_broker.Broker.request
    login = test_broker.Broker.login
    endpoint = '/api/admin/v1/MonitorService/ListAlarms'

    def admin(self):
        self.start_admin()
        self.cookie = self.login()

    def alarms(self, **params):
        headers, raw = self.request(self.endpoint, 200, self.cookie, json.dumps(params))
        self.assertEqual(headers.getheader('Cache-Control'), 'no-store')
        return json.loads(raw)['data']

    def wait_for_rows(self, count, **params):
        limit = time.monotonic() + 5
        while True:
            page = self.alarms(**params)
            if page['total'] == count:
                return page
            if time.monotonic() >= limit:
                self.fail(f'expected {count} matching alarms, got {page}')
            time.sleep(0.05)

    def backlog(self, client=b'line-1'):
        sub = self.connect(client, properties=b'\x21\0\1')
        self.subscribe(sub, b'local/jobs')
        pub = self.connect(b'producer')
        for _ in range(9):
            self.publish(pub, b'private-payload', topic=b'local/jobs')
        mid, _ = self.downlink(sub, b'private-payload', topic=b'local/jobs')
        return sub, pub, mid

    def test_backlog_merges_samples_and_records_peak_on_recovery(self):
        self.admin()
        sub, pub, mid = self.backlog()
        page = self.wait_for_rows(1, kind='backlog')
        self.assertEqual((page['active'], page['history'], page['queueThreshold']), (1, 0, 8))
        row, = page['alarms']
        self.assertEqual((row['clientId'], row['kind'], int(row['value'])), ('line-1', 'backlog', 8))
        self.assertNotIn('private-payload', str(page))
        self.publish(pub, b'private-payload', topic=b'local/jobs')
        time.sleep(0.8)
        same, = self.alarms(kind='backlog')['alarms']
        self.assertEqual((same['id'], same['startedMs'], int(same['peak'])), (row['id'], row['startedMs'], 9))
        for _ in range(2):
            send(sub, 0x40, mid)
            mid, _ = self.downlink(sub, b'private-payload', topic=b'local/jobs')
        page = self.wait_for_rows(1, status='history', query='line-1')
        recovered, = page['alarms']
        self.assertEqual((recovered['id'], recovered['endedBy'], int(recovered['peak'])), (row['id'], 'recovered', 9))
        self.assertGreaterEqual(int(recovered['endedMs']), int(recovered['startedMs']))
        self.assertEqual(self.alarms(kind='backlog')['total'], 0)
        self.assertEqual(self.alarms(status='history', query='line-2')['total'], 0)

    def test_offline_is_not_recovery_and_closed_incident_survives_crash_without_console(self):
        sub, _, _ = self.backlog()
        time.sleep(1.1)
        self.disconnect(sub)
        time.sleep(0.8)
        self.admin()
        page = self.alarms(status='history', kind='backlog')
        item, = page['alarms']
        self.assertEqual((item['clientId'], item['endedBy']), ('line-1', 'offline'))
        self.assertEqual(page['archiveState'], 'saved')
        self.restart(True)
        restored = self.alarms(status='history')
        self.assertEqual(restored['alarms'], [item])
        self.assertEqual(restored['active'], 0)

    def test_slow_ack_is_independent_from_backlog_and_reports_the_actual_packet(self):
        self.admin()
        sub, _, mid = self.backlog()
        self.wait_for_rows(1, kind='backlog')
        self.assertEqual(self.alarms(kind='slow_ack')['total'], 0)
        time.sleep(4.3)
        slow, = self.wait_for_rows(1, kind='slow_ack')['alarms']
        self.assertEqual((slow['expected'], slow['packetId']), ('PUBACK', int.from_bytes(mid, 'big')))
        self.assertGreaterEqual(int(slow['value']), 5000)
        self.assertEqual(self.alarms(query='line-1')['active'], 2)
        send(sub, 0x40, mid)
        self.downlink(sub, b'private-payload', topic=b'local/jobs')
        self.wait_for_rows(0, query='line-1')
        closed = self.alarms(status='history')['alarms']
        self.assertEqual({a['kind'] for a in closed}, {'slow_ack', 'backlog'})
        self.assertTrue(all(a['endedBy'] == 'recovered' for a in closed))

    def test_node_events_count_actual_failures_and_close_after_quiet_period(self):
        self.env.update(MOTEMQ_ALARM_QUIET_SECONDS='2', MOTEMQ_LIMIT_CONNECTIONS='2')
        self.restart(False)
        self.admin()
        for _ in range(2):
            bad = self.connect(b'untrusted-input', password='never-log-this')
            self.assertEqual(bad.recv(1), b'')
        page = self.wait_for_rows(1, kind='auth_failure')
        self.assertEqual(page['quietSeconds'], 2)
        event, = page['alarms']
        self.assertNotIn('never-log-this', str(page))
        self.assertNotIn('untrusted-input', str(page))
        self.assertEqual(event['clientId'], '')
        self.disconnect(self.connect(b'graceful'))
        lost = self.connect(b'lost')
        live = self.connect(b'live')
        with socket.create_connection(self.address, timeout=3) as rejected:
            self.assertEqual(rejected.recv(1), b'')
        lost.close()
        self.disconnect(live)
        self.wait_for_rows(1, kind='connection_rejected')
        self.wait_for_rows(1, kind='connection_lost')
        page = self.wait_for_rows(3, status='history')
        self.assertEqual({r['kind']: int(r['value']) for r in page['alarms']},
                         {'auth_failure': 2, 'connection_lost': 1, 'connection_rejected': 1})
        self.assertTrue(all(r['endedBy'] == 'quiet' for r in page['alarms']))
        self.assertEqual(self.alarms()['active'], 0)
        self.connect(b'bad', password='another-failure')
        again, = self.wait_for_rows(1, kind='auth_failure')['alarms']
        self.assertNotEqual(again['id'], event['id'])

    def test_access_filters_binary_contract_and_pagination_on_whole_node(self):
        self.admin()
        self.request(self.endpoint, 401, data='{}')
        self.request(self.endpoint, 403, self.cookie, '{}', extra={'Origin': 'http://other.invalid'})
        for invalid in [dict(status='unseen'), dict(query='x'*129), dict(kind='unknown')]:
            self.request(self.endpoint, 400, self.cookie, json.dumps(invalid))
        readers = [self.connect(f'panel-{n:02}'.encode(), properties=b'\x21\0\1') for n in range(21)]
        for sub in readers:
            self.subscribe(sub, b'local/+')
        pub = self.connect(b'writer')
        for _ in range(9):
            self.publish(pub, b'do-not-record')
        first = self.wait_for_rows(21, kind='backlog')
        self.assertEqual((len(first['alarms']), first['pageSize']), (20, 20))
        self.assertEqual(self.status()['activeAlarms'], 21)
        last = self.alarms(page=90, kind='backlog')
        self.assertEqual((last['page'], len(last['alarms'])), (2, 1))
        self.assertEqual(len({r['id'] for r in first['alarms'] + last['alarms']}), 21)
        self.assertEqual(self.alarms(query='panel-1', kind='backlog')['total'], 10)
        pb = self.endpoint.replace('/api/', '/pb/')
        _, body = self.request(pb, 200, self.cookie, b'\x1a\x08panel-20', True)
        self.assertIn(b'panel-20', body)
        self.assertNotIn(b'panel-19', body)
        self.assertNotIn(b'do-not-record', body)
        self.request('/api/admin/v1/AuthService/Logout', 200, self.cookie, '{}')
        self.request(pb, 401, self.cookie, b'', True)

    def test_heartbeat_loss_and_throttling_are_separate_from_bad_credentials(self):
        self.env.update(MOTEMQ_SERVER_KEEP_ALIVE='1', MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE='1')
        self.restart(False)
        self.admin()
        idle = self.connect(b'idle')
        self.connect(b'bad-password', password='dummy')
        self.connect(b'rate-limited', reason=0x97)
        self.assertEqual(receive(idle), (0xe0, b'\x8d\0'))
        page = self.wait_for_rows(3)
        self.assertEqual({r['kind']: int(r['value']) for r in page['alarms']},
                         {'auth_failure': 1, 'auth_throttled': 1, 'connection_lost': 1})
        self.assertEqual(page['quietSeconds'], 30)

    def test_history_capacity_in_order_of_closure(self):
        self.admin()
        first, pub, _ = self.backlog(b'first-ended')
        self.wait_for_rows(1, kind='backlog')
        self.disconnect(first)
        self.wait_for_rows(1, status='history')
        for batch in range(4):
            readers = []
            for n in range(50):
                sub = self.connect(f'batch-{batch}-{n:02}'.encode(), properties=b'\x21\0\1')
                self.subscribe(sub, b'local/jobs')
                readers.append(sub)
            for _ in range(9):
                self.publish(pub, b'task', topic=b'local/jobs')
            self.wait_for_rows(50, kind='backlog')
            for sub in readers:
                self.downlink(sub, b'task', topic=b'local/jobs')
                self.disconnect(sub)
            self.wait_for_rows(0, kind='backlog')
            page = self.alarms(status='history')
            self.assertEqual(page['total'], min(1 + (batch + 1) * 50, 200))
        limit = time.monotonic() + 3
        while self.alarms()['archiveState'] != 'saved':
            self.assertLess(time.monotonic(), limit)
            time.sleep(0.05)
        self.restart(True)
        self.assertEqual(self.alarms(status='history', query='first-ended')['total'], 0)
        latest = [row for page in range(1, 11)
                  for row in self.alarms(status='history', page=page)['alarms']]
        self.assertEqual(len({row['id'] for row in latest}), 200)
        self.assertTrue(all(row['clientId'].startswith('batch-3-') for row in latest[:50]))
        self.assertTrue(all(row['clientId'].startswith('batch-0-') for row in latest[-50:]))
