"""Inspect real MQTT subscriptions and manage them through the local control plane."""
import json
import os
import subprocess
import unittest

import test_broker
from test_broker import field, receive, send
from test_sessions import SessionFixture, expiry


@unittest.skipUnless(os.name == 'posix', 'local management uses Unix peer credentials')
class Subscriptions(SessionFixture):
    def control(self, *args, reject=False):
        result = subprocess.run([test_broker.BIN / 'motemqctl', 'subscriptions', *args],
                                env=self.env, capture_output=True, timeout=8)
        if reject:
            self.assertNotEqual(result.returncode, 0)
            return result.stderr.decode()
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_find_online_and_saved_subscriptions_by_literal_filter_group_client_and_qos(self):
        a = self.connect(b'line-A', properties=expiry(300))
        b = self.connect(b'line-B')
        self.subscribe(a, b'$share/ops/local/+')
        self.subscribe(a, b'local/#', qos=0, granted=0)
        self.subscribe(b, b'$share/ops2/local/+', qos=2, granted=2)
        self.disconnect(a)
        page = self.control('list')
        self.assertEqual((page['total'], page['page'], page['pageSize']), (3, 1, 20))
        self.assertEqual([item['clientId'] for item in page['subscriptions']], ['line-A', 'line-A', 'line-B'])
        saved, = self.control('list', '--group', 'ops')['subscriptions']
        self.assertEqual((saved['filter'], saved['qos'], saved['online']), ('$share/ops/local/+', 1, False))
        self.assertRegex(saved['subscriptionVersion'], '^[0-9a-f]{32}$')
        self.assertEqual(self.control('list', '--filter', 'local/+')['total'], 2)
        self.assertEqual(self.control('list', '--filter', 'local/data')['total'], 0)
        self.assertEqual(self.control('list', '--client', 'line-A', '--qos', '0')['total'], 1)
        self.assertEqual(self.control('list', '--group', 'ops', '--qos', '2')['total'], 0)
        self.control('list', '--qos', '3', reject=True)

    def version(self, client):
        raw = subprocess.check_output([test_broker.BIN / 'motemqctl', 'clients', 'get', client],
                                      env=self.env, timeout=8)
        return json.loads(raw)['client']['subscriptionVersion']

    def test_manage_online_qos_and_remove_saved_subscription_after_restart(self):
        source = self.connect(b'writer')
        reader = self.connect(b'reader', properties=expiry(300))
        name = 'local/+'
        first = self.version('reader')
        self.assertEqual(self.control('set', 'reader', first, name, '1')['result'], 'added')
        self.publish(source, b'real')
        send(reader, 0x40, self.downlink(reader, b'real')[0])
        self.assertIn('conflict', self.control('remove', 'reader', first, name, reject=True))
        updated = self.control('set', 'reader', self.version('reader'), name, '0')
        self.assertEqual(updated['result'], 'updated')
        self.assertEqual(self.control('list')['total'], 1)
        self.publish(source, b'latest')
        self.assertEqual(receive(reader), (0x30, field(b'local/data') + b'\0latest'))
        previous = self.version('reader')
        self.restart(True)
        row, = self.control('list')['subscriptions']
        self.assertEqual((row['online'], row['qos']), (False, 0))
        current = row['subscriptionVersion']
        self.assertIn('conflict', self.control('remove', 'reader', previous, name, reject=True))
        self.assertIn('offline', self.control('set', 'reader', current, name, '2', reject=True))
        self.assertEqual(self.control('remove', 'reader', current, name)['result'], 'removed')
        self.restart(True)
        reader = self.connect(b'reader', clean=False, present=True, properties=expiry(300))
        self.assertEqual(self.control('list')['total'], 0)
        self.publish(self.connect(b'writer'), b'gone')
        self.assert_no_delivery(reader)

    def test_acl_and_concurrent_device_changes_preserve_options_and_identifier(self):
        a = self.connect(b'station')
        first = self.version('station')
        for denied in ('private/#', '$share/ops/private/#'):
            self.assertIn('denied', self.control('set', 'station', first, denied, '1', reject=True))
        for bad in ('', 'local/#/x', '$share//local/#', 'local/' + 'a' * 507):
            self.assertIn('invalid', self.control('set', 'station', first, bad, '1', reject=True))
        self.assertIn('invalid', self.control('set', 'station', first, 'local/#', '3', reject=True))
        send(a, 0x82, b'\0\1\2\x0b\x2a' + field(b'local/data') + b'\x0d')
        self.assertEqual(receive(a), (0x90, b'\0\1\0\1'))
        self.assertIn('conflict', self.control('set', 'station', first, 'local/data', '0', reject=True))
        self.control('set', 'station', self.version('station'), 'local/data', '0')
        row, = self.control('list')['subscriptions']
        self.assertTrue(row['noLocal'] and row['retainAsPublished'])
        self.assertEqual((row['identifier'], row['qos']), (42, 0))
        self.publish(a, b'own')
        self.assert_no_delivery(a)
        self.publish(self.connect(b'writer'), b'new')
        self.assertEqual(receive(a), (0x30, field(b'local/data') + b'\2\x0b\x2anew'))

    def test_shared_removal_hands_off_only_unsent_work(self):
        a = self.connect(b'a', properties=b'\x21\0\1')
        b = self.connect(b'b')
        name = '$share/workers/local/+'
        self.control('set', 'a', self.version('a'), name, '1')
        source = self.connect(b'pub')
        self.publish(source, b'first')
        packet, _ = self.downlink(a, b'first')
        self.publish(source, b'pending')
        self.control('set', 'b', self.version('b'), name, '1')
        self.control('remove', 'a', self.version('a'), name)
        mid, _ = self.downlink(b, b'pending')
        send(b, 0x40, mid)
        send(a, 0x40, packet)
        self.assert_no_delivery(a)
        self.assert_no_delivery(b)

    def test_new_subscription_replays_retained_once_and_identical_set_is_a_noop(self):
        source = self.connect(b'writer')
        reader = self.connect(b'reader')
        send(source, 0x31, field(b'local/data') + b'\0saved')
        send(source, 0xc0, b'')
        self.assertEqual(receive(source), (0xd0, b''))
        self.control('set', 'reader', self.version('reader'), 'local/#', '1')
        self.assertEqual(receive(reader), (0x31, field(b'local/data') + b'\0saved'))
        version = self.version('reader')
        result = self.control('set', 'reader', version, 'local/#', '1')
        self.assertEqual(result['result'], 'unchanged')
        self.assertEqual(self.version('reader'), version)
        self.control('set', 'reader', version, 'local/#', '2')
        self.assert_no_delivery(reader)

    def test_paging_and_full_session_allows_replacement_but_rejects_new_filters(self):
        a = self.connect(b'room-1')
        b = self.connect(b'room-2')
        self.subscribe(a, b'local/start')
        for i in reversed(range(128)):
            self.subscribe(b, f'local/{i:03}'.encode())
        page = self.control('list', '--page', '2')
        self.assertEqual([r['filter'] for r in page['subscriptions']], [f'local/{i:03}' for i in range(19, 39)])
        last = self.control('list', '--page', '400')
        self.assertEqual((last['page'], last['total'], len(last['subscriptions'])), (7, 129, 9))
        version = self.version('room-2')
        self.assertIn('limit', self.control('set', 'room-2', version, 'local/new', '1', reject=True))
        self.control('set', 'room-2', version, 'local/000', '2')
        self.assertEqual(self.control('list', '--qos', '2')['total'], 1)

    def test_disconnect_and_resume_invalidates_operator_view(self):
        before = self.connect(b'live', properties=expiry(300))
        self.subscribe(before, b'local/#')
        old = self.version('live')
        self.disconnect(before)
        self.assertIn('conflict', self.control('remove', 'live', old, 'local/#', reject=True))
        offline = self.version('live')
        current = self.connect(b'live', clean=False, present=True, properties=expiry(300))
        self.assertIn('conflict', self.control('remove', 'live', offline, 'local/#', reject=True))
        self.assertEqual(self.control('list')['total'], 1)
        self.assert_no_delivery(current)
