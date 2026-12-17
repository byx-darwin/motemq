"""Exercise the isolated load runner using the same real broker as the wire tests."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

from test_broker import BIN, ROOT


class Load(unittest.TestCase):
    @unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'requires RSS and write counters')
    def test_durable_pairs_soak_verifies_rounds_and_cooldown(self):
        with tempfile.TemporaryDirectory() as root:
            report = Path(root)/'soak'
            cmd = [sys.executable, ROOT/'tests/mqtt_load.py', '--bin-dir', BIN,
                   '--clients', '8', '--pairs', '4', '--messages', '8', '--disk-io',
                   '--seconds', '1', '--cooldown', '1', '--report-dir', report]
            invalid = subprocess.run(cmd, capture_output=True, timeout=10)
            self.assertEqual(invalid.returncode, 2)
            self.assertFalse(report.exists())
            p = subprocess.run([*cmd, '--durable'], capture_output=True, timeout=20)
            self.assertEqual(p.returncode, 0, p.stderr)
            result = json.loads(p.stdout)
            samples = [json.loads(line)['sample'] for line in (report/'samples.jsonl').read_text().splitlines()]
            self.assertGreater(len(samples), 1)
            self.assertEqual(result['rounds'], len(samples))
            self.assertEqual(result['verified'], 32 * len(samples))
            self.assertEqual(result['messages_per_pair'], 8 * len(samples))
            self.assertEqual(result['occupied_after'], 0)
            self.assertGreater(result['idle_rss_kib'], 0)
            self.assertGreater(result['disconnected_rss_kib'], 0)
            self.assertGreaterEqual(result['confirmed_seconds'], 1)
            self.assertEqual([s['verified'] for s in samples], list(range(32, result['verified'] + 1, 32)))
            self.assertTrue(all(s['pending'] == 0 and s['rss_kib'] > 0 for s in samples))
            self.assertEqual(result['publish_ack_ms']['max'], max(s['publish_ack_ms']['max'] for s in samples))
            self.assertEqual(result['sampled_peak_rss_kib'], max(s['peak_rss_kib'] for s in samples))

    def test_full_receive_window_and_short_final_burst(self):
        args = [sys.executable, ROOT/'tests/mqtt_fanout.py', '--bin-dir', BIN,
                '--workers', '8', '--subscribers', '2', '--ack-barrier',
                '--messages', '67', '--payload-bytes', '512',
                '--durable', '--window']
        result = subprocess.run([*args, '32'], timeout=40, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        run = json.loads(result.stdout)
        self.assertEqual((run['window'], run['verified'], run['dropped']), (32, 201, 0))
        self.assertTrue(run['ack_barrier'])
        self.assertEqual(run['samples'][0]['storage']['pendingDeliveries'], 0)
        invalid = subprocess.run([*args, '33'], timeout=10, capture_output=True, text=True)
        self.assertEqual(invalid.returncode, 2)
        self.assertIn('1..32 messages per window', invalid.stderr)

    @unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'requires process I/O counters')
    def test_large_fanout_verifies_every_copy_and_counts_actual_payload_bytes(self):
        result = subprocess.run(
            [sys.executable, ROOT/'tests/mqtt_fanout.py', '--bin-dir', BIN,
             '--subscribers', '8', '--messages', '16', '--window', '4',
             '--payload-bytes', '24576', '--durable', '--disk-io'],
            cwd=ROOT, timeout=40, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        run = json.loads(result.stdout)
        self.assertEqual((run['verified'], run['payload_bytes'], run['dropped']), (128, 24576, 0))
        self.assertEqual(run['written_per_payload_byte'], round(run['written_bytes'] / (128 * 24576), 3))
        sample = run['samples'][0]
        self.assertGreater(sample['publish_ack_ms']['first'], 0)
        self.assertLessEqual(sample['publish_ack_ms']['first'], sample['window_ms']['first'])
        self.assertLessEqual(sample['window_ms']['first'], sample['window_ms']['p99'])

    @unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'requires SIGTERM and ps')
    def test_stopped_soak_retains_samples_without_marking_success(self):
        with tempfile.TemporaryDirectory() as root:
            report = Path(root) / 'run'
            command = [sys.executable, ROOT/'tests/mqtt_fanout.py', '--bin-dir', BIN,
                       '--subscribers', '1', '--messages', '2', '--seconds', '60',
                       '--rate', '4', '--report-dir', report]
            with subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) as runner:
                try:
                    deadline = time.monotonic() + 12
                    while not (report/'samples.jsonl').exists():
                        self.assertIsNone(runner.poll())
                        self.assertLess(time.monotonic(), deadline)
                        time.sleep(.03)
                finally:
                    runner.terminate()
                    runner.communicate(timeout=15)
                self.assertNotEqual(runner.returncode, 0)
            status = json.loads((report/'status.json').read_text())
            self.assertEqual(status['state'], 'interrupted')
            self.assertEqual(status['run_id'], json.loads((report/'metadata.json').read_text())['run_id'])
            self.assertGreaterEqual(status['verified'], 2)
            self.assertFalse((report/'result.json').exists())

    @unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'requires process I/O counters')
    def test_soak_keeps_progress_and_reports_broker_write_cost(self):
        with tempfile.TemporaryDirectory() as root:
            report = Path(root) / 'run'
            command = [sys.executable, ROOT/'tests/mqtt_fanout.py', '--bin-dir', BIN,
                       '--durable', '--workers', '3', '--subscribers', '1', '--messages', '17',
                       '--hold-first', '--disk-io', '--rate', '32', '--report-dir', report]
            result = subprocess.run(command, cwd=ROOT, timeout=40, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            run = json.loads(result.stdout)
            self.assertEqual(json.loads((report/'result.json').read_text()), run)
            status = json.loads((report/'status.json').read_text())
            self.assertEqual((status['state'], status['verified']), ('complete', 34))
            meta = json.loads((report/'metadata.json').read_text())
            self.assertEqual(meta, run['metadata'])
            self.assertEqual(meta['workload']['held_worker_protocol'], '5.0')
            self.assertEqual(meta['workload']['clients'], 5)
            self.assertEqual(meta['workload']['qos'], 1)
            self.assertEqual(meta['runner'], 'fanout')
            self.assertEqual(run['held_rounds'], 1)
            self.assertGreaterEqual(run['active_seconds'], 0.5)
            self.assertEqual(status['rate'], 32)
            self.assertEqual(run['samples'][0]['written_bytes'], run['written_bytes'])
            self.assertGreaterEqual(run['written_bytes'], 0)
            self.assertEqual(run['written_per_payload_byte'], round(run['written_bytes'] / (34 * 32), 3))
            failed = subprocess.run(command, cwd=ROOT, timeout=10, capture_output=True)
            self.assertNotEqual(failed.returncode, 0)
            self.assertEqual(json.loads((report/'result.json').read_text()), run)

    @unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'requires ps with RSS in KiB')
    def test_fanout_checks_each_copy_and_balances_shared_workers(self):
        for workers, subscribers in [(5, 0), (0, 5), (5, 2)]:
            with self.subTest(workers=workers, subscribers=subscribers):
                result = subprocess.run(
                    [sys.executable, ROOT/'tests/mqtt_fanout.py', '--bin-dir', BIN,
                     '--workers', str(workers), '--subscribers', str(subscribers),
                     '--messages', '37', '--durable'],
                    cwd=ROOT, timeout=40, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                run = json.loads(result.stdout)
                self.assertEqual(run['verified'], 37 * (subscribers + bool(workers)))
                self.assertEqual(run['published'], 37)
                self.assertEqual((run['dropped'], run['occupied_after']), (0, 0))
                storage = run['samples'][-1]['storage']
                self.assertEqual(storage['pendingDeliveries'], 0)
                self.assertGreater(storage['commits'], 0)
                self.assertGreater(storage['writeBufferBytes'], 0)
                if workers:
                    self.assertEqual((run['worker_min'], run['worker_max']), (7, 8))

    @unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'requires ps with RSS in KiB')
    def test_tls_capacity_uses_verified_tls_and_resumes_durable_peers(self):
        result = subprocess.run(
            [sys.executable, ROOT/'tests/mqtt_load.py', '--bin-dir', BIN, '--tls', '--capacity',
             '--clients', '24', '--pairs', '12', '--messages', '3', '--durable'],
            cwd=ROOT, timeout=45, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        run = json.loads(result.stdout)
        self.assertIn(run['tls_version'], ('TLSv1.2', 'TLSv1.3'))
        self.assertEqual((run['resumed'], run['rejected_extra'], run['verified']), (12, 2, 36))
        self.assertEqual(run['occupied_after'], 0)
        self.assertGreater(run['subscribe_seconds'], 0)

    @unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'requires ps with RSS in KiB')
    def test_capacity_rejects_extra_socket_and_releases_every_slot_twice(self):
        result = subprocess.run(
            [sys.executable, ROOT/'tests/mqtt_load.py', '--bin-dir', BIN, '--capacity',
             '--clients', '24', '--pairs', '12', '--messages', '3'],
            cwd=ROOT, timeout=40, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        run = json.loads(result.stdout)
        self.assertEqual((run['connections'], run['reconnected'], run['verified']), (24, 24, 36))
        self.assertEqual((run['rejected_extra'], run['occupied_after']), (2, 0))
        self.assertEqual(set(run['broker_rss_kib']),
                         {'ready', 'connected', 'subscribed', 'delivered', 'released',
                          'reconnected', 'finished'})
        self.assertTrue(all(x > 0 for x in run['broker_rss_kib'].values()))

    def test_persistent_subscribers_resume_after_all_acknowledgements(self):
        result = subprocess.run(
            [sys.executable, ROOT/'tests/mqtt_load.py', '--bin-dir', BIN, '--durable',
             '--clients', '16', '--pairs', '8', '--messages', '6', '--reconnect'],
            cwd=ROOT, timeout=40, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        run = json.loads(result.stdout)
        self.assertEqual((run['durable'], run['resumed'], run['verified']), (True, 8, 48))
        self.assertGreater(run['sync_commits'], 0)
        for key in ('p50', 'p95', 'p99'):
            self.assertGreater(run['publish_ack_ms'][key], 0)
            self.assertLessEqual(run['publish_ack_ms'][key], run['delivery_ms'][key])
        self.assertGreater(run['confirmed_per_second'], 0)
        self.assertLessEqual(run['confirmed_per_second'], run['messages_per_second'])

    @unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'process disk counters unavailable')
    def test_durable_publication_costs_exclude_connection_setup(self):
        raw = subprocess.check_output(
            [sys.executable, ROOT/'tests/mqtt_load.py', '--bin-dir', BIN, '--durable',
             '--clients', '16', '--pairs', '8', '--messages', '6', '--disk-io'],
            cwd=ROOT, timeout=40)
        run = json.loads(raw)
        self.assertEqual(run['verified'], 48)
        self.assertTrue(run['metadata']['workload']['disk_io'])
        self.assertGreaterEqual(run['written_bytes'], 0)
        self.assertGreater(run['finished_rss_kib'], 0)
        self.assertGreaterEqual(run['sampled_peak_rss_kib'], run['finished_rss_kib'])
        self.assertEqual(run['publish_ack_ms']['p99_9'], run['publish_ack_ms']['max'])

    def test_tail_uses_nearest_rank(self):
        from mqtt_load import latency
        result = latency([1.0, .5] + [.001] * 998)
        self.assertEqual((result['p99'], result['p99_9'], result['max']), (1, 500, 1000))

    def test_soak_histogram_weights_packets_and_keeps_maximum(self):
        from mqtt_load import Histogram
        h = Histogram()
        h.add([.001] * 998)
        h.add([.123454, .900001])
        self.assertEqual(h.summary(), dict(p50=1, p95=1, p99=1, p99_9=123.45, max=900.001))

    def test_mixed_clients_account_for_every_real_delivery(self):
        for qos, pattern in [(1, 'exact'), (0, 'wildcard'), (1, 'middle')]:
            result = subprocess.run(
                [sys.executable, ROOT/'tests/mqtt_load.py', '--bin-dir', BIN,
                 '--clients', '12', '--pairs', '3', '--messages', '8',
                 '--pattern', pattern, '--qos', str(qos), '--reconnect'],
                cwd=ROOT, timeout=30, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            run = json.loads(result.stdout)
            self.assertEqual((run['connections'], run['subscriptions']), (12, 9))
            self.assertEqual((run['published'], run['delivered'], run['verified'], run['dropped']),
                             (24, 24, 24, 0))
            self.assertEqual((run['qos'], run['pattern']), (qos, pattern))
            self.assertEqual(run['reconnected'], 12)
            self.assertGreater(run['reconnect_seconds'], 0)
            self.assertGreater(run['messages_per_second'], 0)
            self.assertLessEqual(run['delivery_ms']['p50'], run['delivery_ms']['p99'])
