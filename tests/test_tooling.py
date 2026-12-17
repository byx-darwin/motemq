"""Regression checks for isolated browser evidence and benchmark reports."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import mqtt_observation as observation
from test_broker import BIN, ROOT


class Evidence(unittest.TestCase):
    def test_browser_runs_never_reuse_screenshot_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            original = root/'multi'/'overview.png'
            original.parent.mkdir()
            original.write_bytes(b'old')
            env = dict(os.environ, MOTEMQ_SCREENSHOT_ROOT=tmp)
            code = """import browser, json
print(json.dumps([browser.screenshot_directory(name)
                  for name in ('multi', 'diagnostic', 'compat/emqtt-311')]))"""
            command = [sys.executable, '-c', code]
            runs = []
            for _ in range(2):
                result = subprocess.run(command, env=env, cwd=ROOT/'tests', capture_output=True,
                                        text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                multi, diagnostic, compat = map(Path, json.loads(result.stdout))
                self.assertEqual(multi.parent.parent, root)
                self.assertEqual(diagnostic, multi.parent/'diagnostic')
                self.assertEqual(compat, multi.parent/'compat'/'emqtt-311')
                self.assertTrue(all(p.is_dir() for p in (multi, diagnostic, compat)))
                runs.append(multi)
            self.assertNotEqual(*runs)
            self.assertEqual(original.read_bytes(), b'old')

    def test_load_report_and_compatible_baseline(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)/'base'
            candidate = Path(tmp)/'candidate'
            cmd = [sys.executable, ROOT/'tests/mqtt_load.py', '--bin-dir', BIN,
                   '--clients', '4', '--pairs', '2', '--messages', '4', '--durable']

            def run(*args):
                return subprocess.run([*cmd, *args], capture_output=True, text=True, timeout=30)

            first = run('--report-dir', base)
            self.assertEqual(first.returncode, 0, first.stderr)
            result = json.loads(first.stdout)
            self.assertEqual(json.loads((base/'result.json').read_text()), result)
            status = json.loads((base/'status.json').read_text())
            self.assertEqual(status['state'], 'complete')
            meta = result['metadata']
            self.assertEqual(meta['run_id'], status['run_id'])
            self.assertEqual(meta['broker_sha256'], observation.sha256(BIN/'motemq-broker'))
            self.assertEqual(meta['workload']['publishers'], 2)
            self.assertEqual(meta['workload']['subscriber_protocol'], '3.1.1')
            self.assertNotIn(str(BIN), json.dumps(meta))
            self.assertTrue({'memory_bytes', 'cpu', 'logical_cpus', 'arch', 'os', 'storage'} <= meta['hardware'].keys())
            self.assertIn('filesystem', meta['hardware']['storage'])
            second = run('--report-dir', candidate, '--baseline', base)
            self.assertEqual(second.returncode, 0, second.stderr)
            new = json.loads(second.stdout)
            self.assertNotEqual(result['metadata']['run_id'], new['metadata']['run_id'])
            self.assertEqual(new['comparison']['baseline_id'], result['metadata']['run_id'])
            self.assertEqual(new['comparison']['rate']['baseline'], result['confirmed_per_second'])
            self.assertEqual(new['comparison']['puback_p99_ms']['current'], new['publish_ack_ms']['p99'])
            bad = run('--baseline', base, '--messages', '5')
            self.assertNotEqual(bad.returncode, 0)
            self.assertIn('workload', bad.stderr)
            self.assertNotEqual(run('--report-dir', base).returncode, 0)
            self.assertEqual(json.loads((base/'result.json').read_text()), result)
            with self.assertRaisesRegex(ValueError, 'runner'):
                observation.read_baseline(base, dict(meta, runner='fanout'))
            with self.assertRaisesRegex(ValueError, 'scripts'):
                observation.read_baseline(base, dict(meta, scripts={}))
            (base/'metadata.json').write_text(json.dumps(new['metadata']))
            with self.assertRaisesRegex(ValueError, 'different runs'):
                observation.read_baseline(base, meta)
            (base/'metadata.json').write_text(json.dumps(meta))
            (base/'status.json').write_text(json.dumps(dict(status, state='interrupted')))
            with self.assertRaisesRegex(ValueError, 'did not complete'):
                observation.read_baseline(base, meta)

    def test_fanout_compares_last_window_sample_and_handles_zero(self):
        meta = dict(run_id='one', broker_sha256='a' * 64, hardware={'arch': 'arm64'},
                    runner='fanout', workload={'qos': 1})
        old = dict(metadata=meta, publishes_per_second=10,
                   samples=[{'publish_ack_ms': {'p99': 3}}, {'publish_ack_ms': {'p99': 0}}])
        new = dict(old, metadata=dict(meta, hardware={'arch': 'x86_64'}), publishes_per_second=12)
        compared = observation.comparison(old, new)
        self.assertEqual(compared['rate']['change_percent'], 20)
        self.assertFalse(compared['hardware_matches'])
        self.assertIsNone(compared['puback_p99_ms']['change_percent'])

    def test_unavailable_hardware_probes_are_optional(self):
        with patch.object(observation, '_probe', return_value=b''), patch.object(observation, '_read', return_value=''):
            info = observation.hardware()
        self.assertIsNone(info['cpu'])
        self.assertIsNone(info['memory_bytes'])
        self.assertIsNone(info['storage']['filesystem'])
        self.assertIsNone(observation.hardware_matches(info, info))

    def test_failed_run_is_not_published_as_a_result(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp)/'report'
            args = argparse.Namespace(report_dir=dest, baseline=None, bin_dir=BIN, pairs=1)
            with self.assertRaisesRegex(RuntimeError, '0x97'):
                with observation.recording(args, 'load'):
                    raise RuntimeError('Unexpected PUBACK reason 0x97')
            status = json.loads((dest/'status.json').read_text())
            self.assertEqual(status['state'], 'failed')
            self.assertIn('0x97', status['detail'])
            self.assertFalse((dest/'result.json').exists())
