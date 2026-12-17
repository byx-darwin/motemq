"""Offline checks for the project guidance, with no actual make recipes run."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1]/'scripts/check_guides.py'


class GuideChecks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for folder in ('scripts', 'docs/agents', 'tests'):
            (self.root/folder).mkdir(parents=True)
        (self.root/'scripts/check_guides.py').write_bytes(SCRIPT.read_bytes())
        self.put('AGENTS.md', '[入口](docs/agents/verification.md)')
        self.put('README.md', '[链接](docs/%E6%96%87.md#章) [外部](https://example.org/) `make test-demo`')
        self.put('docs/文.md', '# 章')
        self.put('docs/agents/verification.md',
                 '[根](../../AGENTS.md)\n`PYTHONPATH=tests python3 -m unittest -v test_demo.Demo.test_case`')
        self.put('tests/test_demo.py', "raise RuntimeError('never import')\nclass Demo:\n    def test_case(self): pass\n")
        self.put('Makefile', '.PHONY: test-demo\ntest-demo:\n\tpython3 -m unittest discover -s tests -p \'test_demo.py\'\n'
                 '\tpython3 tests/test_demo.py\n\ttouch executed\n')

    def put(self, name, data):
        (self.root/name).write_text(data, encoding='utf-8')

    def check(self, status):
        result = subprocess.run([sys.executable, '-I', '-B', self.root/'scripts/check_guides.py'],
                                cwd=self.root/'tests', capture_output=True, text=True, timeout=8)
        self.assertEqual(result.returncode, status, result.stdout + result.stderr)
        self.assertFalse((self.root/'executed').exists())
        self.assertFalse((self.root/'tests/executed').exists())
        return result.stdout + result.stderr

    def test_offline_repeated_run(self):
        self.assertEqual(self.check(0), self.check(0))
        self.assertFalse(list(self.root.rglob('__pycache__')))

    def test_missing_targets_and_links_are_reported_together(self):
        self.put('Makefile', '.PHONY: test-demo\n')
        self.put('AGENTS.md', '[失效](missing.md)\n[越界](../outside)\n')
        output = self.check(1)
        for token in ('README.md:1', 'test-demo', 'AGENTS.md:1', 'missing.md', 'AGENTS.md:2'):
            self.assertIn(token, output)

    def test_test_entry_drift_and_recovery(self):
        module = self.root/'tests/test_demo.py'
        original = module.read_bytes()
        module.unlink()
        output = self.check(1)
        self.assertIn('Makefile:3', output)
        self.assertIn('Makefile:4', output)
        self.assertIn('verification.md:2', output)
        module.write_bytes(original.replace(b'test_case', b'test_other'))
        self.assertIn('test_demo.Demo.test_case', self.check(1))
        module.write_bytes(original)
        self.check(0)

    def test_filtered_discovery_cannot_silently_drop_existing_tests(self):
        self.put('tests/test_broker.py', '')
        self.put('Makefile', "test-demo:\n\tpython3 -m unittest discover -s tests -p 'test_demo.py'\n"
                 "test-mqtt:\n\tpython3 -m unittest discover -s tests -p 'test_[aeklmpqrstuvw]*.py'\n")
        self.put('tests/test_shared.py', '')
        self.assertIn('test_broker.py', self.check(1))
        self.put('Makefile', 'PYTHON_TESTS = python3 -m unittest discover -v -s tests\n'
                 'test-demo:\n\ttouch executed\ntest-mqtt:\n\tMOTEMQ_LONG_TESTS=1 $(PYTHON_TESTS)\n')
        self.check(0)

    def test_missing_guide_and_private_path(self):
        (self.root/'AGENTS.md').unlink()
        self.put('docs/agents/verification.md', '[目录](../../tests)\n[私有](../../.local/dev.json)')
        output = self.check(1)
        self.assertIn('AGENTS.md', output)
        self.assertIn('verification.md:2', output)

    def test_missing_discovery_and_malformed_command(self):
        self.put('Makefile', "test-demo:\n\tpython3 -m unittest discover -s tests -p\n"
                 "test: test-demo\n\tpython3 tests/test_demo.py\n")
        output = self.check(1)
        self.assertIn('Makefile:2', output)
        self.assertIn('Makefile test ', output)
        self.assertNotIn('Traceback', output)
