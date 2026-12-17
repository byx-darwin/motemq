"""Explicit MQTT client acceptance suite. The regular browser suite stays offline."""
import os
import platform
import shutil
import subprocess
import unittest

import browser_diagnostic

MQTTX_IMAGE = 'emqx/mqttx-cli:v1.13.3@sha256:b3c38bdc81c064ea795a937aeb799557941fe871908fb4092190ff68583ee6aa'
EMQTT_IMAGE = 'emqx/emqtt-bench:0.6.4@sha256:5bcf9f2720195b3ebd82e9aebbb08033281f30fdcd2e7b2c4fe0b7f573c91952'


def container(image):
    """Fetch the pinned image before launching Chrome or starting MQTT timeouts."""
    if not shutil.which('docker'):
        raise RuntimeError('Install Docker or specify a native client. See docs/mqtt-websocket.md')
    if subprocess.run(['docker', 'image', 'inspect', image], stdout=subprocess.DEVNULL,
                      stderr=subprocess.DEVNULL).returncode:
        subprocess.run(['docker', 'pull', image], check=True, timeout=300)
    linux = platform.system() == 'Linux'
    network = ['--network', 'host'] if linux else []
    return (['docker', 'run', '--pull=never', '--rm', '--init', *network],
            '127.0.0.1' if linux else 'host.docker.internal')


class MQTTX(browser_diagnostic.Diagnostic):
    def test_browser(self):
        if 'MOTEMQ_TEST_MQTTX' in os.environ:
            return self.run_diagnostic(mqttx=self.native('MOTEMQ_TEST_MQTTX'))
        docker, host = container(MQTTX_IMAGE)

        def mqttx(action, config):
            return [*docker, '-v', f'{config}:/options.json:ro', '--entrypoint', 'mqttx',
                    MQTTX_IMAGE, action, '--load-options', '/options.json']

        self.run_diagnostic(mqttx=mqttx, host=host)


class Emqtt(browser_diagnostic.Diagnostic):
    def test_browser(self):
        if 'MOTEMQ_TEST_EMQTT' in os.environ:
            return self.run_diagnostic(emqtt=self.native('MOTEMQ_TEST_EMQTT'))
        docker, host = container(EMQTT_IMAGE)

        def emqtt(mode, script):
            # Only the client library is used. Do not launch the benchmark entrypoint.
            return [*docker, '-v', f'{script}:/check.escript:ro', '--entrypoint', 'sh',
                    '-e', 'MOTEMQ_TEST_TCP', '-e', 'MOTEMQ_TEST_PASSWORD', '-e', 'MOTEMQ_TEST_PROTOCOL',
                    '-e', f'MOTEMQ_TEST_HOST={host}', '-e', 'ERL_CRASH_DUMP=/dev/null',
                    EMQTT_IMAGE, '-ec', 'exec /emqtt_bench/erts-*/bin/escript /check.escript "$1"',
                    'emqtt', mode]

        self.run_diagnostic(emqtt=emqtt)


class MQTTX311(MQTTX):
    protocol_level = 4


class Emqtt311(Emqtt):
    protocol_level = 4


if __name__ == '__main__':
    unittest.main()
