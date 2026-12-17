"""Optional device example test. Run with paho-mqtt 2.1.0 after make build."""
import os
import secrets
import subprocess
import sys
import unittest

from test_broker import HOST, ROOT, field, ports, send, receive
from test_tls import TlsFixture


class DeviceExample(TlsFixture):
    def test_legacy_meter_over_device_tls_and_mqtt5_console(self):
        port = ports()[0]
        self.env['MOTEMQ_DEVICE_BIND'] = f'{HOST}:{port}'
        self.start_tls()
        password = secrets.token_hex(16)
        self.ctl('add', 'meter01', password=password.encode())
        self.ctl('acl', 'meter01', 'allow:pub:local/meter01/up', 'allow:sub:local/meter01/down')
        console = self.login(self.secure(), b'console')
        self.subscribe(console, b'local/meter01/up')
        env = {k: os.environ[k] for k in ('PATH', 'HOME') if k in os.environ}
        env['MOTEMQ_DEVICE_PASSWORD'] = password
        with subprocess.Popen([sys.executable, ROOT / 'examples/device_311.py', '--host', HOST,
                               '--port', port, '--ca', self.pki / 'root.crt'],
                              env=env, stdout=subprocess.PIPE, text=True) as meter:
            try:
                for expected in (b'{"temperature":24}', b'pong'):
                    kind, body = receive(console)
                    prefix = field(b'local/meter01/up')
                    self.assertEqual(kind, 0x32)
                    mid = body[len(prefix):len(prefix)+2]
                    self.assertEqual(body, prefix + mid + b'\0' + expected)
                    send(console, 0x40, mid)
                    if expected != b'pong':
                        self.publish(console, b'ping', topic=b'local/meter01/down')
                out, _ = meter.communicate(timeout=5)
                self.assertEqual(meter.returncode, 0)
                self.assertNotIn(password, out)
            finally:
                self.stop(meter)


if __name__ == '__main__':
    unittest.main()
