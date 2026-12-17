"""Exercise the installed console against independent broker and API processes."""
import base64
from datetime import datetime, timezone
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import unittest

import test_broker
from test_tls import TlsFixture


@lru_cache(maxsize=1)
def screenshot_run():
    root = Path(os.environ.get('MOTEMQ_SCREENSHOT_ROOT') or test_broker.ROOT/'.local/browser')
    root.mkdir(parents=True, exist_ok=True)
    prefix = datetime.now(timezone.utc).strftime('run-%Y%m%dT%H%M%SZ-')
    directory = Path(tempfile.mkdtemp(prefix=prefix, dir=root.absolute()))
    print(f'Browser screenshots: {directory}', file=sys.stderr)
    return directory


def screenshot_directory(suite):
    directory = screenshot_run()/suite
    directory.mkdir(parents=True, exist_ok=False)
    return str(directory)


class Console(test_broker.BrokerFixture):
    transport = 'TCP'
    browser_env = {}

    def test_browser(self):
        if self.transport != 'TCP':
            self.env["MOTEMQ_ALLOW_RETAINED_READ"] = "1"
            self.env["MOTEMQ_ALLOW_RULE_READ"] = "1"
            self.env["MOTEMQ_ALLOW_MQTT_AUTH_READ"] = "1"
        if self.transport == 'mTLS':
            self.env["MOTEMQ_ALLOW_DIAGNOSTIC"] = "1"
        if self.transport == 'TLS':
            self.env["MOTEMQ_ALLOW_RETAINED_WRITE"] = "1"
            self.env["MOTEMQ_ALLOW_RULE_WRITE"] = "1"
            self.env["MOTEMQ_ALLOW_MQTT_AUTH_WRITE"] = "1"
        initial, rotated = secrets.token_hex(12), secrets.token_hex(12)
        self.start_admin()
        subscriber = self.connect(b'console-test-sub')
        publisher = self.connect(b'console-test-pub')
        self.subscribe(subscriber, b'$share/console/local/weather')
        message = test_broker.field(b'local/weather') + b'\0sample'
        test_broker.send(publisher, 0x31, message)
        self.assertEqual(test_broker.receive(subscriber), (0x30, message))
        with subprocess.Popen(
            ['node', 'apps/web/tests/console.cjs'], cwd=test_broker.ROOT,
            env={**self.browser_env, 'PATH': self.env['PATH'], 'HOME': self.env['HOME'],
                 'MOTEMQ_API_PORT': self.env['MOTEMQ_API_PORT'],
                 'MOTEMQ_TEST_SHOTS': screenshot_directory(
                     {'TCP': 'tcp', 'TLS': 'multi', 'mTLS': 'mtls'}[self.transport]),
                 'MOTEMQ_TEST_TRANSPORT': self.transport,
                 'MOTEMQ_TEST_INITIAL': initial, 'MOTEMQ_TEST_ROTATED': rotated,
                 'MOTEMQ_ADMIN_PASSWORD': self.env['MOTEMQ_ADMIN_PASSWORD']},
            text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        ) as browser:
            try:
                for line in browser.stdout:
                    if line.strip() == 'publish sample':
                        test_broker.send(publisher, 0x30, message)
                        self.assertEqual(test_broker.receive(subscriber), (0x30, message))
                    elif line.strip() == 'device overwrite':
                        updated = test_broker.field(b'local/weather') + b'\0\x08\x2a'
                        test_broker.send(publisher, 0x31, updated)
                        self.assertEqual(test_broker.receive(subscriber), (0x30, updated))
                    elif line.strip() == 'verify retained':
                        updated = test_broker.field(b'local/weather') + b'\0{"temp":24}'
                        self.assertEqual(test_broker.receive(subscriber), (0x30, updated))
                    elif line.strip() == 'verify cleared':
                        self.assertEqual(test_broker.receive(subscriber), (0x30, test_broker.field(b'local/weather') + b'\0'))
                    elif line.strip() == 'withhold acknowledgements':
                        delayed = self.connect(b'gateway-workshop-07', properties=b'\x21\0\1')
                        self.subscribe(delayed, b'local/readings/+')
                        topic = test_broker.field(b'local/readings/temperature')
                        for _ in range(10):
                            test_broker.send(publisher, 0x32, topic + b'\0\7\0private-reading')
                            self.assertEqual(test_broker.receive(publisher), (0x40, b'\0\7'))
                        kind, first = test_broker.receive(delayed)
                        self.assertEqual(kind, 0x32)
                    elif line.strip() == 'alarm sample':
                        failed = self.connect(b'rejected', password='wrong-test-password')
                        self.assertEqual(failed.recv(1), b'')
                        failed.close()
                    elif line.strip() == 'drain subscriber':
                        for i in range(10):
                            packet = first if not i else test_broker.receive(delayed)[1]
                            self.assertEqual(packet[:len(topic)], topic)
                            test_broker.send(delayed, 0x40, packet[len(topic):len(topic)+2])
                        test_broker.send(delayed, 0xc0, b'')
                        self.assertEqual(test_broker.receive(delayed), (0xd0, b''))
                    elif line.strip() == 'disconnect subscriber':
                        test_broker.send(delayed, 0xe0, b'')
                        self.assertEqual(delayed.recv(1), b'')
                        delayed.close()
                    elif line.strip() == 'verify webhook':
                        self.assertTrue(self.sink.events.empty())
                        for code in (400, 503, 204):
                            self.sink.responses.put(code)
                        for name in (b'a', b'b'):
                            sample = b'{"id":"'+name+b'","sensor":{"temp":32},"private":true}'
                            test_broker.send(publisher, 0x32, test_broker.field(b'local/'+name+b'/reading') + b'\0\7\0' + sample)
                            self.assertEqual(test_broker.receive(publisher), (0x40, b'\0\7'))
                            path, _, received = self.sink.events.get(timeout=3)
                            self.assertEqual(path, '/hook')
                            self.assertEqual(json.loads(received['payload']), {'device':name.decode(), 'temperature':32})
                        self.assertEqual(self.sink.events.get(timeout=4)[2], received)
                    elif line.strip() == 'verify rule':
                        probe = self.connect(b'rule-viewer')
                        self.subscribe(probe, b'local/hot')
                        sample = b'{"id":"a","sensor":{"temp":32},"private":true}'
                        test_broker.send(publisher, 0x32, test_broker.field(b'local/a/reading') + b'\0\7\0' + sample)
                        self.assertEqual(test_broker.receive(publisher), (0x40, b'\0\7'))
                        kind, body = test_broker.receive(probe)
                        topic = test_broker.field(b'local/hot')
                        self.assertEqual((kind, body[:len(topic)], body[len(topic)+2:]),
                                         (0x32, topic, b'\0{"device":"a","temperature":32}'))
                        test_broker.send(probe, 0x40, body[len(topic):len(topic)+2])
                        test_broker.send(probe, 0xe0, b'\0\5\x11\0\0\0\0')
                        self.assertEqual(probe.recv(1), b'')
                        probe.close()
                    elif line.strip() == 'prepare clients':
                        target = self.connect(b'edge-gateway-01')
                        self.subscribe(target, b'local/line/+/status')
                        saved = self.connect(b'sensor-offline')
                        self.subscribe(saved, b'local/reports')
                        test_broker.send(saved, 0xe0, b'')
                        self.assertEqual(saved.recv(1), b'')
                        saved.close()
                    elif line.strip() in ('verify subscription', 'verify replacement'):
                        topic = test_broker.field(b'local/report')
                        test_broker.send(publisher, 0x32, topic + b'\0\7\0payload')
                        self.assertEqual(test_broker.receive(publisher), (0x40, b'\0\7'))
                        if line.strip() == 'verify subscription':
                            kind, packet = test_broker.receive(target)
                            self.assertEqual((kind, packet[:len(topic)], packet[len(topic)+2:]), (0x32, topic, b'\0payload'))
                            test_broker.send(target, 0x40, packet[len(topic):len(topic)+2])
                        else:
                            self.assertEqual(test_broker.receive(target), (0x30, topic + b'\0payload'))
                    elif line.strip() == 'reconnect target':
                        test_broker.send(target, 0xe0, b'')
                        self.assertEqual(target.recv(1), b'')
                        target.close()
                        target = self.login(self.secure(), b'edge-gateway-01', resume=True)
                    elif line.strip() == 'verify new connection':
                        test_broker.send(target, 0xc0, b'')
                        self.assertEqual(test_broker.receive(target), (0xd0, b''))
                    elif line.strip() == 'check kick':
                        self.assertEqual(test_broker.receive(target), (0xe0, b'\x98\0'))
                        self.assertEqual(target.recv(1), b'')
                        target.close()
                    elif line.strip() == 'check new account':
                        check = self.login(self.secure(), b'panel-01', 'line-reader', initial.encode())
                        self.subscribe(check, b'line/+', granted=0x87)
                    elif line.strip() == 'check rules':
                        self.subscribe(check, b'line/private', granted=0x87)
                        self.subscribe(check, b'line/+')
                    elif line.strip() == 'cli policy change':
                        self.ctl('ban', 'obsolete-panel')
                    elif line.strip() == 'check reset':
                        self.assertEqual(test_broker.receive(check), (0xe0, b'\x87\0'))
                        self.login(self.secure(), b'panel-01', 'line-reader', initial.encode(), reason=0x86)
                        check = self.login(self.secure(), b'panel-01', 'line-reader', rotated.encode())
                    elif line.strip() == 'check ban':
                        self.assertEqual(test_broker.receive(check), (0xe0, b'\x87\0'))
                        self.login(self.secure(), b'panel-01', 'line-reader', rotated.encode(), reason=0x8a)
                    elif line.strip() == 'check unban':
                        check = self.login(self.secure(), b'panel-01', 'line-reader', rotated.encode())
                    elif line.strip() == 'check disable':
                        self.assertEqual(test_broker.receive(check), (0xe0, b'\x87\0'))
                        self.login(self.secure(), b'panel-01', 'line-reader', rotated.encode(), reason=0x86)
                    elif line.strip() == 'check clear':
                        self.assertEqual(self.ctl('list')['users']['line-reader']['rules'], [])
                        check = self.login(self.secure(), b'panel-01', 'line-reader', rotated.encode())
                        self.subscribe(check, b'line/+', granted=0x87)
                        self.disconnect(check)
                    elif line.strip() == 'stop broker':
                        self.stop(self.broker)
                    elif line.strip() == 'restart broker':
                        self.broker = self.start('motemq-broker')
                        self.wait_for(self.broker, self.address)
                    else:
                        self.fail('Unexpected browser command')
                    browser.stdin.write('ok\n')
                    browser.stdin.flush()
                self.assertEqual(browser.wait(timeout=5), 0)
            finally:
                if browser.poll() is None:
                    browser.terminate()


class MutualConsole(TlsFixture, Console):
    transport = 'mTLS'

    def setUp(self):
        super().setUp()
        self.env["MOTEMQ_SERVER_KEEP_ALIVE"] = "0"
        self.start_bound_client()

    def connect(self, client):
        return self.login(self.secure('reader'), client)


class MultiConsole(TlsFixture, Console):
    transport = 'TLS'

    def setUp(self):
        super().setUp()
        from test_webhooks import receiver
        self.sink = receiver(self)
        self.env['MOTEMQ_WEBHOOKS'] = json.dumps({
            'alerts': dict(url=f'http://127.0.0.1:{self.sink.server_port}/hook', filter='local/#')
        })
        tcp, ws, wss = test_broker.ports()
        self.env.update(MOTEMQ_ALLOW_CLIENT_KICK="1", MOTEMQ_ALLOW_SUBSCRIPTION_WRITE="1",
                         MOTEMQ_LIMIT_CONNECTIONS="128", MOTEMQ_LIMIT_CONNECT_PER_SECOND="30",
                        MOTEMQ_LIMIT_PUBLISH_PER_SECOND="500", MOTEMQ_LIMIT_ACCOUNT_PUBLISH_PER_SECOND="60",
                        MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE="5",
                        MOTEMQ_SERVER_KEEP_ALIVE="45", MOTEMQ_TCP_PORT=tcp, MOTEMQ_WS_PORT=ws, MOTEMQ_WSS_PORT=wss)
        # Trust only this temporary test key in the isolated Chromium instance.
        pubkey = subprocess.check_output(['openssl', 'x509', '-in', self.pki / 'broker.crt',
                                          '-noout', '-pubkey'])
        der = subprocess.check_output(['openssl', 'pkey', '-pubin', '-outform', 'DER'], input=pubkey)
        self.browser_env = dict(MOTEMQ_TEST_WS=ws, MOTEMQ_TEST_WSS=wss,
                                MOTEMQ_TEST_TCP=tcp, MOTEMQ_TEST_PASSWORD=self.password,
                                MOTEMQ_TEST_SPKI=base64.b64encode(hashlib.sha256(der).digest()).decode())
        self.start_tls()

    def connect(self, client):
        return self.login(self.secure(), client)


if __name__ == '__main__':
    unittest.main()
