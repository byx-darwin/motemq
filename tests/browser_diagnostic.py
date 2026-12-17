"""The console is an independent MQTT 5 peer, including login and logout."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import unittest

import browser
import test_broker
from test_clients import ClientCLI
from test_broker import field, receive, send


class Diagnostic(ClientCLI, browser.MultiConsole):
    protocol_level = 5

    @staticmethod
    def native(variable):
        executable = shutil.which(os.environ[variable])
        if not executable:
            raise RuntimeError(f'{variable} must point to an executable')
        path = os.path.abspath(executable)
        if variable == 'MOTEMQ_TEST_MQTTX':
            return lambda action, config: [path, action, '--load-options', str(config)]
        return lambda mode, script: [path, str(script), mode]

    def mqttx_exchange(self, command, host, *, shared=False):
        """Run MQTTX CLI with temporary credentials outside its argv."""
        directory = tempfile.TemporaryDirectory(prefix='motemq-mqttx-')
        self.addCleanup(directory.cleanup)
        home = Path(directory.name)
        options = dict(protocol='mqtt', hostname=host, port=int(self.browser_env['MOTEMQ_TEST_TCP']),
                       mqttVersion=self.protocol_level, username='local', password=self.password, clean=True,
                       reconnectPeriod=0, keepalive=30)
        topic = '$share/console/local/#' if shared else 'local/room'
        config = home / 'options.json'
        config.write_text(json.dumps(dict(
            sub=dict(options, clientId='mqttx-sub', topic=[topic], qos=[1 if shared else 2],
                     format='hex', outputMode='clean'),
            pub=dict(options, clientId='mqttx-pub', topic='local/sensor', qos=1, message='{"temp":24}'),
        )))
        isolated = dict(cwd=home, env=dict(HOME=str(home), PATH=self.env['PATH']))
        output = home / 'received.json'
        with output.open('wb') as stream:
            subscriber = subprocess.Popen(command('sub', config), stdout=stream, **isolated)
        self.addCleanup(self.stop, subscriber)
        self.wait_for_subscriber(subscriber)
        if not shared:
            subprocess.run(command('pub', config), check=True, timeout=8,
                           stdout=subprocess.DEVNULL, **isolated)
        return subscriber, output

    def mqttx_packets(self, subscriber, output, count):
        # Clean mode writes a stream of multi-line JSON objects, one per delivery.
        decoder = json.JSONDecoder()

        def packets():
            rest = output.read_text().strip()
            while rest:
                message, end = decoder.raw_decode(rest)
                yield message
                rest = rest[end:].lstrip()

        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                if len(list(packets())) >= count:
                    break
            except json.JSONDecodeError:
                pass  # The subscriber may still be writing the last packet.
            self.assertIsNone(subscriber.poll(), 'MQTTX subscriber exited')
            time.sleep(.05)
        if count > 1:
            time.sleep(.2)  # Also catch duplicate deliveries from this batch.
        self.stop(subscriber)
        messages = list(packets())
        self.assertEqual(len(messages), count)
        return messages

    def wait_for_subscriber(self, subscriber):
        # The TLS peer and Chrome each have one subscription before the external client joins.
        deadline = time.monotonic() + 6
        while self.status()['subscriptions'] != 3:
            self.assertIsNone(subscriber.poll(), 'External subscriber exited')
            self.assertLess(time.monotonic(), deadline, 'External subscribe timed out')
            time.sleep(.05)
        self.check_protocol()

    def check_protocol(self):
        peers = {row["clientId"]: row["connection"]["protocolVersion"]
                 for row in self.clients("list", "online")["clients"]}
        self.assertEqual(peers["browser-check"], "5.0")
        external = [version for name, version in peers.items() if name in ("mqttx-sub", "emqtt-check")]
        self.assertEqual(external, ["3.1.1" if self.protocol_level == 4 else "5.0"])
        print("Verified external MQTT", external[0], "and browser MQTT 5.0", flush=True)

    def emqtt_exchange(self, command, mode):
        env = {key: os.environ[key] for key in ('HOME', 'PATH', 'ERL_LIBS') if key in os.environ}
        env.update(MOTEMQ_TEST_PROTOCOL=str(self.protocol_level), MOTEMQ_TEST_TCP=self.browser_env['MOTEMQ_TEST_TCP'],
                   MOTEMQ_TEST_PASSWORD=self.password, ERL_CRASH_DUMP=os.devnull)
        script = Path(__file__).with_name('diagnostic_emqtt.escript')
        client = subprocess.Popen(command(mode, script), env=env, cwd=test_broker.ROOT,
                                  text=True, stdout=subprocess.PIPE if mode == 'shared' else None)
        self.addCleanup(self.stop, client)
        return client

    def shared_jobs(self, peer, mqttx, emqtt, host):
        jobs = [f'local/jobs/{index}' for index in range(4)]
        if mqttx:
            worker, transcript = self.mqttx_exchange(mqttx, host, shared=True)
        else:
            worker = self.emqtt_exchange(emqtt, 'shared')
        with worker:
            try:
                if emqtt:
                    self.wait_for_subscriber(worker)
                for topic in jobs:
                    self.publish(peer, topic.encode(), topic=topic.encode())
                if mqttx:
                    packets = self.mqttx_packets(worker, transcript, 2)
                    for message in packets:
                        self.assertEqual(message['packet']['qos'], 1)
                        self.assertEqual(bytes.fromhex(message['payload']), message['topic'].encode())
                    received = [message['topic'] for message in packets]
                else:
                    output, _ = worker.communicate(timeout=7)
                    self.assertEqual(worker.returncode, 0)
                    received = [line[4:] for line in output.splitlines() if line.startswith('job:')]
            finally:
                self.stop(worker)
        self.assertIn(received, (jobs[::2], jobs[1::2]))
        print('Shared subscription verified, external client received', ', '.join(received), flush=True)
        return [job for job in jobs if job not in received]

    def test_browser(self):
        mqttx = 'MOTEMQ_TEST_MQTTX' in os.environ
        emqtt = 'MOTEMQ_TEST_EMQTT' in os.environ
        self.assertFalse(mqttx and emqtt, 'Use make test-compat to run both clients')
        self.run_diagnostic(mqttx=self.native('MOTEMQ_TEST_MQTTX') if mqttx else None,
                            emqtt=self.native('MOTEMQ_TEST_EMQTT') if emqtt else None)

    def run_diagnostic(self, *, mqttx=None, emqtt=None, host='127.0.0.1'):
        external = 'mqttx' if mqttx else 'emqtt' if emqtt else ''
        suite = 'compat/' + external + ('-311' if self.protocol_level == 4 else '') if external else 'diagnostic'
        required = {'from device', 'binary'}
        if external:
            required.add('shared')
            self.env['MOTEMQ_ALLOW_RULE_WRITE'] = '1'
        self.env['MOTEMQ_ALLOW_DIAGNOSTIC'] = '1'
        self.start_admin()
        peer = self.connect(b'external')
        topic = b'local/room'
        self.subscribe(peer, topic)
        env = {k: self.env[k] for k in ('PATH', 'HOME', 'MOTEMQ_API_PORT', 'MOTEMQ_ADMIN_PASSWORD')}
        with subprocess.Popen(
            ['node', 'apps/web/tests/diagnostic.cjs'], cwd=test_broker.ROOT,
            env={**self.browser_env, **env, 'MOTEMQ_TEST_CLIENT': external,
                 'MOTEMQ_TEST_SHOTS': browser.screenshot_directory(suite),
                 'MOTEMQ_TEST_PROTOCOL': str(self.protocol_level)},
            text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        ) as chrome:
            try:
                for line in chrome.stdout:
                    step = line.strip()
                    reply = 'ok'
                    if step == 'from device':
                        if mqttx:
                            exchange = self.mqttx_exchange(mqttx, host)
                        elif emqtt:
                            client = self.emqtt_exchange(emqtt, 'exchange')
                            self.wait_for_subscriber(client)
                        else:
                            self.publish(peer, b'{"temp":24}', topic=b'local/sensor')
                    elif step == 'legacy':
                        net = self.clients('get', 'browser-check')['client']['connection']
                        self.assertEqual((net['protocolVersion'], net['transport']), ('3.1.1', 'WS'))
                    elif step == 'binary':
                        if external:
                            path, headers, event = self.sink.events.get(timeout=4)
                            self.assertEqual((path, event['rule'], event['topic'], event['qos']),
                                             ('/hook', 'post', 'local/sensor', 1))
                            self.assertEqual(headers['Idempotency-Key'], event['id'])
                            self.assertEqual(json.loads(event['payload']), {'temperature':24})
                            self.assertTrue(self.sink.events.empty())
                            print(f'{external} MQTT publication delivered to local Webhook', flush=True)
                        pid, _ = self.downlink(peer, b'\x00\xff\x80', topic=topic)
                        send(peer, 0x40, pid)
                        if mqttx:
                            message, = self.mqttx_packets(*exchange, count=1)
                            self.assertEqual(message['topic'], 'local/room')
                            self.assertEqual(message['packet']['qos'], 2)
                            self.assertEqual(bytes.fromhex(message['payload']), bytes([0, 255, 128]))
                        elif emqtt:
                            self.assertEqual(client.wait(timeout=6), 0)
                    elif step == 'empty':
                        self.assertEqual(receive(peer), (0x30, field(topic)+b'\0'))
                    elif step == 'spaces':
                        pid, _ = self.downlink(peer, b' 42 ', topic=topic)
                        send(peer, 0x40, pid)
                    elif step == 'shared':
                        reply = json.dumps(self.shared_jobs(peer, mqttx, emqtt, host))
                    elif step == 'ban':
                        self.ctl('ban', 'browser-check')
                    elif step == 'unban':
                        self.ctl('unban', 'browser-check')
                    elif step == 'closed':
                        deadline = time.monotonic()+4
                        while self.status()['connections'] != 1 and time.monotonic() < deadline:
                            time.sleep(0.05)
                        snapshot = self.status()
                        self.assertEqual((snapshot['connections'], snapshot['subscriptions']), (1, 1))
                        self.assert_no_delivery(peer)
                    else:
                        self.fail('unexpected browser control')
                    required.discard(step)
                    chrome.stdin.write(reply + '\n')
                    chrome.stdin.flush()
                self.assertEqual(chrome.wait(timeout=6), 0)
                self.assertFalse(required, f'Missing client checks: {sorted(required)}')
            finally:
                if chrome.poll() is None:
                    chrome.terminate()


if __name__ == '__main__':
    unittest.main()
