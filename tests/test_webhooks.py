"""Live MQTT 5, authenticated rule API, HTTP receivers and crash recovery."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import queue
import threading
import time
import unittest

import test_broker
import test_rules
from test_sessions import SessionFixture


class Receiver(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers['Content-Length']))
        self.server.events.put((self.path, self.headers, json.loads(body)))
        self.server.gate.wait(timeout=8)
        try:
            code = self.server.responses.get_nowait()
        except queue.Empty:
            code = 204
        self.send_response(code)
        if code == 302:
            self.send_header('Location', '/unexpected')
        self.end_headers()


def receiver(case, tls=None):
    server = ThreadingHTTPServer(('127.0.0.1', 0), Receiver)
    if tls:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
    server.events = queue.Queue()
    server.responses = queue.Queue()
    server.gate = threading.Event()
    server.gate.set()
    case.addCleanup(server.server_close)
    case.addCleanup(server.shutdown)
    case.addCleanup(server.gate.set)
    threading.Thread(target=server.serve_forever, kwargs={'poll_interval':0.05}, daemon=True).start()
    return server


@unittest.skipUnless(os.name == 'posix', 'requires local control socket')
class Webhooks(SessionFixture):
    request = test_broker.Broker.request
    login = test_broker.Broker.login
    api = test_rules.Rules.api
    admin = test_rules.Rules.admin
    call = test_rules.Rules.call
    save = test_rules.Rules.save
    definition = dict(test_rules.Rules.definition, target='', webhook='alerts')
    sample = b'{"id":"a","sensor":{"temp":32},"private":"not-forwarded"}'

    def setUp(self):
        self.configure()
        self.http = receiver(self)
        self.url = f'http://127.0.0.1:{self.http.server_port}/receive'
        self.env['MOTEMQ_WEBHOOKS'] = json.dumps({'alerts': dict(url=self.url, filter='local/#', token='private-token')})
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)
        self.server = self.admin()

    def history(self, status, count=1, timeout=5):
        until = time.monotonic() + timeout
        while True:
            data = self.call('ListDeliveries')['deliveries']
            if len(data) == count and (not count or data[0]['status'] == status):
                return data
            if time.monotonic() > until:
                self.fail('expected ' + status + ', observed ' + str(data[:2]))
            time.sleep(0.04)

    def test_projected_post_and_private_history(self):
        data = self.save()
        self.assertEqual(data['targets'], [{'name':'alerts', 'filter':'local/#'}])
        self.assertNotIn('private-token', str(data))
        self.assertNotIn('/receive', str(data))
        pub = self.connect(b'writer')
        self.publish(pub, b'{"sensor":{"temp":23}}', topic=b'local/a/reading')
        self.publish(pub, self.sample, topic=b'local/a/reading')
        path, headers, event = self.http.events.get(timeout=3)
        self.assertEqual((path, headers['Authorization']), ('/receive', 'Bearer private-token'))
        self.assertEqual(headers['Idempotency-Key'], event['id'])
        self.assertEqual((event['topic'], event['rule'], event['qos'], event['encoding']),
                         ('local/a/reading', 'heat', 1, 'utf8'))
        self.assertEqual(json.loads(event['payload']), {'temperature':32, 'device':'a'})
        self.assertNotIn('not-forwarded', str(event))
        row, = self.history('delivered')
        self.assertEqual((row['id'], row['attempts'], row['httpStatus']), (event['id'], 1, 204))
        self.assertNotIn('payload', row)
        self.assertNotIn('private', str(row))
        self.restart(True)
        self.assertEqual(self.history('delivered'), [row])
        self.assertTrue(self.http.events.empty())

    def raw(self):
        return self.save(path='', op='', operand='', fields={}, filter='local/in')['rules'][0]

    def test_slow_receiver_does_not_block_publish_or_duplicate_qos2_after_crash(self):
        from test_qos2 import QoS2
        from test_sessions import expiry
        self.http.gate.clear()
        self.raw()
        pub = self.connect(b'producer', properties=expiry(180))
        pub.settimeout(1.5)
        QoS2.publish2(self, pub, topic=b'local/in', payload=b'\xff\x00')
        original = self.http.events.get(timeout=2)[2]
        self.assertEqual((original['encoding'], original['payload']), ('base64', '/wA='))
        QoS2.publish2(self, pub, topic=b'local/in', dup=True)
        self.history('sending')
        self.restart(True)
        self.http.gate.set()
        pub = self.connect(b'producer', properties=expiry(180), present=True, clean=False)
        QoS2.publish2(self, pub, topic=b'local/in', dup=True)
        QoS2.release(self, pub)
        _, headers, retry = self.http.events.get(timeout=3)
        self.assertEqual(original, retry)
        self.assertEqual(headers['Idempotency-Key'], original['id'])
        delivered, = self.history('delivered')
        self.assertEqual(delivered['attempts'], 2)
        self.assertEqual(delivered['attemptResults'], ['interrupted','204'])
        self.assertTrue(self.http.events.empty())

    def test_backoff_exhaustion_and_permanent_errors(self):
        self.raw()
        pub = self.connect(b'producer')
        for code in (503, 429, 502):
            self.http.responses.put(code)
        self.publish(pub, b'value', topic=b'local/in')
        one = self.http.events.get(timeout=3)[2]
        first, = self.history('retrying')
        self.assertEqual((first['attempts'], first['httpStatus']), (1,503))
        self.assertEqual(int(first['nextAtMs']) - int(first['updatedAtMs']), 1000)
        second = self.http.events.get(timeout=3)[2]
        again, = self.history('retrying')
        self.assertEqual(int(again['nextAtMs']) - int(again['updatedAtMs']), 2000)
        third = self.http.events.get(timeout=4)[2]
        self.assertEqual([second, third], [one, one])
        final, = self.history('failed')
        self.assertEqual((final['httpStatus'], final['attempts']), (502,3))
        self.assertEqual(final['attemptResults'], ['503','429','502'])
        self.restart(True)
        self.assertEqual(self.history('failed'), [final])
        pub = self.connect(b'producer')
        for count, code in enumerate((302, 401), 2):
            self.http.responses.put(code)
            self.publish(pub, b'value', topic=b'local/in')
            self.assertEqual(self.http.events.get(timeout=2)[0], '/receive')
            latest = self.history('failed', count)[0]
            self.assertEqual((latest['httpStatus'],latest['attempts']), (code,1))
        self.assertTrue(self.http.events.empty())

    def test_disable_cancels_unstarted_retry_and_dry_run_never_posts(self):
        row = self.raw()
        trial = self.call('TestRule', definition=row['definition'], topic='local/in', payload='sample')
        self.assertEqual(trial, {'result':'matched','payload':'sample'})
        self.history('', 0)
        self.http.responses.put(500)
        self.publish(self.connect(b'producer'), b'actual', topic=b'local/in')
        self.assertEqual(self.http.events.get(timeout=2)[2]['payload'], 'actual')
        self.history('retrying')
        self.call('ChangeRule', name='heat', action='disable', expectedVersion=row['version'])
        canceled, = self.history('canceled')
        self.assertEqual((canceled['reason'],canceled['attempts']), ('rule',1))
        self.assertTrue(self.http.events.empty())

    def test_endpoint_scope_and_read_only_access(self):
        for update in (dict(webhook='absent'), dict(webhook=self.url), dict(filter='#'),
                       dict(filter='private/+/reading'), dict(target='local/hot')):
            self.save(status=400, **update)
        self.raw()
        self.stop(self.server)
        self.env.pop('MOTEMQ_ALLOW_RULE_WRITE')
        readonly = self.admin('READ')
        self.save(status=403)
        self.publish(self.connect(b'writer'), b'value', topic=b'local/in')
        self.history('delivered')
        _, body = self.request('/pb/admin/v1/RuleService/ListDeliveries', 200, self.cookie, b'', True)
        self.assertIn(b'delivered', body)
        self.assertNotIn(b'value', body)
        self.stop(readonly)
        self.env.pop('MOTEMQ_ALLOW_RULE_READ')
        self.start_admin()
        self.cookie = self.login()
        self.call('ListDeliveries', status=403)

    def test_endpoint_replacement_cannot_receive_previously_authorized_data(self):
        self.http.responses.put(503)
        row = self.raw()
        self.publish(self.connect(b'writer'), b'old', topic=b'local/in')
        self.http.events.get(timeout=2)
        self.history('retrying')
        self.env['MOTEMQ_WEBHOOKS'] = json.dumps({'alerts': dict(url=self.url+'2', filter='local/#')})
        self.restart(True)
        canceled, = self.history('canceled')
        self.assertEqual(canceled['reason'], 'endpoint')
        pub = self.connect(b'writer')
        self.publish(pub, b'inactive', topic=b'local/in')
        self.assertTrue(self.call()['rules'][0]['unavailable'])
        self.save(expected=row['version'], **row['definition'])
        self.publish(pub, b'new', topic=b'local/in')
        path, _, event = self.http.events.get(timeout=3)
        self.assertEqual((path,event['payload']), ('/receive2','new'))
        self.assertEqual(self.history('delivered',2)[1]['status'], 'canceled')

    def test_timeout_recovers_without_changing_the_id(self):
        self.raw()
        self.http.gate.clear()
        pub = self.connect(b'producer')
        self.publish(pub, b'value', topic=b'local/in')
        event = self.http.events.get(timeout=2)[2]
        row, = self.history('retrying',timeout=6)
        self.assertEqual((row['reason'],row['httpStatus']), ('timeout',0))
        self.http.gate.set()
        self.assertEqual(self.http.events.get(timeout=3)[2], event)
        self.assertEqual(self.history('delivered')[0]['attempts'], 2)

    def test_expiry_and_revocation_stop_retries(self):
        from test_auth import Auth
        self.raw()
        password = Auth.add(self, 'sensor')
        self.ctl('acl','sensor','allow:pub:local/in')
        writer = Auth.login(self, 'sensor', password, b'sensor')
        for _ in range(2):
            self.http.responses.put(503)
        self.publish(writer, b'first', topic=b'local/in')
        self.http.events.get(timeout=2)
        self.history('retrying')
        self.ctl('acl','sensor','deny:pub:local/in')
        self.assertEqual(self.history('canceled')[0]['reason'], 'policy')
        local = self.connect(b'producer')
        self.publish(local, b'second', props=b'\x02\0\0\0\1', topic=b'local/in')
        self.assertEqual(self.http.events.get(timeout=2)[2]['payload'],'second')
        self.assertEqual(self.history('expired', 2)[0]['attempts'],1)
        self.assertTrue(self.http.events.empty())

    def test_full_journal_rolls_back_mqtt_and_trims_completed_records(self):
        self.raw()
        pub = self.connect(b'producer')
        self.http.gate.clear()
        for n in range(64):
            self.publish(pub, str(n).encode(), topic=b'local/in')
        sub = self.connect(b'sub')
        self.subscribe(sub, b'local/in')
        self.publish(pub, b'reject', topic=b'local/in', reason=0x97)
        self.assert_no_delivery(sub)
        self.assertEqual(self.call()['rules'][0]['rejected'],'1')
        self.disconnect(sub)
        self.http.gate.set()
        def wait_delivered(count):
            deadline = time.monotonic()+10
            while time.monotonic() < deadline:
                rows = self.call('ListDeliveries')['deliveries']
                if len(rows)==count and all(r['status']=='delivered' for r in rows):
                    return rows
                time.sleep(0.06)
            self.fail('pending webhook deliveries did not complete')
        wait_delivered(64)
        for n in range(64,105):
            self.publish(pub, str(n).encode(), topic=b'local/in')
        rows = wait_delivered(100)
        self.assertEqual(sorted(int(self.http.events.get(timeout=2)[2]['payload']) for _ in range(105)),list(range(105)))
        self.assertTrue(self.http.events.empty())
        self.restart(True)
        self.assertEqual(wait_delivered(100), rows)

    def test_bad_configuration_refuses_startup_without_exposing_secrets(self):
        import subprocess
        self.stop(self.broker)
        for url in ('http://192.0.2.10/hook', 'file:///tmp/invalid', 'https://user:fake-pass@example.invalid/',
                    'https://example.invalid/test#fragment', 'invalid'):
            env = dict(self.env, MOTEMQ_WEBHOOKS=json.dumps({'test':dict(url=url, filter='local/#', token='private-token')}))
            result = subprocess.run([test_broker.BIN/'motemq-broker'], cwd=test_broker.ROOT, env=env,
                                    timeout=4, capture_output=True)
            self.assertNotEqual(result.returncode,0)
            self.assertNotIn(b'private-token',result.stderr+result.stdout)
            self.assertNotIn(b'fake-pass',result.stderr+result.stdout)

    def test_private_https_ca_is_scoped_to_one_destination(self):
        import ssl
        import tempfile
        from pathlib import Path
        from test_tls import certificates
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        pki = Path(folder.name)
        certificates(pki)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(pki/'broker.crt', pki/'broker.key')
        tls = receiver(self,ctx)
        self.env['MOTEMQ_WEBHOOKS'] = json.dumps({
            key:dict(url=f'https://127.0.0.1:{tls.server_port}/{key}', filter='local/#', caFile=str(pki/ca))
            for key,ca in [('alerts','root.crt'), ('untrusted','other.crt')]
        })
        self.restart(False)
        self.raw()
        self.save('other', path='', op='', operand='', fields={}, filter='local/in', webhook='untrusted')
        self.publish(self.connect(b'producer'), b'value', topic=b'local/in')
        self.assertEqual(tls.events.get(timeout=3)[0], '/alerts')
        rows = self.history('failed',2,timeout=8)
        self.assertEqual((rows[0]['reason'],rows[1]['status']), ('connection','delivered'))
        self.assertTrue(tls.events.empty())
