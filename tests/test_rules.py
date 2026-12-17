"""Rule management, previews and actual MQTT 5 downlink behaviour."""
import json
import os
import unittest

import test_broker
from test_broker import field, receive, send
from test_sessions import SessionFixture, expiry, publish_frame


@unittest.skipUnless(os.name == 'posix', 'requires local control socket')
class Rules(SessionFixture):
    request = test_broker.Broker.request
    login = test_broker.Broker.login
    api = '/api/admin/v1/RuleService/'
    definition = dict(enabled=True, filter='local/+/reading', target='local/hot',
                      path='sensor.temp', op='gt', operand='30',
                      fields={'device':'id', 'temperature':'sensor.temp'})

    def admin(self, mode='WRITE'):
        self.env['MOTEMQ_ALLOW_RULE_' + mode] = '1'
        server = self.start_admin()
        self.cookie = self.login()
        return server

    def call(self, method='ListRules', status=200, **params):
        headers, body = self.request(self.api + method, status, self.cookie, json.dumps(params))
        if status == 200:
            self.assertEqual(headers.getheader('Cache-Control'), 'no-store')
            return json.loads(body)['data']

    def save(self, name='heat', expected='new', status=200, **updates):
        return self.call('ChangeRule', status, name=name, expectedVersion=expected,
                         action='save', definition={**self.definition, **updates})

    def test_versioned_lifecycle_persists_without_enabling_anonymous_management(self):
        server = self.admin()
        self.request(self.api+'ListRules', 401, data='{}')
        self.request(self.api+'ChangeRule', 403, self.cookie, '{}', extra={'Origin':'https://other.invalid'})
        self.assertEqual(self.call()['rules'], [])
        row, = self.save()['rules']
        self.assertEqual((row['name'], row['definition']), ('heat', self.definition))
        self.assertRegex(row['version'], '^[0-9a-f]{32}$')
        self.save(status=409)
        updated, = self.save(expected=row['version'], operand='27')['rules']
        self.call('ChangeRule', 409, name='heat', action='delete', expectedVersion=row['version'])
        paused, = self.call('ChangeRule', name='heat', action='disable', expectedVersion=updated['version'])['rules']
        self.restart(True)
        self.assertEqual(self.call()['rules'], [paused])
        self.assertFalse(paused['definition']['enabled'])
        self.assertEqual(paused['definition']['operand'], '27')
        self.stop(server)
        self.env.pop('MOTEMQ_ALLOW_RULE_WRITE')
        reader = self.admin('READ')
        self.assertEqual(self.call()['rules'], [paused])
        self.save(status=403)
        self.stop(reader)
        self.env.pop('MOTEMQ_ALLOW_RULE_READ')
        closed = self.start_admin()
        self.cookie = self.login()
        self.call(status=403)
        self.stop(closed)
        self.admin()
        live, = self.call('ChangeRule', name='heat', action='enable', expectedVersion=paused['version'])['rules']
        self.assertTrue(live['definition']['enabled'])
        self.assertEqual(self.call('ChangeRule', name='heat', action='delete', expectedVersion=live['version'])['rules'], [])
        self.restart(False)
        self.assertEqual(self.call()['rules'], [])

    def test_wildcard_predicate_and_field_projection_republish_once(self):
        self.admin()
        self.save()
        self.save('chain', filter='local/hot', target='local/again', path='', op='', operand='', fields={})
        source = self.connect(b'sensor')
        reader = self.connect(b'sink')
        self.subscribe(reader, b'local/#')
        payload = b'{"id":"a","sensor":{"temp":32},"secret":"not-forwarded"}'
        self.publish(source, payload, topic=b'local/a/reading')
        mid, _ = self.downlink(reader, payload, topic=b'local/a/reading')
        send(reader, 0x40, mid)
        mid, _ = self.downlink(reader, b'{"device":"a","temperature":32}', topic=b'local/hot')
        send(reader, 0x40, mid)
        for data in (b'{', b'{"sensor":{"temp":30}}', b'{"sensor":{"temp":"35"}}', b'{"sensor":{"temp":32}}'):
            self.publish(source, data, topic=b'local/a/reading')
            mid, _ = self.downlink(reader, data, topic=b'local/a/reading')
            send(reader, 0x40, mid)
        self.publish(source, payload, topic=b'local/a/b/reading')
        mid, _ = self.downlink(reader, payload, topic=b'local/a/b/reading')
        send(reader, 0x40, mid)
        self.assert_no_delivery(reader)
        rows = {r['name']: r for r in self.call()['rules']}
        self.assertEqual((rows['heat']['forwarded'], rows['heat']['errors'], rows['chain']['forwarded']),
                         ('1', '2', '0'))
        self.assertNotIn('not-forwarded', str(rows))

    def test_pipelined_publish_runs_each_enabled_rule_once(self):
        self.admin()
        self.save(path='', op='', operand='', fields={})
        sub = self.connect(b'sink', properties=expiry(300))
        self.subscribe(sub, b'local/hot')
        source = self.connect(b'meter')
        source.sendall(b''.join(publish_frame(n, bytes([n]), topic=b'local/a/reading')
                                for n in range(1, 9)))
        for n in range(1, 9):
            self.assertEqual(receive(source), (0x40, bytes([0, n])))
            mid, _ = self.downlink(sub, bytes([n]), topic=b'local/hot')
            send(sub, 0x40, mid)
        self.assert_no_delivery(sub)
        self.assertEqual(self.call()['rules'][0]['forwarded'], '8')

    def test_will_on_surviving_session_does_not_trigger_a_rule(self):
        from test_messages import MessageFixture
        self.admin()
        self.save(filter='local/status', path='', op='', operand='', fields={})
        observer = self.connect(b'observer')
        self.subscribe(observer, b'local/#')
        client = MessageFixture.will(self, topic=b'local/status', ttl=60)
        client.close()
        self.downlink(observer, b'offline', topic=b'local/status')
        self.assert_no_delivery(observer)
        self.assertEqual(self.call()['rules'][0]['forwarded'], '0')

    def test_dry_run_is_side_effect_free_and_uses_same_validation(self):
        self.admin()
        sub = self.connect(b'sub')
        self.subscribe(sub, b'local/hot')
        def preview(body, result, topic='local/a/reading', **changes):
            item = self.call('TestRule', definition={**self.definition, **changes}, topic=topic, payload=body)
            self.assertEqual(item['result'], result)
            return item['payload']
        sample = '{"id":"m","sensor":{"temp":31}}'
        self.assertEqual(json.loads(preview(sample, 'matched')), {'device':'m', 'temperature':31})
        preview(sample, 'topic_miss', topic='local/not-reading')
        preview(sample, 'disabled', enabled=False)
        preview(sample, 'condition_miss', operand='31')
        preview(sample, 'missing_field', fields={'alias':'sensor.unknown'})
        preview('no json', 'invalid_json')
        self.assertEqual(preview('bytes', 'matched', path='', op='', operand='', fields={}), 'bytes')
        self.assertEqual(self.call()['rules'], [])
        self.assert_no_delivery(sub)
        for updates in [dict(target='local/#'), dict(filter='a/#/b'), dict(path='a..b'),
                        dict(filter='$share/g/local/+'), dict(op='sql'), dict(operand='"30"'),
                        dict(target='local/in',filter='local/in'), dict(fields={'':'foo'})]:
            self.save(status=400, **updates)

    def raw_rule(self):
        self.admin()
        self.save(filter='local/in', path='', op='', operand='', fields={})

    def test_recheck_target_permission_for_every_publish(self):
        from test_auth import Auth
        self.raw_rule()
        password = Auth.add(self, 'meter')
        grants = ('acl', 'meter', 'allow:pub:local/in')
        self.ctl(*grants)
        writer = Auth.login(self, 'meter', password, b'device')
        reader = self.connect(b'sink')
        self.subscribe(reader, b'local/#')
        def check(allowed, blocked):
            payload = b'\xff\x00binary'
            self.publish(writer, payload, topic=b'local/in')
            for topic in ([b'local/in', b'local/hot'] if allowed else [b'local/in']):
                mid, _ = self.downlink(reader, payload, topic=topic)
                send(reader, 0x40, mid)
            self.assert_no_delivery(reader)
            self.assertEqual(self.call()['rules'][0]['blocked'], blocked)
        check(False, '1')
        self.ctl(*grants, 'allow:pub:local/hot')
        check(True, '1')
        self.ctl(*grants)
        check(False, '2')

    def test_qos2_duplicates_do_not_republish_across_restart(self):
        from test_qos2 import QoS2
        self.raw_rule()
        sub = self.connect(b'sub', properties=expiry(300))
        self.subscribe(sub, b'local/hot', qos=2, granted=2)
        self.disconnect(sub)
        pub = self.connect(b'pub', properties=expiry(300))
        QoS2.publish2(self, pub, topic=b'local/in')
        QoS2.publish2(self, pub, topic=b'local/in', dup=True)
        self.assertEqual(self.call()['rules'][0]['forwarded'], '1')
        self.restart(True)
        pub = self.connect(b'pub', clean=False, present=True, properties=expiry(300))
        QoS2.publish2(self, pub, topic=b'local/in', dup=True)
        QoS2.release(self, pub)
        self.assertEqual(self.call()['rules'][0]['forwarded'], '0')
        sub = self.connect(b'sub', clean=False, present=True, properties=expiry(300))
        mid = QoS2.down2(self, sub, topic=b'local/hot')
        QoS2.accept(self, sub, mid)
        send(sub, 0x70, mid)
        self.assert_no_delivery(sub)

    def test_full_destination_rolls_back_both_original_and_other_rules(self):
        self.raw_rule()
        self.save('first', filter='local/in', target='local/other', path='', op='', operand='', fields={})
        slow = self.connect(b'slow', properties=expiry(300))
        self.subscribe(slow, b'local/hot')
        self.disconnect(slow)
        pub = self.connect(b'pub')
        for n in range(32):
            self.publish(pub, bytes([n]), topic=b'local/hot')
        fast = self.connect(b'fast', properties=expiry(300))
        self.subscribe(fast, b'local/#')
        self.publish(pub, b'reject', topic=b'local/in', reason=0x97)
        self.assert_no_delivery(fast)
        for row in self.call()['rules']:
            self.assertEqual((row['rejected'], row['forwarded']), ('1', '0'))
        self.restart(True)
        fast = self.connect(b'fast', clean=False, present=True, properties=expiry(300))
        self.assert_no_delivery(fast)

    def test_shared_workers_split_qos0_output_without_copying_retain_or_properties(self):
        from test_shared import Shared
        self.raw_rule()
        workers = [Shared.member(self, name, b'$share/pool/local/hot') for name in (b'a', b'b')]
        pub = self.connect(b'pub')
        consumers = []
        for i in range(4):
            payload = bytes([i])
            props = b'\x03' + field(b'binary')
            send(pub, 0x31, field(b'local/in') + bytes([len(props)]) + props + payload)
            worker = Shared.ready(self, workers)
            self.assertEqual(receive(worker), (0x30, field(b'local/hot') + b'\0' + payload))
            consumers.append(workers.index(worker))
        self.assertEqual(sorted(consumers[:2]), [0, 1])
        self.assertEqual(consumers[2:], consumers[:2])
        for worker in workers:
            self.assert_no_delivery(worker)
        late = self.connect(b'late')
        self.subscribe(late, b'local/hot')
        self.assert_no_delivery(late)
        self.subscribe(late, b'local/in')
        self.assertEqual(receive(late), (0x31, field(b'local/in') + bytes([len(props)]) + props + b'\x03'))

    def test_preview_arrays_integer_precision_self_target_and_protobuf_read(self):
        self.raw_rule()
        headers, data = self.request('/pb/admin/v1/RuleService/ListRules', 200, self.cookie, b'', True)
        self.assertIn('application/x-protobuf', headers.getheader('Content-Type'))
        self.assertIn(b'local/hot', data)
        row, = self.call()['rules']
        definition = dict(row['definition'], filter='local/#', fields={'v': 'readings.0.value'},
                          path='readings.0.value', op='gt', operand='9007199254740992')
        payload = '{"readings":[{"value":9007199254740993}]}'
        def preview(topic='local/in', **updates):
            return self.call('TestRule', definition={**definition, **updates}, topic=topic, payload=payload)
        self.assertEqual(preview()['payload'], '{"v":9007199254740993}')
        self.assertEqual(preview(op='eq')['result'], 'condition_miss')
        self.assertEqual(preview(op='exists', operand='')['result'], 'matched')
        self.assertEqual(preview('local/hot')['result'], 'same_topic')
        expanded = self.call('TestRule', definition={**definition, 'path':'', 'op':'', 'operand':'',
                             'fields':{str(i): 'large' for i in range(16)}}, topic='local/in',
                             payload=json.dumps({'large':'x'*5000}))
        self.assertEqual(expanded['result'], 'too_large')
        self.assertEqual(preview('$SYS/load', filter='#')['result'], 'topic_miss')
        self.call('TestRule', 400, definition=definition, topic='local/in', payload='x'*8193)
        self.assertEqual(self.call()['rules'], [row])

    def test_rule_limit_and_stale_version_after_delete_recreate(self):
        self.admin()
        original, = self.save()['rules']
        self.call('ChangeRule', name='heat', action='delete', expectedVersion=original['version'])
        self.save()
        self.call('ChangeRule', 409, name='heat', action='disable', expectedVersion=original['version'])
        for i in range(15):
            self.save('sample-' + str(i), enabled=False)
        self.save('extra', status=429)
        self.assertEqual(len(self.call()['rules']), 16)

    def test_measure_output_at_packet_limit_with_and_without_expiry(self):
        from test_enhanced_auth import transmit, packet
        self.raw_rule()
        pub = self.connect(b'writer')
        reader = self.connect(b'reader')
        target = field(b'local/hot')
        self.subscribe(reader, b'local/hot')
        for props in (b'', b'\x02\0\0\1\0'):
            # A QoS 1 packet this large needs four fixed-header bytes. The
            # source topic is one byte shorter, so both inputs fit the broker.
            header = field(b'local/in') + b'\0\7' + bytes([len(props)]) + props
            payload = b'x' * (65536 - 4 - len(target) - 2 - 1 - len(props))
            transmit(pub, 0x32, header + payload)
            self.assertEqual(receive(pub), (0x40, b'\0\7'))
            self.assertEqual(self.call()['rules'][0]['errors'], '0' if not props else '1')
            kind, body = packet(reader)
            self.assertEqual((kind, len(body)), (0x32, 65532))
            self.assertTrue(body.startswith(target))
            mid = body[len(target):len(target)+2]
            self.assertEqual(body[len(target)+2], len(props))
            self.assertTrue(body.endswith(payload))
            send(reader, 0x40, mid)
            transmit(pub, 0x32, header + payload + b'x')
            self.assertEqual(receive(pub), (0x40, b'\0\7'))
            self.assert_no_delivery(reader)
        row, = self.call()['rules']
        self.assertEqual((row['errors'], row['forwarded']), ('2', '2'))
