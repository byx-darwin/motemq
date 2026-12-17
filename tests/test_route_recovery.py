"""Route integrity through real MQTT connections and broker process failures."""
import time

from test_broker import field, receive, send
from test_sessions import SessionFixture, expiry


class Routes(SessionFixture):
    def remove(self, client, key):
        send(client, 0xa2, b'\0\1\0' + field(key))
        self.assertEqual(receive(client), (0xb0, b'\0\1\0\0'))

    def expect(self, client, topic, payload=b'data', *, dup=False):
        mid, _ = self.downlink(client, payload, topic=topic, dup=dup)
        send(client, 0x40, mid)
        return mid

    def test_same_prefix_overlap_empty_levels_and_resubscribe(self):
        writer = self.connect(b'writer')
        sensor = self.connect(b'sensor', properties=expiry(600))
        key = 'local/车间'.encode()
        empty = key + b'//temp'
        for name in [key, key+b'/#', key+b'/+/temp', key+b'/+/temp', empty]:
            self.subscribe(sensor, name)
        self.publish(writer, b'data', topic=key)
        self.expect(sensor, key)
        self.publish(writer, b'data', topic=empty)
        self.expect(sensor, empty)
        self.assert_no_delivery(sensor)
        self.remove(sensor, empty)
        self.remove(sensor, key)
        self.publish(writer, b'data', topic=key)
        self.expect(sensor, key)  # parent/# also matches parent
        self.remove(sensor, key+b'/#')
        self.publish(writer, b'data', topic=key)
        self.assert_no_delivery(sensor)
        self.publish(writer, b'data', topic=empty)
        self.expect(sensor, empty)
        self.remove(sensor, key+b'/+/temp')
        self.publish(writer, b'gone', topic=empty)
        self.assert_no_delivery(sensor)
        self.subscribe(sensor, empty)
        self.disconnect(sensor)
        sensor = self.connect(b'sensor', clean=True)
        self.publish(writer, b'cleared', topic=empty)
        self.assert_no_delivery(sensor)
        self.subscribe(sensor, empty)
        self.publish(writer, b'data', topic=empty)
        self.expect(sensor, empty)

    def test_deep_filters_match_and_unsubscribe_independently(self):
        writer = self.connect(b'writer')
        reader = self.connect(b'reader')
        base = b'local/' + b'/' * 80
        exact = base + b'reading/temp'
        wildcard = base + b'+/state'
        for key in (exact, wildcard):
            self.subscribe(reader, key)
        self.publish(writer, b'data', topic=exact)
        self.expect(reader, exact)
        self.remove(reader, exact)
        self.publish(writer, b'gone', topic=exact)
        self.assert_no_delivery(reader)
        self.publish(writer, b'data', topic=base+b'meter/state')
        self.expect(reader, base+b'meter/state')
        self.remove(reader, wildcard)
        self.publish(writer, b'gone', topic=base+b'meter/state')
        self.assert_no_delivery(reader)

    def test_shorter_deadline_after_restore_and_resume(self):
        waiting = self.connect(b'waiting', properties=expiry(600))
        self.subscribe(waiting, b'local/+/temp')
        self.disconnect(waiting)
        self.restart(True)
        short = self.connect(b'short', properties=expiry(600))
        self.subscribe(short, b'local/+/temp')
        self.disconnect(short, expiry(1))
        time.sleep(1.1)
        short = self.connect(b'short', clean=False, present=False)
        waiting = self.connect(b'waiting', clean=False, present=True, properties=expiry(600))
        writer = self.connect(b'writer')
        self.publish(writer, b'data', topic=b'local/a/temp')
        self.expect(waiting, b'local/a/temp')
        self.assert_no_delivery(short)
        self.assertEqual(self.status()['subscriptions'], 1)

    def test_shared_and_ordinary_prefixes_stay_independent(self):
        writer = self.connect(b'writer')
        reader = self.connect(b'reader')
        topic = b'local/cell/x'
        keys = [b'$share/a/local/cell/+', b'$share/b/local/cell/+', b'local/cell/#', topic]
        for key in keys:
            self.subscribe(reader, key)
        for count, key in zip((3, 2, 1, 1), keys):
            self.publish(writer, b'data', topic=topic)
            for _ in range(count):
                self.expect(reader, topic)
            self.assert_no_delivery(reader)
            self.remove(reader, key)
        self.publish(writer, b'gone', topic=topic)
        self.assert_no_delivery(reader)

    def test_two_crashes_preserve_live_and_offline_recipients(self):
        # Each durable fanout spans an online unacknowledged delivery and
        # an offline consumer. Acked deliveries must not return after crash 2.
        count = 8
        live, mids = [], []
        for i in range(count):
            key = f'local/cell/{i}/'.encode()
            active = self.connect(f'live{i}'.encode(), properties=expiry(600))
            self.subscribe(active, key+b'+')
            live.append(active)
            waiting = self.connect(f'wait{i}'.encode(), properties=expiry(600))
            self.subscribe(waiting, key+b'state')
            self.disconnect(waiting)
        writer = self.connect(b'source')
        for i, active in enumerate(live):
            topic = f'local/cell/{i}/state'.encode()
            self.publish(writer, b'first', topic=topic)
            mids.append(self.downlink(active, b'first', topic=topic)[0])
        self.restart(True)
        writer = self.connect(b'source')
        for i in range(count):
            topic = f'local/cell/{i}/state'.encode()
            # Both subscriptions must be available before either side reconnects.
            self.publish(writer, b'second', topic=topic)
            for prefix in ('live', 'wait'):
                reader = self.connect(f'{prefix}{i}'.encode(), clean=False, present=True,
                                      properties=expiry(600))
                mid = self.expect(reader, topic, b'first', dup=prefix == 'live')
                if prefix == 'live':
                    self.assertEqual(mid, mids[i])
                self.expect(reader, topic, b'second')
                send(reader, 0xc0, b'')
                self.assertEqual(receive(reader), (0xd0, b''))
        self.restart(True)
        self.assertEqual(self.status()['subscriptions'], count*2)
        for i in range(count):
            for prefix in ('live', 'wait'):
                reader = self.connect(f'{prefix}{i}'.encode(), clean=False, present=True,
                                      properties=expiry(600))
                send(reader, 0xc0, b'')
                self.assertEqual(receive(reader), (0xd0, b''))
        self.assertEqual(int(self.status()['delivered']), 0)
