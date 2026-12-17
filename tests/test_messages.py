"""Black-box MQTT 5 retained publication and Last Will checks."""
import socket
import struct
import time

from test_broker import field, receive, send
from test_sessions import SessionFixture, expiry


class MessageFixture(SessionFixture):
    topic = b'local/status'

    def retain(self, sock, value, topic=None, ttl=None, qos=1, reason=0):
        props = b'' if ttl is None else b'\x02' + struct.pack('!I', ttl)
        send(sock, 0x31 | (qos << 1), field(topic or self.topic) + (b'\0\7' if qos else b'')
             + bytes([len(props)]) + props + value)
        if qos:
            self.assertEqual(receive(sock), (0x40, b'\0\7' + (bytes([reason, 0]) if reason else b'')))
        else:
            send(sock, 0xc0, b'')
            self.assertEqual(receive(sock), (0xd0, b''))

    def delivery(self, sock, value, *, retained=True, qos=1, topic=None, dup=False, ack=True):
        kind, body = receive(sock)
        self.assertEqual(kind, 0x30 | (dup << 3) | (qos << 1) | retained)
        prefix = field(topic or self.topic)
        self.assertEqual(body[:len(prefix)], prefix)
        rest = body[len(prefix):]
        number, rest = (rest[:2], rest[2:]) if qos else (b"", rest)
        self.assertEqual(rest[1 + rest[0]:], value)
        if qos == 1 and ack:
            send(sock, 0x40, number)
        if qos == 2 and ack:
            send(sock, 0x50, number)
            self.assertEqual(receive(sock), (0x62, number))
            send(sock, 0x70, number)
        return number, rest[1:1 + rest[0]]

    def will(self, client=b'sensor', *, topic=None, payload=b'offline', qos=1, retain=False,
             delay=0, ttl=0, lifetime=None, clean=True, present=False, reason=0, props=None,
             keep_alive=30):
        sock = socket.create_connection(self.address, timeout=4)
        self.addCleanup(sock.close)
        flags = 0xc4 | (clean << 1) | (qos << 3) | (retain << 5)
        if props is None:
            props = b'\x18' + struct.pack('!I', delay) if delay else b''
            if lifetime is not None:
                props += b'\x02' + struct.pack('!I', lifetime)
        send(sock, 0x10, field(b'MQTT') + bytes([5, flags, 0, keep_alive, 5]) + expiry(ttl)
             + field(client) + bytes([len(props)]) + props + field(topic or self.topic)
             + field(payload) + field(b'local') + field(self.password.encode()))
        kind, body = receive(sock)
        self.assertEqual((kind, body[:2]), (0x20, bytes([int(present), reason])))
        return sock


class Messages(MessageFixture):
    def test_last_retained_value_survives_process_death_and_empty_value_clears(self):
        pub = self.connect(b'producer')
        self.retain(pub, b'old')
        self.retain(pub, b'latest')
        self.restart(True)
        sub = self.connect(b'reader')
        self.subscribe(sub, b'local/+')
        self.delivery(sub, b'latest')
        self.assert_no_delivery(sub)
        self.retain(self.connect(b'producer'), b'')
        self.delivery(sub, b'', retained=False)
        self.restart(False)
        sub = self.connect(b'reader')
        self.subscribe(sub, b'local/#')
        self.assert_no_delivery(sub)

    def test_retain_handling_no_local_and_retain_as_published(self):
        pub = self.connect(b'publisher')
        self.retain(pub, b'old', qos=0)
        self.subscribe(pub, self.topic, qos=5)  # No Local
        self.assert_no_delivery(pub)
        sub = self.connect(b'sub')
        self.subscribe(sub, self.topic, qos=0x11)  # only if new
        self.delivery(sub, b'old', qos=0)
        self.subscribe(sub, self.topic, qos=0x11)
        self.assert_no_delivery(sub)
        self.subscribe(sub, self.topic, qos=0x29)  # no replay, preserve RETAIN
        self.assert_no_delivery(sub)
        self.retain(pub, b'live')
        self.delivery(sub, b'live')
        self.assert_no_delivery(pub)
        self.subscribe(sub, self.topic, qos=0, granted=0)
        self.delivery(sub, b'live', qos=0)
        self.retain(pub, b'next')
        self.delivery(sub, b'next', qos=0, retained=False)

    def test_retained_replay_survives_unacknowledged_and_unsent_restart(self):
        pub = self.connect(b'producer')
        self.retain(pub, b'a', b'local/a')
        self.retain(pub, b'b', b'local/b')
        sub = self.connect(b'sub', properties=expiry(300) + b'\x21\0\1')
        self.subscribe(sub, b'local/+')
        packet, _ = self.delivery(sub, b'a', topic=b'local/a', ack=False)
        self.assert_no_delivery(sub)
        self.restart(True)
        resumed = self.connect(b'sub', properties=expiry(300), clean=False, present=True)
        self.assertEqual(self.delivery(resumed, b'a', topic=b'local/a', dup=True)[0], packet)
        self.delivery(resumed, b'b', topic=b'local/b')
        self.assert_no_delivery(resumed)

    def test_expiry_zero_replaces_old_value_and_offline_time_counts(self):
        pub = self.connect(b'producer')
        self.retain(pub, b'old')
        self.retain(pub, b'never', ttl=0)
        self.retain(pub, b'expiring', b'local/short', ttl=1)
        self.retain(pub, b'long', b'local/long', ttl=60)
        self.restart(True, downtime=1.2)
        sub = self.connect(b'sub')
        self.subscribe(sub, b'local/#')
        _, props = self.delivery(sub, b'long', topic=b'local/long')
        self.assertEqual(props[0], 2)
        self.assertTrue(0 < int.from_bytes(props[1:], 'big') < 60)
        self.assert_no_delivery(sub)

    def test_short_replacement_releases_one_slot(self):
        writer = self.connect(b'source')
        for i in range(1024):
            self.retain(writer, b'value', f'local/test/{i}'.encode(), ttl=600)
        self.assertEqual(self.status()['retainedMessages'], 1024)
        self.retain(writer, b'full', b'local/extra', reason=0x97)
        self.retain(writer, b'replaced', b'local/test/0', ttl=1)
        time.sleep(1.15)
        self.retain(writer, b'new', b'local/extra')
        self.retain(writer, b'full', b'local/too-many', reason=0x97)
        self.assertEqual(self.status()['retainedMessages'], 1024)
        self.restart(True)
        self.assertEqual(self.status()['retainedMessages'], 1024)
        sub = self.connect(b'reader')
        self.subscribe(sub, b'local/test/0')
        self.assert_no_delivery(sub)
        self.subscribe(sub, b'local/extra')
        self.delivery(sub, b'new', topic=b'local/extra')

    def test_failed_fanout_cannot_replace_retained_value(self):
        pub = self.connect(b'producer')
        self.retain(pub, b'old')
        slow = self.connect(b'slow', properties=expiry(300))
        self.subscribe(slow, self.topic, qos=0x21)
        self.disconnect(slow)
        for _ in range(32):
            self.publish(pub, b'queued', topic=self.topic)
        self.retain(pub, b'rejected', reason=0x97)
        self.restart(True)
        sub = self.connect(b'new')
        self.subscribe(sub, self.topic)
        self.delivery(sub, b'old')
        self.assert_no_delivery(sub)

    def test_will_fires_on_connection_loss_and_disconnect_with_will_only(self):
        sub = self.connect(b'reader')
        self.subscribe(sub, self.topic)
        client = self.will()
        self.disconnect(client)
        self.assert_no_delivery(sub)
        self.will(retain=True).close()
        self.delivery(sub, b'offline', retained=False)
        late = self.connect(b'late')
        self.subscribe(late, self.topic)
        self.delivery(late, b'offline')
        client = self.will(payload=b'explicit', qos=0)
        send(client, 0xe0, b'\x04')
        self.delivery(sub, b'explicit', retained=False, qos=0)
        self.assert_no_delivery(sub)

    def wait_connections(self, wanted):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if self.status()['connections'] == wanted:
                return
            time.sleep(0.02)
        self.fail('broker did not observe the expected disconnect')

    def test_reconnect_cancels_delayed_will_but_clean_start_ends_session(self):
        sub = self.connect(b'reader')
        self.subscribe(sub, self.topic)
        self.will(ttl=60, delay=1).close()
        self.wait_connections(1)
        renewed = self.will(ttl=60, delay=60, clean=False, present=True, payload=b'new')
        time.sleep(1.2)
        self.assert_no_delivery(sub)
        renewed.close()
        self.wait_connections(1)
        self.assert_no_delivery(sub)
        self.connect(b'sensor', clean=True)
        self.delivery(sub, b'new', retained=False)
        self.assert_no_delivery(sub)

    def test_session_expiry_limits_will_delay_and_expiry_starts_at_publication(self):
        sub = self.connect(b'reader')
        self.subscribe(sub, self.topic)
        client = self.will(delay=60, ttl=60, lifetime=20)
        send(client, 0xe0, b'\x04\x05' + expiry(1))
        self.assert_no_delivery(sub)
        _, props = self.delivery(sub, b'offline', retained=False)
        self.assertEqual(props, b'\x02' + struct.pack('!I', 20))
        self.connect(b'sensor', clean=False, present=False)
        self.assert_no_delivery(sub)

    def test_crash_recovers_armed_will_for_transient_client_once(self):
        sub = self.connect(b'reader', properties=expiry(300))
        self.subscribe(sub, self.topic)
        self.will(delay=60, retain=True)  # zero session expiry makes it immediately due
        self.restart(True)
        self.restart(True)
        resumed = self.connect(b'reader', properties=expiry(300), clean=False, present=True)
        self.delivery(resumed, b'offline', retained=False)
        self.assert_no_delivery(resumed)
        late = self.connect(b'late')
        self.subscribe(late, self.topic)
        self.delivery(late, b'offline')

    def test_unchanged_permanent_sessions_still_persist_will_changes(self):
        ttl = 0xffffffff
        for client in (b'active', b'clean'):
            self.disconnect(self.connect(client, properties=expiry(ttl)))
        self.will(b'active', ttl=ttl, clean=False, present=True, retain=True)
        self.disconnect(self.will(b'clean', ttl=ttl, clean=False, present=True,
                                  topic=b'local/cancel', retain=True))
        self.restart(True)
        reader = self.connect(b'reader')
        self.subscribe(reader, b'local/#')
        self.delivery(reader, b'offline')
        self.assert_no_delivery(reader)
        for client in (b'active', b'clean'):
            self.disconnect(self.connect(client, properties=expiry(ttl), clean=False, present=True))

    def test_delayed_will_expires_during_downtime_or_is_cancelled_on_resume(self):
        self.will(b'first', ttl=60, delay=1, retain=True).close()
        self.wait_connections(0)
        self.will(b'second', ttl=60, delay=60, retain=True, payload=b'cancel-me')
        self.restart(True, downtime=1.2)
        second = self.connect(b'second', properties=expiry(60), clean=False, present=True)
        self.disconnect(second)
        self.restart(False)
        sub = self.connect(b'reader')
        self.subscribe(sub, self.topic)
        self.delivery(sub, b'offline')
        self.assert_no_delivery(sub)

    def test_keep_alive_timeout_and_zero_length_retained_will(self):
        sub = self.connect(b'reader')
        self.subscribe(sub, self.topic)
        self.retain(self.connect(b'writer'), b'online')
        self.delivery(sub, b'online', retained=False)
        client = self.will(keep_alive=1, payload=b'', retain=True)
        self.assertEqual(receive(client), (0xe0, b'\x8d\0'))
        self.delivery(sub, b'', retained=False)
        late = self.connect(b'late')
        self.subscribe(late, self.topic)
        self.assert_no_delivery(late)

    def test_publish_acl_and_will_properties_checked_before_accepting(self):
        self.will(topic=b'private/data', reason=0x87)
        self.will(topic=b'local/+', reason=0x90)
        self.will(qos=3, reason=0x81)
        self.will(props=b'\x18\0\0\0\1' * 2, reason=0x82)
        self.will(props=b'\x02\0\0\0\1' * 2, reason=0x82)
        self.will(props=b'\x18\0', reason=0x81)
        self.assertEqual(self.status()['connections'], 0)

    def test_acl_revocation_cancels_will_and_denied_concrete_replay(self):
        sub = self.connect(b'reader')
        self.subscribe(sub, b'local/#')
        self.will(ttl=60, delay=1, retain=True).close()
        self.wait_connections(1)
        self.ctl('acl', 'local', 'allow:sub:local/#')
        self.ctl('acl', 'local', 'allow:pub:local/#', 'allow:sub:local/#')
        self.restart(True, downtime=1.2)
        late = self.connect(b'late')
        self.subscribe(late, b'local/#')
        self.assert_no_delivery(late)
        self.retain(self.connect(b'writer'), b'protected')
        self.delivery(late, b'protected', retained=False)
        self.ctl('acl', 'local', 'deny:sub:local/status', 'allow:sub:local/#')
        self.subscribe(late, b'local/#')
        self.assert_no_delivery(late)

    def test_full_offline_queue_leaves_will_pending_across_crash_until_space(self):
        slow = self.connect(b'slow', properties=expiry(300))
        self.subscribe(slow, self.topic)
        self.disconnect(slow)
        pub = self.connect(b'producer')
        for _ in range(32):
            self.publish(pub, b'queued', topic=self.topic)
        self.will(retain=True).close()
        self.wait_connections(1)
        self.restart(True)
        status = self.status()
        self.assertEqual((status['retainedMessages'], status['pendingWills']), (0, 1))
        resumed = self.connect(b'slow', properties=expiry(300), clean=False, present=True)
        for _ in range(32):
            self.delivery(resumed, b'queued', retained=False)
        self.delivery(resumed, b'offline', retained=False)
        self.assert_no_delivery(resumed)
        status = self.status()
        self.assertEqual((status['retainedMessages'], status['pendingWills']), (1, 0))

    def test_clean_start_routes_delayed_will_and_shared_handoff_together(self):
        a = self.will(b'a', payload=b'will', ttl=300, delay=120)
        b = self.connect(b'b')
        for client in (a, b):
            self.subscribe(client, b'$share/workers/' + self.topic)
        pub = self.connect(b'pub')
        self.publish(pub, b'pending', topic=self.topic)
        self.downlink(a, b'pending', topic=self.topic)
        a.close()
        self.wait_connections(2)
        self.connect(b'a')
        for message in (b'will', b'pending'):
            mid, _ = self.downlink(b, message, topic=self.topic)
            send(b, 0x40, mid)
        self.assert_no_delivery(b)

    def test_clean_start_can_end_full_self_subscribed_session_with_will(self):
        source = self.will(ttl=300, delay=60, retain=True)
        self.subscribe(source, self.topic)
        source.close()
        self.wait_connections(0)
        pub = self.connect(b'other')
        for _ in range(32):
            self.publish(pub, b'queued', topic=self.topic)
        new = self.connect(b'sensor', clean=True)
        self.subscribe(new, self.topic)
        self.delivery(new, b'offline')
        self.assert_no_delivery(new)

    def test_wildcard_replay_quota_leaves_no_partial_subscription_or_delivery(self):
        pub = self.connect(b'writer')
        for index in range(33):
            self.retain(pub, b'value', f'local/{index:02d}'.encode())
        sub = self.connect(b'sub', properties=expiry(300))
        self.subscribe(sub, b'local/#', granted=0x97)
        self.assert_no_delivery(sub)
        self.publish(pub, b'live', topic=b'local/first')
        self.assert_no_delivery(sub)
        self.restart(True)
        resumed = self.connect(b'sub', clean=False, present=True, properties=expiry(300))
        self.assert_no_delivery(resumed)
        self.assertEqual(self.status()['subscriptions'], 0)
        self.subscribe(resumed, b'local/#', qos=0x21)  # suppress replay
        self.publish(self.connect(b'next'), b'new', topic=self.topic)
        self.delivery(resumed, b'new', retained=False)

    def test_qos2_will_survives_crash_and_retained_replay(self):
        self.will(qos=2, retain=True, payload=b'lost')
        self.restart(True)
        self.restart(False)
        late = self.connect(b'late')
        self.subscribe(late, self.topic, qos=2, granted=2)
        self.delivery(late, b'lost', qos=2)
        self.assert_no_delivery(late)
