"""MQTT 5 session behavior observed only through TCP clients and broker restarts."""
import os
import time
import select
import socket
import struct
from test_broker import BrokerFixture, field, receive, send


def expiry(seconds):
    return b'\x11' + struct.pack('!I', seconds)


def publish_frame(mid, payload, topic=b'local/data', props=b'', legacy=False):
    body = field(topic) + struct.pack('!H', mid)
    if not legacy:
        body += bytes([len(props)]) + props
    body += payload
    assert len(body) < 128
    return bytes([0x32, len(body)]) + body


class SessionFixture(BrokerFixture):
    def disconnect(self, sock, properties=b''):
        send(sock, 0xe0, b'\0' + bytes([len(properties)]) + properties)
        self.assertEqual(sock.recv(1), b'')
        sock.close()

    def restart(self, crash, downtime=0):
        if crash:
            self.broker.kill()
            self.broker.wait(timeout=5)
        else:
            self.broker.send_signal(2)
            self.assertEqual(self.broker.wait(timeout=5), 0)
        time.sleep(downtime)
        self.broker = self.start("motemq-broker")
        self.wait_for(self.broker, self.address)

    def publish(self, source, payload, props=b'', topic=b'local/data', reason=0):
        send(source, 0x32, field(topic) + b'\0\7' + bytes([len(props)]) + props + payload)
        self.assertEqual(receive(source), (0x40, b'\0\7' + (bytes([reason, 0]) if reason else b'')))

    def downlink(self, sock, payload, dup=False, topic=b'local/data'):
        kind, body = receive(sock)
        self.assertEqual(kind, 0x3a if dup else 0x32)
        self.assertEqual(body[:len(field(topic))], field(topic))
        packet = body[len(field(topic)):]
        self.assertNotEqual(packet[:2], b'\0\0')
        self.assertEqual(packet[3 + packet[2]:], payload)
        return packet[:2], packet[3:3 + packet[2]]

    def assert_no_delivery(self, sock):
        self.assertFalse(select.select([sock], [], [], 0.08)[0], "unexpected delivery")
        send(sock, 0xc0, b'')
        self.assertEqual(receive(sock), (0xd0, b''))


class Sessions(SessionFixture):
    def test_independent_publishers_recover_all_confirmed_rounds(self):
        props = expiry(0xffffffff)
        sub = self.connect(b'group-reader', properties=props)
        self.subscribe(sub, b'local/data')
        self.disconnect(sub)
        sources = [self.connect(f'source-{i}'.encode()) for i in range(8)]
        for seq in range(1, 5):
            for i, source in enumerate(sources):
                source.sendall(publish_frame(seq, bytes([seq, i])))
            for source in sources:
                self.assertEqual(receive(source), (0x40, bytes([0, seq])))
        # Crash after the last PUBACK without a checkpoint or status query.
        self.restart(True)
        sub = self.connect(b'group-reader', properties=props, clean=False, present=True)
        topic = field(b'local/data')
        for seq in range(1, 5):
            # Within a round independent sockets may arrive in any order.
            expected = {bytes([seq, i]) for i in range(len(sources))}
            for _ in sources:
                kind, data = receive(sub)
                self.assertEqual(kind, 0x32)
                mid = data[len(topic):len(topic) + 2]
                self.assertNotEqual(mid, b'\0\0')
                self.assertEqual(data, topic + mid + b'\0' + data[-2:])
                self.assertIn(data[-2:], expected)
                expected.remove(data[-2:])
                send(sub, 0x40, mid)
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))
        self.restart(True)
        sub = self.connect(b'group-reader', properties=props, clean=False, present=True)
        self.assert_no_delivery(sub)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_full_publish_windows_share_sync_and_recover_before_partial_next_packet(self):
        props = expiry(0xffffffff)
        source = self.connect(b'full-publisher', properties=b'\x27\0\0\0\x28')
        # Separate offline queues let us count only the publisher's commits.
        peers = []
        for i in range(6):
            name = f'full-{i}'.encode()
            topic = b'local/' + name
            sub = self.connect(name, properties=props)
            self.subscribe(sub, topic)
            self.disconnect(sub)
            peers.append((name, topic))
        ids = list(range(1, 33))
        before = int(self.status()['mqttStorage']['commits'])
        for name, topic in peers:
            frames = [publish_frame(n, name + bytes([n]), topic=topic) for n in ids]
            source.sendall(b''.join(frames) + b'\xc0')
            for n in ids:
                self.assertEqual(receive(source), (0x40, bytes([0, n])))
            source.sendall(b'\0')
            self.assertEqual(receive(source), (0xd0, b''))
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], 32 * len(peers))
        # Allow occasional split TCP reads, but not two syncs on every window.
        self.assertLess(int(stats['commits']) - before, 2 * len(peers))
        self.restart(True)
        for name, topic in peers:
            sub = self.connect(name, clean=False, present=True, properties=props + b'\x21\0\x04')
            for n in ids:
                mid, _ = self.downlink(sub, name + bytes([n]), topic=topic)
                send(sub, 0x40, mid)
            self.assert_no_delivery(sub)
            self.disconnect(sub)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_full_delivery_window_replays_only_the_unconfirmed_tail(self):
        from mqtt_load import frame
        from test_enhanced_auth import packet

        props = expiry(0xffffffff)
        reader = self.connect(b'full-reader', properties=props)
        self.subscribe(reader, b'local/data')
        source = self.connect(b'full-source')
        topic = field(b'local/data')
        ids = [struct.pack('!H', n) for n in range(1, 33)]
        values = [mid + bytes(510) for mid in ids]
        source.sendall(b''.join(frame(0x32, topic + mid + b'\0' + value)
                                for mid, value in zip(ids, values)))
        for mid in ids:
            self.assertEqual(receive(source), (0x40, mid))
        received = []
        for value in values:
            kind, data = packet(reader)
            mid = data[len(topic):len(topic)+2]
            self.assertEqual((kind, data), (0x32, topic + mid + b'\0' + value))
            received.append(mid)
        self.assertEqual(len(set(received)), len(ids))
        reader.sendall(b''.join(b'\x40\2' + mid for mid in received[:17]) + b'\xc0\0')
        self.assertEqual(receive(reader), (0xd0, b''))
        self.restart(True)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 15)
        reader = self.connect(b'full-reader', clean=False, present=True, properties=props + b'\x21\0\2')
        for mid, value in zip(received[17:], values[17:]):
            self.assertEqual(packet(reader), (0x3a, topic + mid + b'\0' + value))
            send(reader, 0x40, mid)
        self.assert_no_delivery(reader)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_first_large_burst_commits_together_before_a_fragmented_control_packet(self):
        from mqtt_load import frame
        from test_enhanced_auth import packet

        props = expiry(0xffffffff)
        topic = field(b'local/data')
        for durable in (False, True):
            with self.subTest(durable=durable):
                sub = self.connect(b'first', properties=props)
                self.subscribe(sub, b'local/data')
                self.disconnect(sub)
                source = self.connect(b'persistent' if durable else b'transient',
                                      properties=props if durable else b'')
                ids = [struct.pack('!H', n) for n in range(1, 17)]
                bodies = [mid + bytes(510) for mid in ids]
                packets = [frame(0x32, topic + mid + b'\0' + body)
                           for mid, body in zip(ids, bodies)]
                before = int(self.status()['mqttStorage']['commits'])
                # The last byte starts a PINGREQ. The broker must acknowledge
                # every complete publish without waiting for the remainder.
                source.sendall(b''.join(packets) + b'\xc0')
                for mid in ids:
                    self.assertEqual(receive(source), (0x40, mid))
                stats = self.status()['mqttStorage']
                self.assertEqual(stats['pendingDeliveries'], len(ids))
                # Allow TCP splits, but not repeated single-frame commits.
                self.assertLessEqual(int(stats['commits']) - before, 4)
                source.sendall(b'\0')
                self.assertEqual(receive(source), (0xd0, b''))
                self.restart(True)
                sub = self.connect(b'first', clean=False, present=True, properties=props)
                for body in bodies:
                    kind, data = packet(sub)
                    mid = data[len(topic):len(topic) + 2]
                    self.assertNotEqual(mid, b'\0\0')
                    self.assertEqual((kind, data), (0x32, topic + mid + b'\0' + body))
                    send(sub, 0x40, mid)
                self.assert_no_delivery(sub)
                self.disconnect(sub)
                self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_large_publish_windows_preserve_fragments_and_recover_after_growth(self):
        from mqtt_load import frame
        from test_enhanced_auth import packet

        props = expiry(0xffffffff)
        reader = self.connect(b'large', properties=props)
        self.subscribe(reader, b'local/data')
        writer = self.connect(b'pub', properties=props)
        topic = field(b'local/data')
        ids = [struct.pack('!H', i) for i in range(1, 17)]
        before = int(self.status()['mqttStorage']['commits'])
        for batch in range(16):
            bodies = [bytes([batch, n]) + bytes(510) for n in range(16)]
            frames = [frame(0x32, topic + mid + b'\0' + body) for mid, body in zip(ids, bodies)]
            if batch == 0:
                # Include a single byte of the next header when changing capacity.
                writer.sendall(frames[0] + frames[1][:1])
                self.assertEqual(receive(writer), (0x40, ids[0]))
                writer.sendall(frames[1][1:] + b''.join(frames[2:]))
            else:
                writer.sendall(b''.join(frames))
            for mid in ids[int(batch == 0):]:
                self.assertEqual(receive(writer), (0x40, mid))
            mids = []
            for body in bodies:
                kind, data = packet(reader)
                mid = data[len(topic):len(topic) + 2]
                self.assertEqual((kind, data), (0x32, topic + mid + b'\0' + body))
                mids.append(mid)
            self.assertEqual(len(set(mids)), 16)
            reader.sendall(b''.join(b'\x40\2' + mid for mid in (mids if batch < 15 else mids[:-1])))
        self.assert_no_delivery(reader)
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], 1)
        # Allow the first few windows to be split during bounded growth.
        self.assertLess(int(stats['commits']) - before, 16 * 6)
        self.restart(True)
        reader = self.connect(b'large', clean=False, present=True, properties=props)
        self.assertEqual(packet(reader), (0x3a, topic + mids[-1] + b'\0' + bodies[-1]))
        send(reader, 0x40, mids[-1])
        self.assert_no_delivery(reader)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_broadcast_ack_windows_preserve_each_readers_ids(self):
        props = expiry(0xffffffff) + b'\x21\0\x08'
        names = [f'reader-{n}'.encode() for n in range(8)]
        readers = [self.connect(name, properties=props) for name in names]
        identifiers = [bytes([0x0b, i + 1]) for i in range(len(names))]
        for sub, identifier in zip(readers, identifiers):
            send(sub, 0x82, b'\0\7\2' + identifier + field(b'local/data') + b'\1')
            self.assertEqual(receive(sub), (0x90, b'\0\7\0\1'))

        def read_for(i, sub, body, dup=False):
            mid, properties = self.downlink(sub, body, dup=dup)
            self.assertEqual(properties, identifiers[i])
            return mid

        source = self.connect(b'pub')
        for batch in range(32):
            bodies = [bytes([batch, n]) for n in range(8)]
            source.sendall(b''.join(publish_frame(n, body) for n, body in enumerate(bodies, 1)))
            for n in range(1, 9):
                self.assertEqual(receive(source), (0x40, bytes([0, n])))
            packets = [[read_for(i, sub, body) for body in bodies]
                       for i, sub in enumerate(readers)]
            for i, (sub, mids) in enumerate(zip(readers, packets)):
                self.assertEqual(len(set(mids)), 8)
                # Leave a different packet outstanding for each reader at the end.
                sub.sendall(b''.join(b'\x40\2' + mid for k, mid in enumerate(mids)
                                     if batch != 31 or k != i))
        for sub in readers:
            send(sub, 0xc0, b'')
            self.assertEqual(receive(sub), (0xd0, b''))
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], len(readers))
        self.restart(True)
        for i, name in enumerate(names):
            sub = self.connect(name, clean=False, present=True, properties=props)
            mid = read_for(i, sub, bodies[i], dup=True)
            self.assertEqual(mid, packets[i][i])
            send(sub, 0x40, mid)
            send(sub, 0xc0, b'')
            self.assertEqual(receive(sub), (0xd0, b''))
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_broadcast_small_window_only_replays_the_attempted_packet_as_dup(self):
        props = expiry(0xffffffff)
        fast = self.connect(b'fast', properties=props + b'\x21\0\x08')
        slow = self.connect(b'slow', properties=props + b'\x21\0\x01')
        for sub in (fast, slow):
            self.subscribe(sub, b'local/data')
        source = self.connect(b'pub')
        self.publish(source, b'warm')
        for sub in (fast, slow):
            send(sub, 0x40, self.downlink(sub, b'warm')[0])
        bodies = [bytes([n]) for n in range(8)]
        source.sendall(b''.join(publish_frame(n, body) for n, body in enumerate(bodies, 1)))
        for n in range(1, 9):
            self.assertEqual(receive(source), (0x40, bytes([0, n])))
        first, _ = self.downlink(slow, bodies[0])
        for body in bodies:
            send(fast, 0x40, self.downlink(fast, body)[0])
        self.assert_no_delivery(fast)
        self.assert_no_delivery(slow)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 8)
        self.restart(True)
        slow = self.connect(b'slow', clean=False, present=True, properties=props + b'\x21\0\x01')
        for n, body in enumerate(bodies):
            mid, _ = self.downlink(slow, body, dup=n == 0)
            if n == 0:
                self.assertEqual(mid, first)
            send(slow, 0x40, mid)
        self.assert_no_delivery(slow)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_final_puback_batch_shares_commit_with_next_window(self):
        self.check_ack_windows(separate=False)

    def test_consecutive_pubacks_across_tcp_writes_share_commits(self):
        self.check_ack_windows(separate=True)

    def check_ack_windows(self, separate):
        props = expiry(0xffffffff) + b'\x21\0\x08'
        sub = self.connect(b'windows', properties=props)
        sub.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.subscribe(sub, b'local/data')
        source = self.connect(b'pub')
        before = int(self.status()['mqttStorage']['commits'])
        for batch in range(32):
            data = [bytes([batch, n]) for n in range(8)]
            source.sendall(b''.join(publish_frame(n, body) for n, body in enumerate(data, 1)))
            for n in range(1, 9):
                self.assertEqual(receive(source), (0x40, bytes([0, n])))
            mids = [self.downlink(sub, body)[0] for body in data]
            self.assertEqual(len(set(mids)), 8)
            if separate:
                for mid in reversed(mids):
                    send(sub, 0x40, mid)
            else:
                sub.sendall(b''.join(b'\x40\2' + mid for mid in reversed(mids)))
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], 0)
        # Also persist the whole first write with the next enqueue. Allow
        # scheduling gaps that separate the ACKs from the next window.
        self.assertLessEqual(int(stats['commits']) - before, 32 * 2 - 8)
        self.restart(True)
        sub = self.connect(b'windows', clean=False, present=True, properties=props)
        self.assert_no_delivery(sub)

    def test_partial_ack_run_then_eof_preserves_pending_ids_on_smaller_resume(self):
        props = expiry(0xffffffff)
        sub = self.connect(b'partial', properties=props + b'\x21\0\x08')
        self.subscribe(sub, b'local/data')
        source = self.connect(b'pub')
        self.publish(source, b'warm')
        send(sub, 0x40, self.downlink(sub, b'warm')[0])
        source.sendall(b''.join(publish_frame(n, bytes([n])) for n in range(1, 9)))
        for n in range(1, 9):
            self.assertEqual(receive(source), (0x40, bytes([0, n])))
        ids = {n: self.downlink(sub, bytes([n]))[0] for n in range(1, 9)}
        # An EOF during read-ahead must not discard the preceding complete ACKs.
        for n in (8, 3, 5, 1):
            send(sub, 0x40, ids[n])
        sub.shutdown(socket.SHUT_WR)
        self.assertEqual(sub.recv(1), b'')
        self.restart(True)
        sub = self.connect(b'partial', clean=False, present=True, properties=props + b'\x21\0\2')
        for pair in ((2, 4), (6, 7)):
            for n in pair:
                self.assertEqual(self.downlink(sub, bytes([n]), dup=True)[0], ids[n])
            self.assert_no_delivery(sub)
            sub.sendall(b''.join(b'\x40\2' + ids[n] for n in pair))
        self.assert_no_delivery(sub)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_next_burst_over_window_keeps_waiting_messages_unattempted(self):
        props = expiry(300) + b'\x21\0\3\x27\0\0\0\x28'
        sub = self.connect(b'limited', properties=props)
        self.subscribe(sub, b'local/data')
        source = self.connect(b'pub')
        self.publish(source, b'warm')
        send(sub, 0x40, self.downlink(sub, b'warm')[0])
        source.sendall(b''.join(publish_frame(n, bytes([n]), props=b'\x02\0\0\0\x78' if n == 5 else b'')
                                for n in range(1, 9)))
        for n in range(1, 9):
            self.assertEqual(receive(source), (0x40, bytes([0, n])))
        sent = [self.downlink(sub, bytes([n]))[0] for n in range(1, 4)]
        self.assert_no_delivery(sub)
        self.restart(True)
        sub = self.connect(b'limited', clean=False, present=True, properties=props)
        for n in range(1, 9):
            mid, fields = self.downlink(sub, bytes([n]), dup=n <= 3)
            if n <= 3:
                self.assertEqual(mid, sent[n-1])
            self.assertEqual(fields[:1], b'\x02' if n == 5 else b'')
            send(sub, 0x40, mid)
        self.assert_no_delivery(sub)

    def test_serial_publish_and_last_ack_share_commits_without_replaying_final_ack(self):
        props = expiry(0xffffffff)
        sub = self.connect(b'serial', properties=props)
        self.subscribe(sub, b'local/data')
        source = self.connect(b'pub')
        before = int(self.status()['mqttStorage']['commits'])
        for n in range(32):
            payload = bytes([n])
            self.publish(source, payload)
            send(sub, 0x40, self.downlink(sub, payload)[0])
        send(sub, 0xc0, b'')
        self.assertEqual(receive(sub), (0xd0, b''))
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], 0)
        # A final ACK can supply the next message's send slot. Be tolerant
        # of separate commits on scheduling gaps, including the first send.
        self.assertLessEqual(int(stats['commits']) - before, 32 * 2 - 8)
        self.restart(True)
        sub = self.connect(b'serial', properties=props, clean=False, present=True)
        self.assert_no_delivery(sub)

    def test_one_slot_does_not_mark_messages_behind_the_direct_send_as_attempted(self):
        props = expiry(0xffffffff) + b'\x21\0\1'
        sub = self.connect(b'slot', properties=props)
        self.subscribe(sub, b'local/data')
        source = self.connect(b'pub')
        self.publish(source, b'first')
        send(sub, 0x40, self.downlink(sub, b'first')[0])
        self.publish(source, b'inflight')
        mid = self.downlink(sub, b'inflight')[0]
        self.publish(source, b'waiting')
        self.assert_no_delivery(sub)
        self.restart(True)
        sub = self.connect(b'slot', properties=props, clean=False, present=True)
        self.assertEqual(self.downlink(sub, b'inflight', dup=True)[0], mid)
        send(sub, 0x40, mid)
        send(sub, 0x40, self.downlink(sub, b'waiting')[0])
        self.assert_no_delivery(sub)

    def test_durable_downlink_commits_only_one_receive_window_before_write(self):
        props = expiry(300) + b'\x21\0\4'
        sub = self.connect(b'down', properties=props)
        self.subscribe(sub, b'local/data')
        self.disconnect(sub)
        source = self.connect(b'pub')
        source.sendall(b''.join(publish_frame(n, bytes([n])) for n in range(1, 13)))
        for n in range(1, 13):
            self.assertEqual(receive(source), (0x40, bytes([0, n])))
        before = int(self.status()['mqttStorage']['commits'])
        sub = self.connect(b'down', properties=props, clean=False, present=True)
        mids = [self.downlink(sub, bytes([n]))[0] for n in range(1, 5)]
        self.assert_no_delivery(sub)
        self.assertLess(int(self.status()['mqttStorage']['commits']) - before, 4)
        self.restart(True)
        sub = self.connect(b'down', properties=props, clean=False, present=True)
        for n in range(1, 13):
            mid, _ = self.downlink(sub, bytes([n]), dup=n <= 4)
            if n <= 4:
                self.assertEqual(mid, mids[n-1])
            send(sub, 0x40, mid)
        self.assert_no_delivery(sub)

    def test_pipelined_publications_commit_before_ack_and_recover_in_order(self):
        props = expiry(0xffffffff)
        sub = self.connect(b'burst', properties=props)
        self.subscribe(sub, b'local/data')
        self.disconnect(sub)
        source = self.connect(b'pub')
        before = int(self.status()['mqttStorage']['commits'])
        frames = [publish_frame(n + 1, bytes([n])) for n in range(17)]
        source.sendall(b''.join(frames[:16]) + b'\xc0\0' + frames[16][:4])
        for n in range(16):
            self.assertEqual(receive(source), (0x40, struct.pack('!H', n + 1)))
        self.assertEqual(receive(source), (0xd0, b''))
        self.assertLess(int(self.status()['mqttStorage']['commits']) - before, 16)
        source.sendall(frames[16][4:])
        self.assertEqual(receive(source), (0x40, b'\0\x11'))
        self.restart(True)
        sub = self.connect(b'burst', properties=props, clean=False, present=True)
        for n in range(17):
            send(sub, 0x40, self.downlink(sub, bytes([n]))[0])
        self.assert_no_delivery(sub)

    def test_burst_stops_at_alias_invalid_payload_and_malformed_id(self):
        sub = self.connect(b'sub')
        self.subscribe(sub, b'local/data')
        source = self.connect(b'pub')
        alias = b'\x23\0\1'
        source.sendall(publish_frame(1, b'first') + publish_frame(2, b'second')
                       + publish_frame(3, b'bind', props=alias)
                       + publish_frame(4, b'reuse', topic=b'', props=alias)
                       + publish_frame(5, b'\xff', props=b'\x01\x01')
                       + publish_frame(6, b'last') + publish_frame(7, b'valid')
                       + publish_frame(0, b'bad') + publish_frame(8, b'never'))
        for n in range(1, 8):
            reason = b'\x99\0' if n == 5 else b''
            self.assertEqual(receive(source), (0x40, bytes([0, n]) + reason))
        self.assertEqual(receive(source), (0xe0, b'\x82\0'))
        for value in (b'first', b'second', b'bind', b'reuse', b'last', b'valid'):
            send(sub, 0x40, self.downlink(sub, value)[0])
        self.assert_no_delivery(sub)

    def test_mixed_downlink_burst_keeps_order_at_expiry_qos2_and_packet_limits(self):
        from test_qos2 import QoS2
        props = expiry(300)
        sub = self.connect(b'mixed', properties=props)
        self.subscribe(sub, b'local/data', qos=2, granted=2)
        self.disconnect(sub)
        source = self.connect(b'pub')
        for token in (b'a', b'b', b'c'):
            self.publish(source, token)
        self.publish(source, b'ttl', props=b'\x02\0\0\0\x78')
        self.publish(source, b'd')
        QoS2.publish2(self, source, b'two', topic=b'local/data')
        QoS2.release(self, source)
        for token in (b'e', b'f'):
            self.publish(source, token)
        # Two short packets fit the cap together, the third starts another write.
        sub = self.connect(b'mixed', clean=False, present=True,
                           properties=props + b'\x27\0\0\0\x28')
        for token in (b'a', b'b', b'c', b'ttl', b'd'):
            mid, fields = self.downlink(sub, token)
            self.assertEqual(fields[:1], b'\x02' if token == b'ttl' else b'')
            send(sub, 0x40, mid)
        mid = QoS2.down2(self, sub, b'two', topic=b'local/data')
        for token in (b'e', b'f'):
            send(sub, 0x40, self.downlink(sub, token)[0])
        QoS2.accept(self, sub, mid)
        send(sub, 0x70, mid)
        self.assert_no_delivery(sub)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_burst_rejects_full_fanout_without_partial_copies_or_losing_next_topic(self):
        props = expiry(300)
        sub = self.connect(b'limited', properties=props)
        self.subscribe(sub, b'local/data')
        self.disconnect(sub)
        source = self.connect(b'pub')
        for start in (1, 16):
            source.sendall(b''.join(publish_frame(n, bytes([n])) for n in range(start, start+15)))
            for n in range(start, start+15):
                self.assertEqual(receive(source), (0x40, bytes([0, n])))
        fast = self.connect(b'fast')
        self.subscribe(fast, b'local/+')
        source.sendall(b''.join(publish_frame(n, bytes([n])) for n in range(31, 34))
                       + publish_frame(34, b'next', topic=b'local/other'))
        for n in range(31, 35):
            reason = b'\x97\0' if n == 33 else b''
            self.assertEqual(receive(source), (0x40, bytes([0, n]) + reason))
        for n in (31, 32):
            send(fast, 0x40, self.downlink(fast, bytes([n]))[0])
        send(fast, 0x40, self.downlink(fast, b'next', topic=b'local/other')[0])
        self.assert_no_delivery(fast)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 32)
        self.restart(True)
        sub = self.connect(b'limited', properties=props, clean=False, present=True)
        for n in range(1, 33):
            send(sub, 0x40, self.downlink(sub, bytes([n]))[0])
        self.assert_no_delivery(sub)

    def test_duplicate_in_ack_burst_commits_valid_prefix_then_closes(self):
        props = expiry(0xffffffff)
        sub = self.connect(b'duplicate', properties=props)
        self.subscribe(sub, b'local/data')
        pub = self.connect(b'pub')
        ids = []
        for payload in (b'first', b'second', b'last'):
            self.publish(pub, payload)
            ids.append(self.downlink(sub, payload)[0])
        sub.sendall(b''.join(b'\x40\2' + ids[i] for i in (0, 1, 1, 2)))
        self.assertEqual(receive(sub), (0xe0, b'\x82\0'))
        self.restart(True)
        sub = self.connect(b'duplicate', properties=props, clean=False, present=True)
        self.assertEqual(self.downlink(sub, b'last', dup=True)[0], ids[-1])
        send(sub, 0x40, ids[-1])
        self.assert_no_delivery(sub)

    def test_pipelined_pubacks_release_only_confirmed_ids_before_restart(self):
        props = expiry(0xffffffff)
        sub = self.connect(b'burst', properties=props)
        self.subscribe(sub, b'local/data')
        source = self.connect(b'pub')
        ids = []
        for n in range(16):
            self.publish(source, bytes([n]))
            ids.append(self.downlink(sub, bytes([n]))[0])
        before = int(self.status()['mqttStorage']['commits'])
        # A run of complete ACKs ends at PING. Leave a partial frame after it.
        sub.sendall(b''.join(b'\x40\2' + mid for mid in reversed(ids[1:-1]))
                    + b'\xc0\0\x40\2' + ids[0][:1])
        self.assertEqual(receive(sub), (0xd0, b''))
        observed = self.status()['mqttStorage']
        self.assertEqual(observed['pendingDeliveries'], 2)
        self.assertLess(int(observed['commits']) - before, 14)
        sub.sendall(ids[0][1:] + b'\xc0\0')
        self.assertEqual(receive(sub), (0xd0, b''))
        self.restart(True)
        sub = self.connect(b'burst', clean=False, present=True, properties=props)
        self.assertEqual(self.downlink(sub, bytes([15]), dup=True)[0], ids[-1])
        send(sub, 0x40, ids[-1])
        self.assert_no_delivery(sub)

    def test_storage_status_tracks_durable_queue_through_crash_and_ack(self):
        sub = self.connect(b'meter', properties=expiry(0xffffffff))
        self.subscribe(sub, b'local/data')
        source = self.connect(b'pub')
        before = self.status()['mqttStorage']
        self.assertEqual(before['pendingDeliveries'], 0)
        self.publish(source, b'durable')
        mid, _ = self.downlink(sub, b'durable')
        queued = self.status()['mqttStorage']
        self.assertEqual(queued['pendingDeliveries'], 1)
        self.assertGreater(int(queued['commits']), int(before['commits']))
        self.assertGreater(int(queued['writeBufferBytes']), 0)
        self.assertGreaterEqual(int(queued['cacheBytes']), 0)
        self.restart(crash=True)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 1)
        sub = self.connect(b'meter', properties=expiry(0xffffffff), clean=False, present=True)
        self.assertEqual(self.downlink(sub, b'durable', dup=True)[0], mid)
        send(sub, 0x40, mid)
        self.assert_no_delivery(sub)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_resume_after_disconnect_preserves_subscription(self):
        before = self.connect(b'sensor', properties=expiry(600))
        self.subscribe(before, b'local/data')
        self.disconnect(before)
        after = self.connect(b'sensor', clean=False, present=True, properties=expiry(600))
        source = self.connect(b'publisher')
        message = field(b'local/data') + b'\0direct'
        send(source, 0x30, message)
        self.assertEqual(receive(after), (0x30, message))
        self.disconnect(after)
        reset = self.connect(b'sensor', properties=expiry(600))
        send(reset, 0xa2, b'\0\1\0' + field(b'local/data'))
        self.assertEqual(receive(reset), (0xb0, b'\0\1\0\x11'))

    def test_offline_accepted_before_restart(self):
        for crash in [False, True]:
            with self.subTest(crash=crash):
                sub = self.connect(b'persist', properties=expiry(600))
                self.subscribe(sub, b'local/data')
                self.disconnect(sub)
                source = self.connect(b'source')
                send(source, 0x30, field(b'local/data') + b'\0transient')
                self.publish(source, b'first')
                self.publish(source, b'second')
                self.restart(crash)
                restored = self.connect(b'persist', clean=False, properties=expiry(600), present=True)
                for value in [b'first', b'second']:
                    packet_id, props = self.downlink(restored, value)
                    self.assertEqual(props, b'')
                    send(restored, 0x40, packet_id)
                self.assert_no_delivery(restored)
                self.disconnect(restored)

    def test_inflight_replay_obeys_new_window_and_stops_after_ack(self):
        for crash in [False, True]:
            with self.subTest(crash=crash):
                sub = self.connect(b'inflight', properties=expiry(600))
                self.subscribe(sub, b'local/data')
                source = self.connect(b'source')
                ids = []
                for value in (b'one', b'two'):
                    self.publish(source, value)
                    ids.append(self.downlink(sub, value)[0])
                self.assertNotEqual(ids[0], ids[1])
                self.restart(crash)
                sub = self.connect(b'inflight', clean=False, present=True,
                                   properties=expiry(600) + b'\x21\0\1')
                for value, original in zip((b'one', b'two'), ids):
                    packet_id, _ = self.downlink(sub, value, dup=True)
                    self.assertEqual(packet_id, original)
                    self.assert_no_delivery(sub)
                    send(sub, 0x40, packet_id)
                self.assert_no_delivery(sub)
                self.restart(crash)
                sub = self.connect(b'inflight', clean=False, present=True, properties=expiry(600))
                self.assert_no_delivery(sub)
                self.disconnect(sub)

    def test_offline_message_lifetime_counts_downtime(self):
        full = os.getenv("MOTEMQ_LONG_TESTS") == "1"
        for crash in [False, True]:
            with self.subTest(crash=crash):
                sub = self.connect(b'expiry', properties=expiry(600))
                self.subscribe(sub, b'local/data')
                self.disconnect(sub)
                source = self.connect(b'publish')
                self.publish(source, b'short', b'\x02' + struct.pack('!I', 10 if full else 1))
                start = time.monotonic()
                self.publish(source, b'long', b'\x02' + struct.pack('!I', 300))
                self.restart(crash)
                time.sleep(30 if full else 1.1)
                sub = self.connect(b'expiry', clean=False, present=True, properties=expiry(600))
                packet_id, props = self.downlink(sub, b'long')
                self.assertEqual(props[:1], b'\x02')
                remaining, = struct.unpack('!I', props[1:])
                elapsed = time.monotonic() - start
                self.assertLess(remaining, 300)
                self.assertLessEqual(abs(remaining + elapsed - 300), 1.1)
                if full:
                    print(f"kill={crash} elapsed={elapsed:.2f}s remaining={remaining}s")
                send(sub, 0x40, packet_id)
                self.assert_no_delivery(sub)
                self.disconnect(sub)

    def test_failed_resume_with_smaller_packet_preserves_inflight(self):
        sub = self.connect(b'small', properties=expiry(600))
        self.subscribe(sub, b'local/data')
        source = self.connect(b'source')
        self.publish(source, b'x'*75)
        original, _ = self.downlink(sub, b'x'*75)
        self.disconnect(sub)
        denied = self.connect(b'small', clean=False, properties=expiry(600) + b'\x27\0\0\0\x30', reason=0x95)
        self.assertEqual(denied.recv(1), b'')
        self.restart(True)
        restored = self.connect(b'small', clean=False, properties=expiry(600), present=True)
        packet_id, _ = self.downlink(restored, b'x'*75, dup=True)
        self.assertEqual(packet_id, original)
        send(restored, 0x40, packet_id)
        self.disconnect(restored)

    def test_session_expiry_includes_broker_downtime_with_open_connection(self):
        for crash in [True, False]:
            with self.subTest(crash=crash):
                sub = self.connect(b'expire', properties=expiry(1))
                self.subscribe(sub, b'local/data')
                self.restart(crash, downtime=1.6)
                sub = self.connect(b'expire', clean=False, properties=expiry(600), present=False)
                send(sub, 0xa2, b'\0\1\0' + field(b'local/data'))
                self.assertEqual(receive(sub), (0xb0, b'\0\1\0\x11'))
                self.disconnect(sub)

    def test_disconnect_can_end_session_but_not_create_it(self):
        sub = self.connect(b'clear', properties=expiry(600))
        self.subscribe(sub, b'local/data')
        self.disconnect(sub, expiry(0))
        self.restart(True)
        sub = self.connect(b'clear', clean=False, present=False)
        send(sub, 0xe0, b'\0\5' + expiry(600))
        self.assertEqual(receive(sub), (0xe0, b'\x82\0'))
        self.assertEqual(sub.recv(1), b'')
        self.connect(b'clear', clean=False, present=False)

    def test_wildcards_overlap_and_no_local_across_resume(self):
        sub = self.connect(b'filters', properties=expiry(600))
        self.subscribe(sub, b'local/+/temp')
        self.subscribe(sub, b'local/room/#', qos=0, granted=0)
        self.subscribe(sub, b'local/blocked/#', qos=5)
        self.subscribe(sub, b'local/#/child', granted=0x8f)
        self.subscribe(sub, b'local/room+', granted=0x8f)
        self.subscribe(sub, b'#', granted=0x87)
        self.publish(sub, b'self', topic=b'local/blocked/test')
        self.assert_no_delivery(sub)
        source = self.connect(b'publisher')
        self.publish(source, b'parent', topic=b'local/room')
        self.assertEqual(receive(sub), (0x30, field(b'local/room') + b'\0parent'))
        self.disconnect(sub)
        self.publish(source, b'overlap', topic=b'local/room/temp')
        self.publish(source, b'empty', topic=b'local//temp')
        self.publish(source, b'wrong-level', topic=b'local/a/b/temp')
        self.restart(True)
        sub = self.connect(b'filters', clean=False, present=True, properties=expiry(600))
        for value, topic in [(b'overlap', b'local/room/temp'), (b'empty', b'local//temp')]:
            number, _ = self.downlink(sub, value, topic=topic)
            send(sub, 0x40, number)
        self.assert_no_delivery(sub)

    def test_full_offline_queue_rejects_fanout_before_any_target_observes_it(self):
        slow = self.connect(b'slow', properties=expiry(600))
        self.subscribe(slow, b'local/data')
        self.disconnect(slow)
        source = self.connect(b'producer')
        for i in range(32):
            self.publish(source, bytes([i]))
        fast = self.connect(b'fast', properties=expiry(600))
        self.subscribe(fast, b'local/#')
        self.publish(source, b'blocked', reason=0x97)
        self.assert_no_delivery(fast)
        self.restart(True)
        fast = self.connect(b'fast', clean=False, properties=expiry(600), present=True)
        self.assert_no_delivery(fast)
        slow = self.connect(b'slow', clean=False, properties=expiry(600), present=True)
        for i in range(32):
            packet_id, _ = self.downlink(slow, bytes([i]))
            send(slow, 0x40, packet_id)
        self.assert_no_delivery(slow)
        source = self.connect(b'producer')
        self.publish(source, b'accepted')
        for client in (slow, fast):
            packet_id, _ = self.downlink(client, b'accepted')
            send(client, 0x40, packet_id)
