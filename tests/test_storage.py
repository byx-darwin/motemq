"""Local store selection and upgrade checks at the broker process boundary."""
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import time
from test_broker import BIN, field, ports, receive, send
from test_sessions import SessionFixture, expiry


class LocalStorage(SessionFixture):
    def test_medium_fanout_shares_payload_across_disconnect_and_recovery(self):
        from mqtt_load import frame
        from test_enhanced_auth import packet

        topic = field(b'local/data')
        props = expiry(0xffffffff)
        names = [f'sensor{i}'.encode() for i in range(8)]
        for name in names:
            sub = self.connect(name, properties=props)
            self.subscribe(sub, b'local/data')
            self.disconnect(sub)
        source = self.connect(b'meter')
        bodies = [bytes([i]) * 128 for i in range(1, 33)]
        source.sendall(b''.join(frame(0x32, topic + bytes([0, i, 0]) + body)
                                for i, body in enumerate(bodies, 1)))
        for i in range(1, 33):
            self.assertEqual(receive(source), (0x40, bytes([0, i])))
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], 256)
        self.restart(True)
        for index, name in enumerate(names):
            sub = self.connect(name, clean=False, present=True, properties=props)
            acks = b''
            for i, body in enumerate(bodies, 1):
                mid = bytes([0, i])
                self.assertEqual(packet(sub), (0x32, topic + mid + b'\0' + body))
                acks += b'\x40\2' + mid
            sub.sendall(acks + b'\xc0\0')
            self.assertEqual(receive(sub), (0xd0, b''))
            self.disconnect(sub)
            if index == len(names) - 2:
                self.restart(True)
        self.restart(True)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_new_broadcast_does_not_write_an_unused_payload_key_per_reader(self):
        from test_enhanced_auth import packet, transmit

        props = expiry(0xffffffff)
        peers = []
        for suffix, pad in [(b'a', b''), (b'b', b'x' * 64)]:
            topic = b'local/' + suffix
            for i in range(8):
                name = suffix + str(i).encode() + pad
                sub = self.connect(name, properties=props)
                self.subscribe(sub, topic)
                self.disconnect(sub)
                peers.append((name, topic))
        pub = self.connect(b'source')
        body = bytes(range(256)) * 2

        def broadcast(topic):
            before = int(self.status()['mqttStorage']['writeBufferBytes'])
            transmit(pub, 0x32, field(topic) + b'\0\1\0' + body)
            self.assertEqual(receive(pub), (0x40, b'\0\1'))
            return int(self.status()['mqttStorage']['writeBufferBytes']) - before

        small = broadcast(b'local/a')
        large = broadcast(b'local/b')
        # Each longer client ID belongs in its session and body reference.
        # Allow a few extra length bytes, but no third copy in a tombstone.
        self.assertLessEqual(large - small, 8 * (2 * 64 + 4))
        self.restart(True)
        for name, topic in peers:
            sub = self.connect(name, properties=props, clean=False, present=True)
            kind, data = packet(sub)
            mid = data[len(field(topic)):len(field(topic))+2]
            self.assertEqual((kind, data), (0x32, field(topic) + mid + b'\0' + body))
            send(sub, 0x40, mid)
            self.disconnect(sub)
        self.restart(True)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_qos2_pubrec_releases_one_copy_without_losing_offline_shared_job(self):
        from test_enhanced_auth import packet, transmit

        props = expiry(0xffffffff)
        topic = field(b'local/data')
        worker = self.connect(b'worker', properties=props)
        self.subscribe(worker, b'$share/jobs/local/data')
        self.disconnect(worker)
        regular = self.connect(b'normal', properties=props)
        self.subscribe(regular, b'local/data', qos=2, granted=2)
        pub = self.connect(b'pub')
        body = bytes(range(256))
        transmit(pub, 0x34, topic + b'\0\7\0' + body)
        self.assertEqual(receive(pub), (0x50, b'\0\7'))
        send(pub, 0x62, b'\0\7')
        self.assertEqual(receive(pub), (0x70, b'\0\7'))
        kind, data = packet(regular)
        mid = data[len(topic):len(topic)+2]
        self.assertEqual((kind, data), (0x34, topic + mid + b'\0' + body))
        send(regular, 0x50, mid)
        self.assertEqual(receive(regular), (0x62, mid))
        self.restart(True)
        regular = self.connect(b'normal', properties=props, clean=False, present=True)
        self.assertEqual(receive(regular), (0x62, mid))
        send(regular, 0x70, mid)
        worker = self.connect(b'worker', properties=props, clean=False, present=True)
        kind, data = packet(worker)
        mid = data[len(topic):len(topic)+2]
        self.assertEqual((kind, data), (0x32, topic + mid + b'\0' + body))
        send(worker, 0x40, mid)
        self.assert_no_delivery(worker)
        self.assert_no_delivery(regular)
        self.restart(True)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_large_broadcast_shares_storage_until_the_last_session_releases_it(self):
        from test_enhanced_auth import packet, transmit

        topic = field(b'local/data')
        props = expiry(0xffffffff)
        names = [f'copy-{i}'.encode() for i in range(8)]
        for name in names:
            sub = self.connect(name, properties=props)
            self.subscribe(sub, b'local/data')
            self.disconnect(sub)
        pub = self.connect(b'source')
        body = bytes(range(256)) * 96
        fields = b'\x26' + field(b'key') + field(b'value')
        content = bytes([len(fields)]) + fields + body
        before = int(self.status()['mqttStorage']['writeBufferBytes'])
        transmit(pub, 0x32, topic + b'\0\1' + content)
        self.assertEqual(receive(pub), (0x40, b'\0\1'))
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], len(names))
        self.assertLess(int(stats['writeBufferBytes']) - before, 2 * len(body))
        self.restart(True)

        def read_copy(name, dup=False):
            sub = self.connect(name, clean=False, present=True, properties=props)
            kind, data = packet(sub)
            self.assertEqual(kind, 0x3a if dup else 0x32)
            self.assertEqual(data[:len(topic)], topic)
            self.assertEqual(data[len(topic)+2:], content)
            return sub, data[len(topic):len(topic)+2]

        last, pending = read_copy(names[-1])
        self.disconnect(last)
        for name in names[:-2]:
            sub, mid = read_copy(name)
            send(sub, 0x40, mid)
            self.disconnect(sub)
        self.disconnect(self.connect(names[-2], clean=True, properties=props))
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 1)
        self.restart(True)
        last, mid = read_copy(names[-1], dup=True)
        self.assertEqual(mid, pending)
        send(last, 0x40, mid)
        self.assert_no_delivery(last)
        self.restart(True)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_user_property_marker_is_not_rewritten_on_every_delivery(self):
        props = expiry(0xffffffff)
        reader = self.connect(b'properties', properties=props)
        self.subscribe(reader, b'local/data')
        source = self.connect(b'source')
        fields = b'\x26' + field(b'k') + field(b'v')

        def transfer():
            before = int(self.status()['mqttStorage']['writeBufferBytes'])
            self.publish(source, b'body', props=fields)
            mid, received = self.downlink(reader, b'body')
            self.assertEqual(received, fields)
            reader.sendall(b'\x40\2' + mid + b'\xc0\0')
            self.assertEqual(receive(reader), (0xd0, b''))
            return int(self.status()['mqttStorage']['writeBufferBytes']) - before

        first = transfer()
        repeat = transfer()
        self.assertLess(repeat, first)
        self.restart(True)
        reader = self.connect(b'properties', properties=props, clean=False, present=True)
        source = self.connect(b'source')
        self.assertEqual(transfer(), repeat)

    def test_checkpoint_releases_write_buffer_without_discarding_offline_messages(self):
        from test_enhanced_auth import packet, transmit

        # Use four independent publications per value so that sharing between
        # two recipients still crosses the 4 MiB maintenance threshold.
        topics = [f'local/buffer/{i}'.encode() for i in range(4)]
        names = {f'buffer-{i}'.encode(): topic for i, topic in enumerate(topics * 2)}
        for name, topic in names.items():
            sub = self.connect(name, properties=expiry(0xffffffff))
            self.subscribe(sub, topic)
            self.disconnect(sub)
        source = self.connect(b'writer')
        values = [bytes([i]) * (60 * 1024) for i in range(20)]
        for value in values:
            for topic in topics:
                transmit(source, 0x32, field(topic) + b'\0\1\0' + value)
                self.assertEqual(receive(source), (0x40, b'\0\1'))
        # Let maintenance flush the 4.7 MiB burst with no additional writes.
        deadline = time.monotonic() + 5
        while True:
            stats = self.status()['mqttStorage']
            self.assertEqual(stats['pendingDeliveries'], 160)
            if int(stats['writeBufferBytes']) < 4 * 1024 * 1024:
                break
            self.assertLess(time.monotonic(), deadline, stats)
            time.sleep(.05)
        self.restart(True)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 160)
        for name, key in names.items():
            topic = field(key)
            sub = self.connect(name, properties=expiry(0xffffffff), clean=False, present=True)
            for value in values:
                kind, body = packet(sub)
                self.assertEqual((kind, body[:len(topic)]), (0x32, topic))
                self.assertEqual(body[len(topic)+2:], b'\0' + value)
                send(sub, 0x40, body[len(topic):len(topic)+2])
            self.assert_no_delivery(sub)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_concurrent_connect_and_first_suback_survive_immediate_kills(self):
        names = [f'meter-{i}'.encode() for i in range(48)]
        topics = [b'local/batch/' + name for name in names]
        props = expiry(0xffffffff)
        readers = []
        for name in names:
            reader = socket.create_connection(self.address, timeout=5)
            self.addCleanup(reader.close)
            readers.append(reader)
            send(reader, 0x10, field(b'MQTT') + b'\x05\xc2\0\0\x05' + props + field(name)
                 + field(b'local') + field(self.password.encode()))
        for reader in readers:
            kind, ack = receive(reader)
            self.assertEqual((kind, ack[:2]), (0x20, b'\0\0'))
        self.restart(True)
        for reader in readers:
            reader.close()

        def resume():
            return [self.connect(name, clean=False, present=True, properties=props) for name in names]

        readers = resume()
        for reader, topic in zip(readers, topics):
            send(reader, 0x82, b'\0\1\0' + field(topic) + b'\1')
        for reader in readers:
            self.assertEqual(receive(reader), (0x90, b'\0\1\0\1'))
        self.restart(True)
        for reader in readers:
            reader.close()
        readers = resume()
        self.assertEqual(self.status()['subscriptions'], len(names))
        publisher = self.connect(b'source')
        for name, topic in zip(names, topics):
            self.publish(publisher, name, topic=topic)
        for reader, name, topic in zip(readers, names, topics):
            mid, _ = self.downlink(reader, name, topic=topic)
            send(reader, 0x40, mid)

    def test_concurrent_fanout_rejects_only_overflow_and_recovers_confirmed_set(self):
        # Three independent destinations per message. A full queue on one
        # must prevent partial acceptance by the others, even during a burst.
        subscribers = []
        for client in [b'one', b'two', b'three']:
            reader = self.connect(client, properties=expiry(600))
            self.subscribe(reader, b'local/burst/+')
            self.disconnect(reader)
            subscribers.append(client)
        writers = [self.connect(f'writer-{i}'.encode()) for i in range(40)]
        for i, writer in enumerate(writers):
            send(writer, 0x32, field(b'local/burst/x') + b'\0\1\0' + bytes([i]))
        accepted = set()
        for i, writer in enumerate(writers):
            ack = receive(writer)
            if ack == (0x40, b'\0\1'):
                accepted.add(i)
            else:
                self.assertEqual(ack, (0x40, b'\0\1\x97\0'))
        self.assertEqual(len(accepted), 32)
        self.restart(True)
        readers = [self.connect(client, clean=False, present=True, properties=expiry(600))
                   for client in subscribers]
        pending = {}
        for reader in readers:
            seen = {}
            for _ in range(32):
                kind, packet = receive(reader)
                self.assertEqual(kind, 0x32)
                prefix = field(b'local/burst/x')
                self.assertEqual(packet[:len(prefix)], prefix)
                mid = packet[len(prefix):len(prefix)+2]
                self.assertNotIn(mid, seen)
                self.assertNotEqual(mid, b'\0\0')
                self.assertEqual(packet[len(prefix)+2:-1], b'\0')
                seen[mid] = packet[-1]
            self.assertEqual(set(seen.values()), accepted)
            pending[reader] = list(seen.items())
        # Interleave ACKs on different sockets. Keep odd positions in flight.
        for i in range(0, 32, 2):
            for reader in readers:
                send(reader, 0x40, pending[reader][i][0])
        for reader in readers:
            send(reader, 0xc0, b'')
            self.assertEqual(receive(reader), (0xd0, b''))
        self.restart(True)
        for client, previous in zip(subscribers, readers):
            reader = self.connect(client, clean=False, present=True, properties=expiry(600))
            for mid, value in pending[previous][1::2]:
                self.assertEqual(self.downlink(reader, bytes([value]), dup=True,
                                               topic=b'local/burst/x')[0], mid)
                send(reader, 0x40, mid)
            self.assert_no_delivery(reader)

    def test_kill_on_first_puback_preserves_every_acknowledged_copy(self):
        names = [b'left', b'right']
        for name in names:
            reader = self.connect(name, properties=expiry(600))
            self.subscribe(reader, b'local/data')
            self.disconnect(reader)
        writers = [self.connect(f'pipeline-{i}'.encode()) for i in range(12)]
        sent = set()
        for i, writer in enumerate(writers):
            for number in (1, 2):
                value = bytes([i, number])
                sent.add(value)
                send(writer, 0x32, field(b'local/data') + bytes([0, number, 0]) + value)
        ready, _, _ = select.select(writers, [], [], 3)
        self.assertTrue(ready)
        first = ready[0]
        self.assertEqual(receive(first), (0x40, b'\0\1'))
        self.restart(True)

        # More ACKs can already be buffered by the OS. An incomplete ACK
        # makes no promise, while a committed message can precede its ACK.
        acknowledged = {bytes([writers.index(first), 1])}
        for i, writer in enumerate(writers):
            for number in ((2,) if writer is first else (1, 2)):
                try:
                    ack = receive(writer)
                except (ConnectionResetError, EOFError):
                    break
                self.assertEqual(ack, (0x40, bytes([0, number])))
                acknowledged.add(bytes([i, number]))

        # Append an end marker through MQTT before the recipients reconnect.
        self.publish(self.connect(b'marker'), b'end')
        copies = []
        for name in names:
            reader = self.connect(name, clean=False, present=True, properties=expiry(600))
            values = []
            prefix = field(b'local/data')
            while True:
                kind, body = receive(reader)
                self.assertEqual((kind, body[:len(prefix)]), (0x32, prefix))
                self.assertEqual(body[len(prefix)+2], 0)
                send(reader, 0x40, body[len(prefix):len(prefix)+2])
                value = body[len(prefix)+3:]
                if value == b'end':
                    break
                self.assertIn(value, sent)
                self.assertNotIn(value, values)
                values.append(value)
            self.assertTrue(acknowledged.issubset(values))
            self.assert_no_delivery(reader)
            copies.append(values)
        self.assertEqual(*copies)

    def test_large_publications_recover_all_offline_copies(self):
        from test_enhanced_auth import packet, transmit

        names = [f'bulk-{i}'.encode() for i in range(8)]
        topic = b'local/bulk'
        for name in names:
            reader = self.connect(name, properties=expiry(600))
            self.subscribe(reader, topic)
            self.disconnect(reader)
        writers = [self.connect(f'bulk-source-{i}'.encode()) for i in range(12)]
        values = [bytes([i]) * (60 * 1024) for i in range(len(writers))]
        for writer, value in zip(writers, values):
            transmit(writer, 0x32, field(topic) + b'\0\1\0' + value)
        for writer in writers:
            self.assertEqual(receive(writer), (0x40, b'\0\1'))
        self.restart(True)
        for name in names:
            reader = self.connect(name, clean=False, present=True, properties=expiry(600))
            received = []
            prefix = field(topic)
            for _ in writers:
                kind, body = packet(reader)
                self.assertEqual((kind, body[:len(prefix)]), (0x32, prefix))
                mid, props = body[len(prefix):len(prefix)+2], body[len(prefix)+2]
                self.assertEqual(props, 0)
                received.append(body[len(prefix)+3:])
                send(reader, 0x40, mid)
            self.assertCountEqual(received, values)
            self.assert_no_delivery(reader)

    def test_reducing_connection_quota_preserves_sessions_above_original_limit(self):
        # Use one socket at a time so this also runs on low descriptor limits.
        self.env['MOTEMQ_LIMIT_CONNECTIONS'] = '1025'
        self.restart(False)
        for i in range(1024):
            self.disconnect(self.connect(f'meter-{i}'.encode(), properties=expiry(600)))
        reader = self.connect(b'last', properties=expiry(600))
        self.subscribe(reader, b'local/resume')
        self.disconnect(reader)
        # A transport slot is free, but the combined session budget is full.
        self.connect(b'extra', reason=0x97)

        self.env['MOTEMQ_LIMIT_CONNECTIONS'] = '256'
        self.restart(True)
        self.assertEqual(self.status()['subscriptions'], 1)
        self.connect(b'extra', reason=0x97)
        last = self.connect(b'last', clean=False, present=True, properties=expiry(600))
        self.disconnect(self.connect(b'meter-0', clean=False, present=True))
        self.connect(b'extra', reason=0x97)
        self.disconnect(self.connect(b'meter-1', clean=False, present=True))
        writer = self.connect(b'extra')
        self.publish(writer, b'alive', topic=b'local/resume')
        self.downlink(last, b'alive', topic=b'local/resume')

    def test_fresh_broker_reports_fjall_and_reopens_without_external_services(self):
        self.stop(self.broker)
        proc = subprocess.Popen([BIN / 'motemq-broker'], env=self.env, stdout=subprocess.PIPE)
        self.addCleanup(proc.stdout.close)
        self.addCleanup(self.stop, proc)
        self.wait_for(proc, self.address)
        self.connect(b'smoke')
        self.stop(proc)
        output, _ = proc.communicate(timeout=3)
        self.assertIn(b'storage=Fjall', output)
        root = Path(self.env['MOTEMQ_DATA_DIR'])
        self.assertTrue((root / 'sessions.fjall').is_dir())
        self.assertFalse((root / 'sessions.rocksdb').exists())
        self.assertFalse((root / 'sessions.sqlite3').exists())

    def test_unrecognized_database_directory_is_not_reinitialized(self):
        self.stop(self.broker)
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / 'sessions.fjall'
            db.mkdir()
            (db / 'preserve').write_bytes(b'existing-data')
            rejected = subprocess.run([BIN / 'motemq-broker'], capture_output=True,
                                      env={**self.env, 'MOTEMQ_DATA_DIR': directory}, timeout=5)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertIn(b'open MQTT Fjall', rejected.stderr)
            self.assertEqual(list(db.iterdir()), [db / 'preserve'])
            self.assertEqual((db / 'preserve').read_bytes(), b'existing-data')

    def test_legacy_directory_does_not_start_an_empty_fjall_database(self):
        self.stop(self.broker)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'sessions.rocksdb').mkdir()
            (root / 'sessions.sqlite3').touch()
            blocked = subprocess.run([BIN / 'motemq-broker'], capture_output=True,
                                     env={**self.env, 'MOTEMQ_DATA_DIR': directory}, timeout=5)
            self.assertNotEqual(blocked.returncode, 0)
            self.assertIn(b'make migrate-rocksdb', blocked.stderr)
            self.assertFalse((root / 'sessions.fjall').exists())

    def test_second_broker_cannot_write_the_same_directory(self):
        client = self.connect(b'active', properties=expiry(600))
        self.subscribe(client, b'local/data')
        mqtt, status, _ = ports()
        second = subprocess.run([BIN / 'motemq-broker'], capture_output=True, timeout=5,
                                env={**self.env, 'MOTEMQ_MQTT_PORT': mqtt, 'MOTEMQ_STATUS_PORT': status})
        self.assertNotEqual(second.returncode, 0)
        self.assertIn(b'open MQTT Fjall', second.stderr)
        self.assert_no_delivery(client)
        self.restart(True)
        self.connect(b'active', clean=False, present=True, properties=expiry(600))

    def test_reset_discards_old_bodies_and_ack_removes_only_matching_payload(self):
        sub = self.connect(b'queue', properties=expiry(600))
        self.subscribe(sub, b'local/data')
        source = self.connect(b'publisher')
        self.publish(source, b'old')
        old, _ = self.downlink(sub, b'old')
        self.disconnect(sub)
        self.publish(source, b'old-offline')
        sub = self.connect(b'queue', clean=True, properties=expiry(600))
        self.subscribe(sub, b'local/data')
        ids = []
        for payload in [b'', b'middle', b'last']:
            self.publish(source, payload)
            ids.append(self.downlink(sub, payload)[0])
        self.assertEqual(old, ids[0])
        send(sub, 0x40, ids[1])
        self.assert_no_delivery(sub)
        self.restart(True)
        sub = self.connect(b'queue', clean=False, present=True, properties=expiry(600))
        for packet_id, payload in [(ids[0], b''), (ids[2], b'last')]:
            self.assertEqual(self.downlink(sub, payload, dup=True)[0], packet_id)
            send(sub, 0x40, packet_id)
        self.assert_no_delivery(sub)

    def test_orderly_stop_disconnects_idle_client_and_preserves_unconfirmed_delivery(self):
        sub = self.connect(b'stop', properties=expiry(600))
        self.subscribe(sub, b'local/data')
        pub = self.connect(b'publisher')
        self.publish(pub, b'pending')
        packet_id, _ = self.downlink(sub, b'pending')
        self.broker.terminate()
        self.assertEqual(receive(sub), (0xe0, b'\x8b\x00'))
        self.assertEqual(self.broker.wait(timeout=5), 0)
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)
        resumed = self.connect(b'stop', clean=False, present=True, properties=expiry(600))
        self.assertEqual(self.downlink(resumed, b'pending', dup=True)[0], packet_id)
