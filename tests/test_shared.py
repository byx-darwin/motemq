"""Shared MQTT 5 subscriptions over the broker's public TCP interface."""
from concurrent.futures import ThreadPoolExecutor
import select
import time
from threading import Barrier

from test_broker import field, receive, send
from test_sessions import SessionFixture, expiry, publish_frame


class Shared(SessionFixture):
    topic = b'local/jobs/new'
    group = b'$share/workers/local/jobs/+'

    def member(self, name, group=group, qos=1, props=b''):
        client = self.connect(name, properties=props)
        self.subscribe(client, group, qos=qos, granted=qos & 3)
        return client

    def ready(self, clients):
        readers, _, _ = select.select(clients, [], [], 3)
        self.assertTrue(readers, 'no consumer received the job')
        return readers[0]

    def take(self, client, value, *, topic=topic, ack=True, dup=False):
        mid, _ = self.downlink(client, value, dup=dup, topic=topic)
        if ack:
            send(client, 0x40, mid)
        return mid

    def test_busy_worker_yields_until_ack_then_rejoins_and_can_serve_alone(self):
        slow = self.member(b'a', props=b'\x21\0\1')
        fast = self.member(b'b')
        pub = self.connect(b'pub')
        self.publish(pub, b'hold', topic=self.topic)
        first = self.take(slow, b'hold', ack=False)
        for value in (b'one', b'two'):
            self.publish(pub, value, topic=self.topic)
            self.take(fast, value)
        send(slow, 0x40, first)
        self.assert_no_delivery(slow)
        self.publish(pub, b'rejoined', topic=self.topic)
        self.take(slow, b'rejoined')
        self.disconnect(fast)
        self.publish(pub, b'alone', topic=self.topic)
        second = self.take(slow, b'alone', ack=False)
        self.publish(pub, b'later', topic=self.topic)
        self.assert_no_delivery(slow)
        send(slow, 0x40, second)
        self.take(slow, b'later')

    def test_pubcomp_still_occupies_the_live_workers_only_slot(self):
        from test_qos2 import QoS2
        slow = self.member(b'a', qos=2, props=b'\x21\0\1')
        fast = self.member(b'b')
        pub = self.connect(b'pub')
        QoS2.publish2(self, pub, topic=self.topic)
        QoS2.release(self, pub)
        first = QoS2.down2(self, slow, topic=self.topic)
        QoS2.accept(self, slow, first)
        for value in (b'one', b'two'):
            self.publish(pub, value, topic=self.topic)
            self.take(fast, value)
        send(slow, 0x70, first)
        self.assert_no_delivery(slow)
        self.publish(pub, b'rejoined', topic=self.topic)
        self.take(slow, b'rejoined')

    def test_old_ack_yields_even_with_open_window_and_recovers_without_reconnect(self):
        slow = self.member(b'a')
        fast = self.member(b'b')
        pub = self.connect(b'pub')
        self.publish(pub, b'hold', topic=self.topic)
        mid = self.take(slow, b'hold', ack=False)
        time.sleep(5.1)
        for value in (b'new', b'newer'):
            self.publish(pub, value, topic=self.topic)
            self.take(fast, value)
        send(slow, 0x40, mid)
        self.assert_no_delivery(slow)
        self.publish(pub, b'recovered', topic=self.topic)
        self.take(slow, b'recovered')

    def test_idle_rotation_shares_enqueue_commit_and_replays_only_attempted_jobs(self):
        props = expiry(0xffffffff) + b'\x21\0\1'
        names = [f'worker-{n}'.encode() for n in range(8)]
        workers = [self.member(name, props=props) for name in names]
        pub = self.connect(b'pub')
        before = int(self.status()['mqttStorage']['commits'])
        ids = []
        for name, worker in zip(names, workers):
            self.publish(pub, name, topic=self.topic)
            ids.append(self.take(worker, name, ack=False))
        # Every publication waits for the previous job on a different socket.
        # Allow a scheduling gap, but no second sync for every first write.
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], len(workers))
        self.assertLessEqual(int(stats['commits']) - before, len(workers) + 2)
        self.publish(pub, b'waiting', topic=self.topic)
        self.assert_no_delivery(workers[0])
        self.restart(True)
        for name, mid in zip(names, ids):
            worker = self.connect(name, clean=False, present=True, properties=props)
            self.assertEqual(self.take(worker, name, dup=True), mid)
            if name == names[0]:
                self.take(worker, b'waiting')
            self.assert_no_delivery(worker)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_same_commit_respects_reservations_and_falls_back_to_busy_online_members(self):
        props = expiry(300) + b'\x21\0\1'
        slow = self.member(b'a', props=props)
        fast = self.member(b'b', props=expiry(300) + b'\x21\0\3')
        pub = self.connect(b'pub')
        self.publish(pub, b'warm', topic=b'local/other')
        pub.sendall(b''.join(publish_frame(n, bytes([n]), topic=self.topic) for n in range(1, 7)))
        for n in range(1, 7):
            self.assertEqual(receive(pub), (0x40, bytes([0, n])))
        first = self.take(slow, b'\1', ack=False)
        fast_ids = [self.take(fast, bytes([n]), ack=False) for n in (2, 3, 4)]
        self.assert_no_delivery(slow)
        self.assert_no_delivery(fast)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 6)
        send(slow, 0x40, first)
        self.take(slow, b'\5')
        for mid in fast_ids:
            send(fast, 0x40, mid)
        self.take(fast, b'\6')
        for worker in (slow, fast):
            self.assert_no_delivery(worker)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_each_job_goes_to_one_worker_in_rotation(self):
        workers = [self.member(name) for name in (b'a', b'b', b'c')]
        pub = self.connect(b'pub')
        sequence = []
        for index in range(12):
            value = str(index).encode()
            self.publish(pub, value, topic=self.topic)
            client = self.ready(workers)
            self.take(client, value)
            sequence.append(workers.index(client))
        self.assertEqual(sorted(sequence[:3]), [0, 1, 2])
        self.assertEqual(sequence, sequence[:3] * 4)
        for worker in workers:
            self.assert_no_delivery(worker)

    def test_rotation_survives_last_selected_member_leaving_across_checkpoints(self):
        a, b, d = [self.member(name) for name in (b'a', b'b', b'd')]
        pub = self.connect(b'pub')
        for client in (a, b):
            self.publish(pub, b'before', topic=self.topic)
            self.take(client, b'before')
        self.unsubscribe(b, self.group)
        c = self.member(b'c')
        time.sleep(.65)  # Cross at least two 250 ms maintenance ticks.
        for client in (c, d, a):
            self.publish(pub, b'after', topic=self.topic)
            self.assertIs(self.ready([a, b, c, d]), client)
            self.take(client, b'after')

    def test_deep_shared_filters_and_broadcasts_use_full_topic(self):
        base = b'local/one/two/three/four/five/six/seven/'
        left, right = base + b'left', base + b'right'
        a = self.member(b'a', group=b'$share/group/' + left)
        b = self.member(b'b', group=b'$share/group/' + right)
        self.subscribe(a, base + b'+')
        self.subscribe(a, left)
        pub = self.connect(b'pub')
        self.publish(pub, b'1', topic=left)
        self.take(a, b'1', topic=left)
        self.take(a, b'1', topic=left)
        self.assert_no_delivery(a)
        self.assert_no_delivery(b)
        self.unsubscribe(a, left)
        self.publish(pub, b'2', topic=right)
        self.take(a, b'2', topic=right)
        self.take(b, b'2', topic=right)
        self.assert_no_delivery(a)

    def test_full_online_group_never_falls_back_to_offline_worker(self):
        offline = self.member(b'a', props=expiry(300))
        self.disconnect(offline)
        online = self.member(b'b')
        pub = self.connect(b'pub')
        for _ in range(32):
            self.publish(pub, b'fill', topic=self.topic)
            self.take(online, b'fill', ack=False)
        self.publish(pub, b'rejected', topic=self.topic, reason=0x97)
        offline = self.connect(b'a', clean=False, present=True, properties=expiry(300))
        self.assert_no_delivery(offline)

    def test_persistent_workers_split_a_burst_before_restart(self):
        members = [b'archive-a', b'archive-b', b'archive-c']
        for name in members:
            self.disconnect(self.member(name, props=expiry(600)))
        publishers = [self.connect(f'p{i}'.encode()) for i in range(36)]
        for i, source in enumerate(publishers):
            send(source, 0x32, field(self.topic) + b'\0\1\0' + bytes([i]))
        for source in publishers:
            self.assertEqual(receive(source), (0x40, b'\0\1'))
        self.restart(True)
        jobs = []
        prefix = field(self.topic)
        for name in members:
            worker = self.connect(name, clean=False, present=True, properties=expiry(600))
            for _ in range(12):
                kind, body = receive(worker)
                self.assertEqual((kind, body[:len(prefix)]), (0x32, prefix))
                self.assertEqual(body[len(prefix)+2:-1], b'\0')
                jobs.append(body[-1])
                send(worker, 0x40, body[len(prefix):len(prefix)+2])
            self.assert_no_delivery(worker)
        self.assertCountEqual(jobs, range(36))

    def test_full_ordinary_reader_does_not_leak_rejected_job_to_shared_group(self):
        props = expiry(0xffffffff)
        reader = self.member(b'reader', group=self.topic, props=props + b'\x21\0\1')
        source = self.connect(b'source')
        self.publish(source, b'hold', topic=self.topic)
        first = self.take(reader, b'hold', ack=False)
        worker = self.member(b'worker', props=props)
        jobs = [bytes([n]) for n in range(1, 33)]
        source.sendall(b''.join(publish_frame(n, job, topic=self.topic)
                                for n, job in enumerate(jobs, 1)))
        for n in range(1, 33):
            reason = b'\x97\0' if n == 32 else b''
            self.assertEqual(receive(source), (0x40, bytes([0, n]) + reason))
        for job in jobs[:-1]:
            self.take(worker, job)
        # A rejected prefix must not consume or reject a valid buffered tail.
        other = b'local/jobs/free'
        source.sendall(publish_frame(1, b'rejected', topic=self.topic)
                       + publish_frame(2, b'free', topic=other)
                       + publish_frame(3, b'rejected-again', topic=self.topic))
        self.assertEqual(receive(source), (0x40, b'\0\1\x97\0'))
        self.assertEqual(receive(source), (0x40, b'\0\2'))
        self.assertEqual(receive(source), (0x40, b'\0\3\x97\0'))
        self.take(worker, b'free', topic=other)
        self.assert_no_delivery(worker)
        self.assert_no_delivery(reader)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 32)
        self.restart(True)
        reader = self.connect(b'reader', properties=props, clean=False, present=True)
        worker = self.connect(b'worker', properties=props, clean=False, present=True)
        self.assertEqual(self.take(reader, b'hold', dup=True), first)
        for job in jobs[:-1]:
            self.take(reader, job)
        self.assert_no_delivery(reader)
        self.assert_no_delivery(worker)
        self.publish(self.connect(b'next'), jobs[-1], topic=self.topic)
        self.take(worker, jobs[-1])
        self.take(reader, jobs[-1])

    def test_last_shared_slot_survives_rejected_mixed_publication_and_restart(self):
        props = expiry(0xffffffff)
        blocked = b'local/jobs/blocked'
        for name, key in [(b'worker', self.group), (b'observer', blocked),
                          (b'audit', b'$share/audit/' + blocked)]:
            self.disconnect(self.member(name, group=key, props=props))
        source = self.connect(b'writer')
        jobs = [bytes([i]) * 32 for i in range(32)]
        for job in jobs[:-1]:
            self.publish(source, job, topic=self.topic)
        # The first packet goes to one group. The second matches the
        # ordinary reader and audit group before finding workers full.
        source.sendall(publish_frame(1, jobs[-1], topic=self.topic)
                       + publish_frame(2, b'rejected', topic=blocked))
        self.assertEqual(receive(source), (0x40, b'\0\1'))
        self.assertEqual(receive(source), (0x40, b'\0\2\x97\0'))
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 32)
        self.restart(True)
        for name in (b'observer', b'audit', b'worker'):
            reader = self.connect(name, clean=False, present=True, properties=props)
            if name == b'worker':
                for job in jobs:
                    self.take(reader, job)
            self.assert_no_delivery(reader)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)

    def test_four_concurrent_publishers_share_one_rotation(self):
        workers = [self.member(name) for name in (b'a', b'b', b'c')]
        sources = [self.connect(f'pub{i}'.encode()) for i in range(4)]
        start = Barrier(len(sources))

        def publish(index):
            start.wait(timeout=5)
            jobs = [f'{index}/{n}'.encode() for n in range(15)]
            for job in jobs:
                self.publish(sources[index], job, topic=self.topic)
            return jobs

        with ThreadPoolExecutor(max_workers=len(sources)) as pool:
            expected = [job for batch in pool.map(publish, range(len(sources))) for job in batch]
        prefix = field(self.topic)
        received = []
        for worker in workers:
            for _ in range(20):
                kind, body = receive(worker)
                self.assertEqual((kind, body[:len(prefix)]), (0x32, prefix))
                packet = body[len(prefix):]
                send(worker, 0x40, packet[:2])
                self.assertEqual(packet[2], 0)
                received.append(packet[3:])
            self.assert_no_delivery(worker)
        self.assertCountEqual(received, expected)

    def unsubscribe(self, client, group, reason=0):
        send(client, 0xa2, b'\0\x09\0' + field(group))
        self.assertEqual(receive(client), (0xb0, b'\0\x09\0' + bytes([reason])))

    def test_independent_groups_overlapping_filters_and_ordinary_copy(self):
        client = self.member(b'combined', props=expiry(300))
        second = b'$share/audit/local/jobs/+'
        overlap = b'$share/workers/local/#'
        for key in (second, overlap, self.topic, b'local/#', self.group):
            self.subscribe(client, key)
        pub = self.connect(b'pub')
        self.publish(pub, b'item', topic=self.topic)
        ids = [self.take(client, b'item', ack=False) for _ in range(4)]
        self.assertEqual(len(set(ids)), 4)
        self.assert_no_delivery(client)
        self.restart(True)
        client = self.connect(b'combined', clean=False, present=True, properties=expiry(300))
        self.assertEqual([self.take(client, b'item', dup=True) for _ in ids], ids)
        self.unsubscribe(client, self.group)
        self.unsubscribe(client, self.group, 0x11)
        self.publish(self.connect(b'src'), b'next', topic=self.topic)
        for _ in range(3):
            self.take(client, b'next')
        self.assert_no_delivery(client)

    def test_syntax_acl_and_no_local_reject_before_applying_batch(self):
        client = self.connect(b'test', properties=expiry(300))
        for key in (b'$share//local/#', b'$share/missing', b'$share/+/local/#',
                    b'$share/bad#/local', b'$share/g/', b'$share/g/local/#/x'):
            self.subscribe(client, key, granted=0x8f)
            self.unsubscribe(client, key, 0x8f)
        self.subscribe(client, b'$share/g/private/#', granted=0x87)
        send(client, 0x82, b'\0\1\0' + field(self.topic) + b'\1' + field(self.group) + b'\5')
        self.assertEqual(receive(client), (0xe0, b'\x82\0'))
        self.assertEqual(client.recv(1), b'')
        client = self.connect(b'test', clean=False, present=True, properties=expiry(300))
        self.unsubscribe(client, self.topic, 0x11)

    def test_acl_rechecked_for_each_publication_and_on_recovery(self):
        client = self.member(b'test', props=expiry(300))
        self.ctl('acl', 'local', 'allow:pub:local/#', 'deny:sub:local/jobs/secret',
                 'allow:sub:local/jobs/+')
        pub = self.connect(b'pub')
        self.publish(pub, b'blocked', topic=b'local/jobs/secret')
        self.publish(pub, b'allowed', topic=self.topic)
        self.take(client, b'allowed')
        self.disconnect(client)
        self.publish(pub, b'queued', topic=self.topic)
        result = self.ctl('acl', 'local', 'allow:pub:local/#', 'allow:sub:local/other')
        self.assertEqual((result['removed_filters'], result['removed_unsent']), (1, 1))
        self.restart(True)
        client = self.connect(b'test', clean=False, present=True, properties=expiry(300))
        self.assert_no_delivery(client)

    def test_shared_only_receives_new_retained_publications_and_honors_rap(self):
        pub = self.connect(b'pub')
        prefix = field(self.topic)
        send(pub, 0x33, prefix + b'\0\7\0old')
        self.assertEqual(receive(pub), (0x40, b'\0\7'))
        client = self.member(b'a', qos=9)
        self.subscribe(client, self.group, qos=9)
        self.assert_no_delivery(client)
        send(pub, 0x33, prefix + b'\0\7\0new')
        self.assertEqual(receive(pub), (0x40, b'\0\7'))
        kind, body = receive(client)
        self.assertEqual((kind, body[:len(prefix)], body[len(prefix)+2:]), (0x33, prefix, b'\0new'))
        send(client, 0x40, body[len(prefix):len(prefix)+2])
        self.assert_no_delivery(client)

    def test_online_first_then_offline_queues_survive_crash(self):
        a = self.member(b'a', props=expiry(300))
        b = self.member(b'b', props=expiry(300))
        pub = self.connect(b'pub')
        self.disconnect(a)
        for value in (b'1', b'2'):
            self.publish(pub, value, topic=self.topic)
            self.take(b, value)
        self.disconnect(b)
        send(pub, 0x30, field(self.topic) + b'\0transient')
        for value in (b'3', b'4'):
            self.publish(pub, value, topic=self.topic)
        self.restart(True)
        for name, value in [(b'a', b'3'), (b'b', b'4')]:
            sock = self.connect(name, clean=False, present=True, properties=expiry(300))
            self.take(sock, value)
            self.assert_no_delivery(sock)

    def test_subscription_qos_limits_and_qos_zero_round_robin(self):
        a = self.member(b'a', qos=0)
        b = self.member(b'b', qos=2)
        pub = self.connect(b'pub')
        for _ in range(2):
            self.publish(pub, b'one', topic=self.topic)
            self.assertEqual(receive(a), (0x30, field(self.topic) + b'\0one'))
            send(pub, 0x30, field(self.topic) + b'\0zero')
            self.assertEqual(receive(b), (0x30, field(self.topic) + b'\0zero'))
        self.assert_no_delivery(a)
        self.assert_no_delivery(b)

    def test_skip_full_worker_then_reject_without_partial_fanout(self):
        a = self.member(b'a')
        pub = self.connect(b'pub')
        for _ in range(32):
            self.publish(pub, b'fill', topic=self.topic)
            self.take(a, b'fill', ack=False)
        b = self.member(b'b')
        for _ in range(32):
            self.publish(pub, b'skip', topic=self.topic)
            self.take(b, b'skip', ack=False)
        observer = self.connect(b'normal')
        self.subscribe(observer, self.topic)
        # The audit group reserves first. Rejection by workers must roll
        # back both that delivery and the pending change of audit member.
        first, second = [self.member(name, group=b'$share/audit/local/#')
                         for name in (b'audit-a', b'audit-b')]
        self.publish(pub, b'before', topic=b'local/probe')
        self.take(first, b'before', topic=b'local/probe')
        self.publish(pub, b'full', topic=self.topic, reason=0x97)
        for client in (observer, first, second):
            self.assert_no_delivery(client)
        self.publish(pub, b'after', topic=b'local/probe')
        self.take(second, b'after', topic=b'local/probe')

    def test_qos1_session_end_hands_off_but_negative_ack_is_final(self):
        a = self.member(b'a')
        b = self.member(b'b')
        pub = self.connect(b'pub')
        self.publish(pub, b'item', topic=self.topic)
        self.take(a, b'item', ack=False)
        self.disconnect(a)
        mid = self.take(b, b'item', ack=False)
        c = self.member(b'c')
        send(b, 0x40, mid + b'\x80\0')
        self.disconnect(b)
        self.assert_no_delivery(c)

    def test_qos1_persistent_resume_or_clean_start_reassigns(self):
        a = self.member(b'a', props=expiry(300))
        b = self.member(b'b')
        self.publish(self.connect(b'pub'), b'task', topic=self.topic)
        mid = self.take(a, b'task', ack=False)
        self.disconnect(a)
        self.assert_no_delivery(b)
        a = self.connect(b'a', clean=False, present=True, properties=expiry(300))
        self.assertEqual(self.take(a, b'task', dup=True, ack=False), mid)
        self.disconnect(a)
        self.connect(b'a')
        self.take(b, b'task')

    def test_qos2_never_changes_member_and_duplicate_publish_does_not_rotate(self):
        a = self.member(b'a', qos=2, props=expiry(300))
        b = self.member(b'b', qos=2)
        pub = self.connect(b'pub')
        prefix = field(self.topic)
        for kind in (0x34, 0x3c):
            send(pub, kind, prefix + b'\0\1\0task')
            self.assertEqual(receive(pub), (0x50, b'\0\1'))
        send(pub, 0x62, b'\0\1')
        self.assertEqual(receive(pub), (0x70, b'\0\1'))
        kind, body = receive(a)
        self.assertEqual((kind, body[:len(prefix)], body[len(prefix)+2:]), (0x34, prefix, b'\0task'))
        self.disconnect(a)
        self.assert_no_delivery(b)
        a = self.connect(b'a', clean=False, present=True, properties=expiry(300))
        self.assertEqual(receive(a), (0x3c, body))
        self.disconnect(a, expiry(0))
        self.assert_no_delivery(b)
        self.publish(pub, b'next', topic=self.topic)
        self.take(b, b'next')

    def test_expiry_hands_off_to_offline_member_durably(self):
        a = self.member(b'a', props=expiry(1))
        b = self.member(b'b', props=expiry(300))
        self.publish(self.connect(b'pub'), b'task', topic=self.topic)
        self.take(a, b'task', ack=False)
        self.disconnect(a)
        self.disconnect(b)
        self.restart(True, downtime=1.2)
        self.restart(True)
        b = self.connect(b'b', clean=False, present=True, properties=expiry(300))
        self.take(b, b'task')
        self.assert_no_delivery(b)

    def test_unsubscribe_with_backlog_removes_pending_only(self):
        a = self.member(b'a', props=b'\x21\0\1')
        pub = self.connect(b'pub')
        self.publish(pub, b'in progress', topic=self.topic)
        mid = self.take(a, b'in progress', ack=False)
        self.publish(pub, b'queued', topic=self.topic)
        b = self.member(b'b')
        self.unsubscribe(a, self.group)
        self.take(b, b'queued')
        send(a, 0x40, mid)
        self.assert_no_delivery(a)
        self.assert_no_delivery(b)

    def test_selection_obeys_member_maximum_packet_size(self):
        a = self.member(b'a', props=b'\x27\0\0\0\x20')
        b = self.member(b'b')
        pub = self.connect(b'pub')
        self.publish(pub, b'x' * 50, topic=self.topic)
        self.take(b, b'x' * 50)
        self.publish(pub, b'short', topic=self.topic)
        self.take(a, b'short')

    def test_status_counts_groups_separately_from_active_consumers(self):
        a = self.member(b'a', props=expiry(300))
        b = self.member(b'b')
        self.subscribe(a, b'$share/audit/local/jobs/+')
        self.subscribe(b, self.topic)

        def counts():
            status = self.status()
            return status['sharedSubscriptions'], status['sharedConsumers'], status['subscriptions']

        self.assertEqual(counts(), (2, 2, 4))
        self.disconnect(a)
        self.assertEqual(counts(), (2, 1, 4))
        self.unsubscribe(b, self.group)
        self.assertEqual(counts(), (2, 0, 3))
        self.connect(b'a')
        self.assertEqual(counts(), (0, 0, 1))

    def test_offline_shared_queue_survives_smaller_reconnect_limit(self):
        a = self.member(b'a', props=expiry(300))
        self.disconnect(a)
        self.publish(self.connect(b'pub'), b'x' * 50, topic=self.topic)
        self.connect(b'a', properties=expiry(300) + b'\x27\0\0\0\x20', clean=False, reason=0x95)
        a = self.connect(b'a', properties=expiry(300), clean=False, present=True)
        self.take(a, b'x' * 50)

    def test_qos2_self_publish_multiple_groups_and_receipt_survive_together(self):
        client = self.member(b'a', props=expiry(300))
        self.subscribe(client, b'$share/other/local/jobs/+')
        body = field(self.topic) + b'\0\1\0self'
        send(client, 0x34, body)
        self.assertEqual(receive(client), (0x50, b'\0\1'))
        mids = [self.take(client, b'self', ack=False) for _ in range(2)]
        self.assertNotEqual(mids[0], mids[1])
        self.restart(True)
        client = self.connect(b'a', properties=expiry(300), clean=False, present=True)
        self.assertEqual([self.take(client, b'self', dup=True) for _ in mids], mids)
        send(client, 0x3c, body)
        self.assertEqual(receive(client), (0x50, b'\0\1'))
        send(client, 0x62, b'\0\1')
        self.assertEqual(receive(client), (0x70, b'\0\1'))
        self.assert_no_delivery(client)
