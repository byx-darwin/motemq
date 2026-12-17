"""Opt-in loopback crash test. Run after a debug build of motemq-broker and motemqctl."""
import os
import socket
import struct
import unittest

from test_broker import HOST, field, ports, receive, send
from test_sessions import SessionFixture, expiry


class CapacityRecovery(SessionFixture):
    def setUp(self):
        self.pairs = int(os.environ.get('MOTEMQ_TEST_CRASH_PAIRS', '8'))
        self.assertTrue(1 <= self.pairs <= 5000)
        self.configure()
        self.env['MOTEMQ_LIMIT_CONNECTIONS'] = str(2 * self.pairs)
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)

    def open_peer(self, name, persistent=False, resume=False):
        # Disable Keep Alive while the other clients are being provisioned.
        client = socket.create_connection(self.address, timeout=30)
        self.addCleanup(client.close)
        props = expiry(0xffffffff) if persistent else b''
        send(client, 0x10, field(b'MQTT') + bytes([5, 0xc0 if resume else 0xc2, 0, 0, len(props)])
             + props + field(name.encode()) + field(b'local') + field(self.password.encode()))
        kind, ack = receive(client)
        self.assertEqual((kind, ack[:2]), (0x20, bytes([int(resume), 0])))
        return client

    def recover(self, old):
        # Avoid exhausting ephemeral ports on repeated runs. Reopen the same Fjall directory.
        self.env['MOTEMQ_MQTT_PORT'] = ports()[0]
        self.address = (HOST, int(self.env['MOTEMQ_MQTT_PORT']))
        self.restart(True)
        for client in old:
            client.close()
        readers = [self.open_peer(f'sub-{i}', persistent=True, resume=True)
                   for i in range(self.pairs)]
        self.assertEqual(self.status()['subscriptions'], self.pairs)
        return readers

    def barrier(self, readers):
        for reader in readers:
            send(reader, 0xc0, b'')
        for reader in readers:
            self.assertEqual(receive(reader), (0xd0, b''))

    def test_inflight_survives_kill_then_final_puback_survives_second_kill(self):
        topics = [f'local/crash/{i}'.encode() for i in range(self.pairs)]
        payloads = [struct.pack('!I28x', i) for i in range(self.pairs)]
        readers = [self.open_peer(f'sub-{i}', persistent=True) for i in range(self.pairs)]
        for reader, topic in zip(readers, topics):
            self.subscribe(reader, topic)
        writers = [self.open_peer(f'pub-{i}') for i in range(self.pairs)]
        self.assertEqual(self.status()['connections'], 2 * self.pairs)
        for writer, topic, body in zip(writers, topics, payloads):
            send(writer, 0x32, field(topic) + b'\0\1\0' + body)
        for writer in writers:
            self.assertEqual(receive(writer), (0x40, b'\0\1'))
        ids = [self.downlink(reader, body, topic=topic)[0]
               for reader, topic, body in zip(readers, topics, payloads)]
        # Withhold every subscriber PUBACK until the broker has been killed.
        readers = self.recover(writers + readers)
        for reader, topic, body, mid in zip(readers, topics, payloads, ids):
            self.assertEqual(self.downlink(reader, body, dup=True, topic=topic)[0], mid)
            send(reader, 0x40, mid)
        self.barrier(readers)
        self.barrier(self.recover(readers))
        print(f'Verified {2*self.pairs} connections, {self.pairs} redeliveries, '
              f'{2*self.pairs} resumptions, no delivery after final PUBACK')


if __name__ == '__main__':
    unittest.main()
