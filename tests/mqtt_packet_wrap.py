"""Opt-in TCP recovery test for a private body replaced by a shared body at wrap."""
import os
import socket
import struct
import unittest

from test_broker import field, receive, send
from test_enhanced_auth import packet, transmit
from test_sessions import SessionFixture, expiry, publish_frame


class PacketWrap(SessionFixture):
    def test_reused_packet_id_restores_only_its_new_broadcast(self):
        props = expiry(0xffffffff)
        topic = b'local/data'
        first = b'\0\1'
        reader = self.connect(b'primary', properties=props)
        self.subscribe(reader, topic)
        source = self.connect(b'writer')
        for sock in (reader, source):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.settimeout(30)
        self.publish(source, b'private')
        self.assertEqual(self.downlink(reader, b'private')[0], first)

        # Leave ID 1 live while acknowledging every other packet. No on-disk
        # fixture or artificial assignment of the broker's next ID is needed.
        for start in range(2, 65536, 16):
            ids = range(start, min(start + 16, 65536))
            source.sendall(b''.join(publish_frame(i, struct.pack('!H', i)) for i in ids))
            for i in ids:
                self.assertEqual(receive(source), (0x40, struct.pack('!H', i)))
            confirmed = bytearray()
            for i in ids:
                mid = struct.pack('!H', i)
                self.assertEqual(self.downlink(reader, mid)[0], mid)
                confirmed += b'\x40\2' + mid
            # One held packet plus two full bursts would exceed 32 if the
            # publisher got ahead of the ACKs on the other connection.
            reader.sendall(confirmed + b'\xc0\0')
            self.assertEqual(receive(reader), (0xd0, b''))
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 1)

        other = self.connect(b'offline', properties=props)
        self.subscribe(other, topic)
        self.disconnect(other)
        body = bytes(range(256)) * 2
        prefix = field(topic) + first + b'\0'
        before = int(self.status()['mqttStorage']['commits'])
        # By default wait for the ID to be freed. In the optional race the
        # ACK and replacement can land in a single durable commit.
        race = os.environ.get('MOTEMQ_TEST_WRAP_RACE') == '1'
        send(reader, 0x40, first)
        if not race:
            send(reader, 0xc0, b'')
            self.assertEqual(receive(reader), (0xd0, b''))
        transmit(source, 0x32, prefix + body)
        self.assertEqual(receive(source), (0x40, first))
        kind, data = packet(reader)
        reused = data[len(field(topic)):len(field(topic))+2]
        self.assertEqual((kind, data), (0x32, field(topic) + reused + b'\0' + body))
        if race and reused == b'\0\2':
            # Cross-socket ordering is not guaranteed. An earlier publication
            # must skip the occupied ID and replay under the ID it received.
            print('Publication preceded ACK, packet 1 was still occupied')
            send(reader, 0xc0, b'')
            self.assertEqual(receive(reader), (0xd0, b''))
        else:
            self.assertEqual(reused, first)
        stats = self.status()['mqttStorage']
        self.assertEqual(stats['pendingDeliveries'], 2)
        print('Primary packet ID', int.from_bytes(reused, 'big'),
              'commits spanning ACK and broadcast', int(stats['commits']) - before)

        self.restart(True)
        for name, expected, mid in [(b'primary', 0x3a, reused), (b'offline', 0x32, first)]:
            sub = self.connect(name, clean=False, present=True, properties=props)
            self.assertEqual(packet(sub), (expected, field(topic) + mid + b'\0' + body))
            send(sub, 0x40, mid)
            self.assert_no_delivery(sub)
        self.restart(True)
        self.assertEqual(self.status()['mqttStorage']['pendingDeliveries'], 0)


if __name__ == '__main__':
    unittest.main()
