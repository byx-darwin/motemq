"""SCRAM-SHA-256 with a local MoteMQ test account. Requires scramp==1.4.6."""
from getpass import getpass
from io import BytesIO
import os
import secrets
import socket
import sys

from scramp import ScramClient

METHOD = 'SCRAM-SHA-256'


def field(value):
    return len(value).to_bytes(2, 'big') + value


def length(value):
    if value < 128:
        return bytes([value])
    return bytes([(value & 127) | 128]) + length(value >> 7)


def send(sock, kind, header, message, payload=b''):
    props = b'\x15' + field(METHOD.encode()) + b'\x16' + field(message.encode())
    body = header + length(len(props)) + props + payload
    sock.sendall(bytes([kind]) + length(len(body)) + body)


def read(stream, count):
    value = stream.read(count)
    if len(value) != count:
        raise EOFError('Connection closed during MQTT authentication')
    return value


def read_length(stream):
    value = 0
    for shift in range(0, 28, 7):
        digit = read(stream, 1)[0]
        value |= (digit & 127) << shift
        if digit < 128:
            return value
    raise ValueError('Invalid MQTT length')


def receive(stream, expected_kind, expected_reason):
    kind = read(stream, 1)[0]
    size = read_length(stream)
    if size > 65536:
        raise ValueError('Oversize MQTT reply')
    body = BytesIO(read(stream, size))
    if kind == 0x20:
        read(body, 1)  # CONNACK flags
    reason = read(body, 1)[0]
    if (kind, reason) != (expected_kind, expected_reason):
        raise ValueError(f'MQTT packet 0x{kind:02x}, reason 0x{reason:02x}')
    # Decode the properties emitted by MoteMQ. This example has no subscriptions.
    fields = BytesIO(read(body, read_length(body)))
    props = {}
    widths = {0x13: 2, 0x21: 2, 0x22: 2, 0x25: 1, 0x27: 4, 0x28: 1, 0x29: 1, 0x2a: 1}
    while key := fields.read(1):
        key = key[0]
        width = (int.from_bytes(read(fields, 2), 'big') if key in (0x12, 0x15, 0x16)
                 else widths[key])
        if key in props:
            raise ValueError('Duplicate property')
        props[key] = read(fields, width)
    if props.get(0x15) != METHOD.encode() or body.read():
        raise ValueError('Unexpected authentication response')
    return props[0x16].decode()


def run(username, password, port):
    with socket.create_connection(('127.0.0.1', port), timeout=6) as sock, sock.makefile('rb') as stream:
        for initial in (True, False):
            client = ScramClient([METHOD], username, password)
            first = client.get_client_first()
            if initial:
                # MQTT 5, Clean Start, 30 seconds, no User Name or Password field.
                send(sock, 0x10, field(b'MQTT') + b'\5\2\0\x1e', first,
                     field(secrets.token_hex(10).encode()))
            else:
                send(sock, 0xf0, b'\x19', first)
            challenge = receive(stream, 0xf0, 0x18)
            if not challenge.endswith(',i=600000'):
                raise ValueError('Unexpected iteration count')
            client.set_server_first(challenge)
            send(sock, 0xf0, b'\x18', client.get_client_final())
            client.set_server_final(receive(stream, 0x20 if initial else 0xf0, 0))
            print('CONNACK verified' if initial else 'Re-authentication verified')
        sock.sendall(b'\xe0\0')


if __name__ == '__main__':
    run(sys.argv[1] if len(sys.argv) == 2 else 'station', getpass('MQTT password: '),
        int(os.getenv('MOTEMQ_MQTT_PORT', '1883')))
