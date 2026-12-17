"""One MQTT 3.1.1 meter, a reading and a command reply. Requires paho-mqtt 2.1.0."""
import argparse
from getpass import getpass
import os
import queue
import secrets

from paho.mqtt import client as mqtt

UP = "local/meter01/up"
DOWN = "local/meter01/down"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int)
    parser.add_argument("--ca", help="PEM CA for the broker certificate")
    parser.add_argument("--cert", help="PEM client certificate for mutual TLS")
    parser.add_argument("--key", help="PEM client key for mutual TLS")
    args = parser.parse_args()
    if args.host != "127.0.0.1" and not args.ca:
        parser.error("Provide --ca for TLS when connecting outside loopback")
    if bool(args.cert) != bool(args.key) or (args.cert and not args.ca):
        parser.error("Use --cert and --key together with --ca")
    if args.port is not None and not 1 <= args.port <= 65535:
        parser.error("Choose a port from 1 to 65535")
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv311,
                         client_id="meter-demo-" + secrets.token_hex(5),
                         clean_session=True, reconnect_on_failure=False)
    if args.ca:
        client.tls_set(ca_certs=args.ca, certfile=args.cert, keyfile=args.key)
    client.username_pw_set("meter01", os.getenv("MOTEMQ_DEVICE_PASSWORD") or getpass("meter01 密码 "))
    ready, grants, commands = queue.Queue(), queue.Queue(), queue.Queue(maxsize=1)
    client.on_connect = lambda c, u, flags, code, props: ready.put(code)
    client.on_subscribe = lambda c, u, mid, codes, props: grants.put(codes[0])

    def receive(c, u, message):
        if message.topic == DOWN and not message.retain and message.payload == b"ping" and commands.empty():
            commands.put_nowait(True)

    def publish(body):
        receipt = client.publish(UP, body, qos=1)
        receipt.wait_for_publish(timeout=5)
        if not receipt.is_published():
            raise SystemExit("Broker 未确认上行消息")
        print(UP, body.decode(), flush=True)

    client.on_message = receive
    client.connect(args.host, args.port or (8883 if args.ca else 1883), keepalive=30)
    client.loop_start()
    try:
        code = ready.get(timeout=5)
        if code.is_failure:
            raise SystemExit(f"登录失败 {code}")
        client.subscribe(DOWN, qos=1)
        if grants.get(timeout=5).is_failure:
            raise SystemExit("订阅失败，请检查 meter01 的主题权限")
        publish(b'{"temperature":24}')
        print(f"请在 60 秒内向 {DOWN} 发布 ping，关闭保留消息", flush=True)
        commands.get(timeout=60)
        publish(b"pong")
    except queue.Empty:
        raise SystemExit("等待超时，请检查连接、主题和下行内容") from None
    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
