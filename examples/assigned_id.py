"""Request an MQTT 5 Client ID and use it to resume a local session with Paho 2.1.0."""
from contextlib import contextmanager
from getpass import getpass
import os
import queue

from paho.mqtt import client as mqtt


@contextmanager
def session(password, client_id="", *, ttl=0, inbox=None):
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id,
                         protocol=mqtt.MQTTv5, reconnect_on_failure=False)
    client.username_pw_set("local", password)
    if inbox is not None:
        client.on_message = lambda c, u, msg: inbox.put(msg)
    ready = queue.Queue()
    client.on_connect = lambda c, u, flags, reason, props: ready.put(
        (reason, flags.session_present, getattr(props, "AssignedClientIdentifier", None)))
    props = mqtt.Properties(mqtt.PacketTypes.CONNECT)
    props.SessionExpiryInterval = ttl
    client.connect("127.0.0.1", int(os.getenv("MOTEMQ_MQTT_PORT", "1883")),
                   clean_start=not client_id, properties=props)
    client.loop_start()
    try:
        code, present, assigned = ready.get(timeout=5)
        if code.is_failure:
            raise RuntimeError(f"CONNECT {code}")
        if client_id:
            if not present or assigned is not None:
                raise RuntimeError("Session was not resumed")
        elif not assigned or present:
            raise RuntimeError("Missing server-assigned Client ID")
        yield client, assigned
    finally:
        client.disconnect()
        client.loop_stop()


def main():
    password = os.getenv("MOTEMQ_MQTT_PASSWORD") or getpass("Local MQTT password: ")
    with session(password, ttl=60) as (reader, identifier):
        print("Assigned Client ID =", identifier)
        topic = f"local/demo/{identifier}/data"
        grants = queue.Queue()
        reader.on_subscribe = lambda c, u, mid, codes, props: grants.put(codes[0].value)
        reader.subscribe(topic, qos=1)
        if grants.get(timeout=5) != 1:
            raise RuntimeError("Subscription denied")

    # Use an independent publisher while the reader is offline.
    with session(password) as (writer, _):
        sent = writer.publish(topic, b"queued", qos=1)
        sent.wait_for_publish(timeout=5)
        if not sent.is_published():
            raise RuntimeError("Publish timed out")

    # Install the handler before CONNECT. Queued data can follow CONNACK immediately.
    inbox = queue.Queue()
    with session(password, identifier, inbox=inbox):
        result = inbox.get(timeout=5)
        if result.topic != topic or result.payload != b"queued":
            raise RuntimeError("Unexpected offline delivery")
        print("Session Present = 1")
        print("Offline message =", result.payload.decode())


if __name__ == "__main__":
    main()
