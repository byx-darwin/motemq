"""Observe MQTT 5 Server Keep Alive on a local MoteMQ broker using Paho 2.1.0."""
from getpass import getpass
import os
import queue
import time

from paho.mqtt import client as mqtt


def main():
    password = os.getenv("MOTEMQ_MQTT_PASSWORD") or getpass("Local MQTT password: ")
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="",
                         protocol=mqtt.MQTTv5, reconnect_on_failure=False)
    client.username_pw_set("local", password)
    ready = queue.Queue()
    client.on_connect = lambda c, u, flags, reason, props: ready.put((reason, props))
    # Set the same timer on both ends. Paho 2.1.0 exposes the property but
    # may still schedule PINGREQ using the value passed to connect().
    seconds = 2
    client.connect("127.0.0.1", int(os.getenv("MOTEMQ_MQTT_PORT", "1883")),
                   keepalive=seconds, clean_start=True)
    client.loop_start()
    try:
        code, props = ready.get(timeout=5)
        if code.is_failure:
            raise RuntimeError(f"CONNECT {code}")
        interval = getattr(props, "ServerKeepAlive", None)
        if interval != seconds:
            raise RuntimeError(f"Received {interval!r}. Start with MOTEMQ_SERVER_KEEP_ALIVE=2")
        print("Server Keep Alive =", interval)
        # No application traffic for longer than the server's three-second timeout.
        time.sleep(4)
        if not client.is_connected():
            raise RuntimeError("Connection lost while idle")
        result = client.publish(f"local/demo/{props.AssignedClientIdentifier}/status",
                                b"alive", qos=1)
        result.wait_for_publish(timeout=5)
        if not result.is_published():
            raise RuntimeError("Publish timed out")
        print("QoS 1 acknowledged after 4 idle seconds")
    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
