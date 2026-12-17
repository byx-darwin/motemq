"""Local MQTT 5 request/response demo. Requires paho-mqtt 2.1.0."""
from contextlib import ExitStack
from getpass import getpass
import json
import os
import queue
import secrets

from paho.mqtt import client as mqtt


def subscribe(stack, name, password, topic):
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=name,
                         protocol=mqtt.MQTTv5, reconnect_on_failure=False)
    client.username_pw_set("local", password)
    connected, grants, inbox = queue.Queue(), queue.Queue(), queue.Queue()
    client.on_connect = lambda c, u, flags, code, props: connected.put(code)
    client.on_subscribe = lambda c, u, mid, codes, props: grants.put(codes[0])
    client.on_message = lambda c, u, msg: inbox.put(msg)
    client.connect("127.0.0.1", int(os.getenv("MOTEMQ_MQTT_PORT", "1883")), clean_start=True)
    client.loop_start()
    stack.callback(client.loop_stop)
    stack.callback(client.disconnect)
    reason = connected.get(timeout=5)
    if reason.is_failure:
        raise RuntimeError(f"CONNECT {reason}")
    client.subscribe(topic, qos=1)
    granted = grants.get(timeout=5)
    if granted.value != 1:
        raise RuntimeError(f"SUBACK {granted}")
    return client, inbox


def main():
    password = os.getenv("MOTEMQ_MQTT_PASSWORD") or getpass("Local MQTT password: ")
    run = secrets.token_hex(6)
    command = f"local/demo/{run}/read"
    reply = f"local/demo/{run}/result"
    with ExitStack() as stack:
        requester, replies = subscribe(stack, f"ops-{run}", password, reply)
        device, requests = subscribe(stack, f"sensor-{run}", password, command)

        props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
        props.PayloadFormatIndicator = 1
        props.ContentType = "text/plain"
        props.ResponseTopic = reply
        props.CorrelationData = secrets.token_bytes(16)
        props.MessageExpiryInterval = 5
        requester.publish(command, b"temperature", qos=1, properties=props)

        request = requests.get(timeout=5)
        if (request.topic != command or request.payload != b"temperature" or request.retain
                or getattr(request.properties, "PayloadFormatIndicator", None) != 1
                or getattr(request.properties, "ContentType", None) != "text/plain"
                or getattr(request.properties, "ResponseTopic", None) != reply):
            raise ValueError("Unexpected request or reply destination")
        answer = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
        answer.CorrelationData = request.properties.CorrelationData
        answer.PayloadFormatIndicator = 1
        answer.ContentType = "application/json"
        data = json.dumps({"temperature": 21}).encode("utf-8")
        device.publish(request.properties.ResponseTopic, data, qos=1, properties=answer)

        result = replies.get(timeout=5)
        if (result.topic != reply or result.retain
                or getattr(result.properties, "CorrelationData", None) != props.CorrelationData):
            raise ValueError("Unmatched response")
        if (getattr(result.properties, "PayloadFormatIndicator", None) != 1
                or getattr(result.properties, "ContentType", None) != "application/json"):
            raise ValueError("Unexpected response format")
        print("temperature =", json.loads(result.payload.decode("utf-8"))["temperature"])


if __name__ == "__main__":
    main()
