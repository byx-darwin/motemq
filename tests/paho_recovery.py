"""Optional independent MQTT 5 interop check. Requires paho-mqtt 2.1.0."""
import queue
import threading
import time
import unittest

from paho.mqtt import client as mqtt

from test_broker import BrokerFixture, ports
from test_tls import TlsFixture


class PahoRecovery(BrokerFixture):
    tls_options = None
    websocket_port = None

    def configure(self):
        super().configure()
        if self.websocket_port:
            self.env[self.websocket_port] = ports()[0]

    def client(self, name, resume=False, will_topic=None, assigned_ids=None, keepalive=60):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=name,
                             protocol=mqtt.MQTTv5, manual_ack=True, reconnect_on_failure=False,
                             transport="websockets" if self.websocket_port else "tcp")
        client.username_pw_set("local", self.password)
        if will_topic:
            will = mqtt.Properties(mqtt.PacketTypes.WILLMESSAGE)
            will.WillDelayInterval = 1
            will.MessageExpiryInterval = 60
            client.will_set(will_topic, b"offline", qos=1, retain=True, properties=will)
        if self.tls_options:
            client.tls_set(**self.tls_options)
        ready = queue.Queue()
        messages = queue.Queue()
        client.on_connect = lambda c, u, flags, code, props: ready.put(
            (code.is_failure, flags.session_present, getattr(props, 'TopicAliasMaximum', 0),
             getattr(props, 'SubscriptionIdentifierAvailable', None),
             getattr(props, 'AssignedClientIdentifier', None),
             getattr(props, 'ServerKeepAlive', None)))
        client.on_message = lambda c, u, message: messages.put(message)
        props = mqtt.Properties(mqtt.PacketTypes.CONNECT)
        props.SessionExpiryInterval = 600
        props.ReceiveMaximum = 1
        host, port = self.address
        if self.websocket_port:
            client.ws_set_options(path="/mqtt")
            port = int(self.env[self.websocket_port])
        client.connect(host, port, keepalive=keepalive, clean_start=not resume, properties=props)
        client.loop_start()
        self.addCleanup(client.loop_stop)
        self.addCleanup(client.disconnect)
        *flags, assigned, interval = ready.get(timeout=4)
        configured = self.env.get("MOTEMQ_SERVER_KEEP_ALIVE")
        self.assertEqual(interval, None if configured is None else int(configured))
        self.assertEqual(flags, [False, resume, 32, 1])
        if assigned_ids is None:
            self.assertIsNone(assigned)
        else:
            self.assertRegex(assigned, r'^[a-zA-Z0-9]{23}$')
            assigned_ids.append(assigned)
        return client, messages

    def test_server_keep_alive_with_compatible_client_timer(self):
        self.stop(self.broker)
        self.env["MOTEMQ_SERVER_KEEP_ALIVE"] = "2"
        self.broker = self.start("motemq-broker")
        self.wait_for(self.broker, self.address)
        # Paho 2.1.0 exposes ServerKeepAlive but keeps its original timer.
        client, _ = self.client("heartbeat", keepalive=2)
        time.sleep(3.6)  # Longer than the server's 3 second idle timeout.
        self.assertTrue(client.is_connected())
        receipt = client.publish("local/status", b"still here", qos=1)
        receipt.wait_for_publish(timeout=4)
        self.assertTrue(receipt.is_published())

    def test_server_assigned_id_reconnect(self):
        ids = []
        sub, _ = self.client("", assigned_ids=ids)
        grants = queue.Queue()
        sub.on_subscribe = lambda c, u, mid, codes, props: grants.put(codes[0].value)
        sub.subscribe("local/data", qos=1)
        self.assertEqual(grants.get(timeout=3), 1)
        sub.disconnect()
        sub.loop_stop()
        pub, _ = self.client("assigned-pub")
        receipt = pub.publish("local/data", b"offline", qos=1)
        receipt.wait_for_publish(timeout=4)
        self.assertTrue(receipt.is_published())
        resumed, inbox = self.client(ids[0], resume=True)
        msg = inbox.get(timeout=3)
        self.assertEqual((msg.topic, msg.payload), ("local/data", b"offline"))
        self.assertEqual(resumed.ack(msg.mid, 1), mqtt.MQTT_ERR_SUCCESS)

    def test_payload_format_and_content_type(self):
        sub, inbox = self.client("format-reader")
        grants = queue.Queue()
        sub.on_subscribe = lambda c, u, mid, codes, props: grants.put(codes[0].value)
        sub.subscribe("local/data", qos=1)
        self.assertEqual(grants.get(timeout=3), 1)
        pub, _ = self.client("format-writer")
        for indicator, media, payload in [
            (1, "application/json", '{"temp":"21℃"}'.encode()),
            (0, "application/octet-stream", b"\0\xff\x80"),
            (None, "自定义", b"\xff"),
        ]:
            props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
            props.ContentType = media
            if indicator is not None:
                props.PayloadFormatIndicator = indicator
            receipt = pub.publish("local/data", payload, qos=1, properties=props)
            receipt.wait_for_publish(timeout=4)
            self.assertTrue(receipt.is_published())
            result = inbox.get(timeout=3)
            self.assertEqual(result.payload, payload)
            self.assertEqual(result.properties.ContentType, media)
            self.assertEqual(getattr(result.properties, "PayloadFormatIndicator", None), indicator)
            self.assertEqual(sub.ack(result.mid, 1), mqtt.MQTT_ERR_SUCCESS)

    def test_request_response_with_binary_correlation(self):
        requester, replies = self.client("requester")
        device, requests = self.client("responder")
        command, reply = "local/device/read", "local/回复/ops"
        grants = queue.Queue()
        for client, topic in [(requester, reply), (device, command)]:
            client.on_subscribe = lambda c, u, mid, reasons, props: grants.put(reasons[0].value)
            client.subscribe(topic, qos=1)
            self.assertEqual(grants.get(timeout=3), 1)

        props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
        props.ResponseTopic = reply
        props.CorrelationData = b"\0\xff\x80id"
        props.UserProperty = [("type", "read")]
        receipt = requester.publish(command, b"temperature", qos=1, properties=props)
        receipt.wait_for_publish(timeout=4)
        self.assertTrue(receipt.is_published())
        request = requests.get(timeout=3)
        self.assertEqual((request.topic, request.payload), (command, b"temperature"))
        self.assertEqual(request.properties.ResponseTopic, reply)
        self.assertEqual(request.properties.CorrelationData, props.CorrelationData)
        self.assertEqual(request.properties.UserProperty, props.UserProperty)
        self.assertEqual(device.ack(request.mid, 1), mqtt.MQTT_ERR_SUCCESS)

        answer = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
        answer.CorrelationData = request.properties.CorrelationData
        receipt = device.publish(request.properties.ResponseTopic, b"21", qos=1, properties=answer)
        receipt.wait_for_publish(timeout=4)
        self.assertTrue(receipt.is_published())
        result = replies.get(timeout=3)
        self.assertEqual((result.topic, result.payload, result.properties.CorrelationData),
                         (reply, b"21", props.CorrelationData))
        self.assertFalse(hasattr(result.properties, "ResponseTopic"))
        self.assertEqual(requester.ack(result.mid, 1), mqtt.MQTT_ERR_SUCCESS)

    def test_ordered_user_properties(self):
        sub, inbox = self.client("property-sub")
        grants = queue.Queue()
        sub.on_subscribe = lambda c, u, mid, reasons, props: grants.put(reasons[0].value)
        subscription = mqtt.Properties(mqtt.PacketTypes.SUBSCRIBE)
        subscription.UserProperty = [("trace", "subscription-only")]
        subscription.SubscriptionIdentifier = 128
        sub.subscribe("local/+/data", qos=1, properties=subscription)
        self.assertEqual(grants.get(timeout=3), 1)
        pub, _ = self.client("property-pub")
        props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
        pairs = [("device", "001"), ("tag", "温度"), ("request", "r" * 150), ("tag", "℃")]
        props.UserProperty = pairs
        receipt = pub.publish("local/room/data", b"21", qos=1, properties=props)
        receipt.wait_for_publish(timeout=4)
        self.assertTrue(receipt.is_published())
        message = inbox.get(timeout=3)
        self.assertEqual((message.topic, message.payload), ("local/room/data", b"21"))
        self.assertEqual(message.properties.UserProperty, pairs)
        self.assertEqual(message.properties.SubscriptionIdentifier, [128])
        self.assertEqual(sub.ack(message.mid, 1), mqtt.MQTT_ERR_SUCCESS)

    def test_overlapping_subscription_identifiers(self):
        sub, inbox = self.client("identified-sub")
        grants = queue.Queue()
        sub.on_subscribe = lambda c, u, mid, reasons, props: grants.put(reasons[0].value)
        for key, number in [("local/+/data", 128), ("local/#", 268435455)]:
            props = mqtt.Properties(mqtt.PacketTypes.SUBSCRIBE)
            props.SubscriptionIdentifier = number
            sub.subscribe(key, qos=1, properties=props)
            self.assertEqual(grants.get(timeout=3), 1)
        pub, _ = self.client("identified-pub")
        receipt = pub.publish("local/room/data", b"sample", qos=1)
        receipt.wait_for_publish(timeout=4)
        self.assertTrue(receipt.is_published())
        message = inbox.get(timeout=3)
        self.assertEqual((message.topic, message.payload), ("local/room/data", b"sample"))
        self.assertCountEqual(message.properties.SubscriptionIdentifier, [128, 268435455])
        self.assertEqual(sub.ack(message.mid, 1), mqtt.MQTT_ERR_SUCCESS)
        with self.assertRaises(queue.Empty):
            inbox.get(timeout=0.2)

    def test_publish_with_topic_alias_to_ordinary_subscriber(self):
        sub, inbox = self.client("alias-reader")
        grants = queue.Queue()
        sub.on_subscribe = lambda c, u, mid, reasons, props: grants.put(reasons[0].value)
        sub.subscribe("local/+/data", qos=1)
        self.assertEqual(grants.get(timeout=3), 1)
        pub, _ = self.client("alias-source")
        props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
        props.TopicAlias = 7
        for topic in ("local/one/data", "local/two/data"):
            for raw, payload in [(topic, b"bind"), ("", b"reuse")]:
                receipt = pub.publish(raw, payload, qos=1, properties=props)
                receipt.wait_for_publish(timeout=4)
                self.assertTrue(receipt.is_published())
                msg = inbox.get(timeout=3)
                self.assertEqual((msg.topic, msg.payload, msg.qos), (topic, payload, 1))
                self.assertFalse(hasattr(msg.properties, "TopicAlias"))
                self.assertEqual(sub.ack(msg.mid, 1), mqtt.MQTT_ERR_SUCCESS)

    def test_shared_workers_split_eight_jobs(self):
        workers = [self.client(name) for name in ("worker-a", "worker-b")]
        grants = queue.Queue()
        for client, _ in workers:
            client.on_subscribe = lambda c, u, mid, reasons, props: grants.put(reasons[0].value)
            client.subscribe("$share/workers/local/+/data", qos=1)
            self.assertEqual(grants.get(timeout=3), 1)
        pub, _ = self.client("source")
        jobs = [str(i).encode() for i in range(8)]
        for job in jobs:
            receipt = pub.publish("local/test/data", job, qos=1)
            receipt.wait_for_publish(timeout=4)
            self.assertTrue(receipt.is_published())
        for index, (client, inbox) in enumerate(workers):
            for expected in jobs[index::2]:
                message = inbox.get(timeout=3)
                self.assertEqual((message.topic, message.payload, message.qos),
                                 ("local/test/data", expected, 1))
                self.assertEqual(client.ack(message.mid, 1), mqtt.MQTT_ERR_SUCCESS)
            with self.assertRaises(queue.Empty):
                inbox.get(timeout=0.2)

    def test_qos2_end_to_end_and_offline_replay(self):
        sub, messages = self.client("qos2-sub")
        granted = queue.Queue()
        sub.on_subscribe = lambda c, u, mid, reasons, props: granted.put(reasons[0].value)
        sub.subscribe("local/+/data", qos=2)
        self.assertEqual(granted.get(timeout=3), 2)
        pub, _ = self.client("qos2-pub")

        def publish(payload):
            receipt = pub.publish("local/demo/data", payload, qos=2)
            receipt.wait_for_publish(timeout=4)
            self.assertTrue(receipt.is_published())

        payload = bytes(range(256)) * 128
        publish(payload)
        first = messages.get(timeout=3)
        self.assertEqual((first.qos, first.payload), (2, payload))
        publish(b"after-completion")
        with self.assertRaises(queue.Empty):
            messages.get(timeout=0.2)
        self.assertEqual(sub.ack(first.mid, 2), mqtt.MQTT_ERR_SUCCESS)
        second = messages.get(timeout=3)
        self.assertEqual((second.qos, second.payload), (2, b"after-completion"))
        self.assertEqual(sub.ack(second.mid, 2), mqtt.MQTT_ERR_SUCCESS)
        sub.disconnect()
        sub.loop_stop()
        publish(b"offline")
        self.broker.kill()
        self.broker.wait(timeout=4)
        self.broker = self.start("motemq-broker")
        self.wait_for(self.broker, self.address)
        resumed, messages = self.client("qos2-sub", resume=True)
        replay = messages.get(timeout=3)
        self.assertEqual((replay.qos, replay.payload), (2, b"offline"))
        self.assertEqual(resumed.ack(replay.mid, 2), mqtt.MQTT_ERR_SUCCESS)
        with self.assertRaises(queue.Empty):
            messages.get(timeout=0.2)

    def test_retained_online_status_is_replaced_by_delayed_will(self):
        topic = "local/sensor/status"
        sensor, _ = self.client("sensor", will_topic=topic)
        receipt = sensor.publish(topic, b"online", qos=1, retain=True)
        receipt.wait_for_publish(timeout=3)
        self.assertTrue(receipt.is_published())
        sub, messages = self.client("monitor")
        sub.subscribe("local/+/status", qos=1)
        online = messages.get(timeout=3)
        self.assertEqual((online.payload, online.retain), (b"online", True))
        sub.ack(online.mid, 1)
        sensor.disconnect(reasoncode=mqtt.ReasonCode(mqtt.PacketTypes.DISCONNECT,
                                                    "Disconnect with will message"))
        with self.assertRaises(queue.Empty):
            messages.get(timeout=0.2)
        offline = messages.get(timeout=4)
        self.assertEqual((offline.payload, offline.retain), (b"offline", False))
        sub.ack(offline.mid, 1)
        late, replay = self.client("late")
        late.subscribe(topic, qos=1)
        status = replay.get(timeout=3)
        self.assertEqual((status.payload, status.retain), (b"offline", True))
        self.assertTrue(0 < status.properties.MessageExpiryInterval <= 60)
        late.ack(status.mid, 1)

    def test_manual_ack_and_offline_delivery(self):
        subscriber, messages = self.client("paho-sub")
        subscribed = threading.Event()
        subscriber.on_subscribe = lambda *args: subscribed.set()
        subscriber.subscribe("local/+/data", qos=1)
        self.assertTrue(subscribed.wait(timeout=3))
        publisher, _ = self.client("paho-pub")
        first = bytes(range(256)) * 4
        receipt = publisher.publish("local/test/data", first, qos=1)
        receipt.wait_for_publish(timeout=3)
        self.assertTrue(receipt.is_published())
        message = messages.get(timeout=3)
        self.assertEqual((message.payload, message.dup), (first, False))
        subscriber.disconnect()
        subscriber.loop_stop()
        receipt = publisher.publish("local/test/data", b"offline", qos=1)
        receipt.wait_for_publish(timeout=3)
        self.assertTrue(receipt.is_published())
        self.broker.kill()
        self.broker.wait(timeout=4)
        self.broker = self.start("motemq-broker")
        self.wait_for(self.broker, self.address)
        resumed, messages = self.client("paho-sub", resume=True)
        replay = messages.get(timeout=3)
        self.assertEqual((replay.payload, replay.mid, replay.dup), (first, message.mid, True))
        with self.assertRaises(queue.Empty):
            messages.get(timeout=0.2)
        self.assertEqual(resumed.ack(replay.mid, 1), mqtt.MQTT_ERR_SUCCESS)
        offline = messages.get(timeout=3)
        self.assertEqual((offline.payload, offline.dup), (b"offline", False))
        self.assertEqual(resumed.ack(offline.mid, 1), mqtt.MQTT_ERR_SUCCESS)


class MutualRecovery(TlsFixture, PahoRecovery):
    def setUp(self):
        super().setUp()
        self.start_bound_client()
        self.tls_options = dict(ca_certs=str(self.pki / 'root.crt'),
                                certfile=str(self.pki / 'reader.crt'),
                                keyfile=str(self.pki / 'reader.key'))


class WebSocketRecovery(PahoRecovery):
    websocket_port = "MOTEMQ_WS_PORT"


class MutualWebSocketRecovery(MutualRecovery):
    websocket_port = "MOTEMQ_WSS_PORT"


if __name__ == "__main__":
    unittest.main()
