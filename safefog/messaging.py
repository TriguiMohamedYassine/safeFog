import json
import os
import queue
from threading import Event

import paho.mqtt.client as mqtt


class Bus:
    def __init__(self, role, subscriptions):
        self.connected = Event()
        self.closing = Event()
        self.inbound = queue.Queue(maxsize=512)
        self.dropped = 0
        self.subscriptions = subscriptions
        self.role = role
        self.status_topic = f"factory/status/{os.environ['FOG']}/{role}"
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=role,
                                  clean_session=role.endswith("simulator"), manual_ack=True)
        self.client.username_pw_set(os.environ["MQTT_USER"], os.environ["MQTT_PASSWORD"])
        self.client.max_queued_messages_set(128)
        self.client.reconnect_delay_set(min_delay=1, max_delay=5)
        self.client.will_set(self.status_topic, '{"online":false}', qos=1, retain=True)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = lambda *_: self.connected.clear()
        self.client.on_message = self.on_message
        self.client.connect_async(os.environ["MQTT_HOST"], 1883, 10)
        self.client.loop_start()

    def on_connect(self, client, userdata, flags, code, properties):
        if not code.is_failure:
            if self.subscriptions:
                client.subscribe(self.subscriptions)
            self.connected.set()

    def on_message(self, client, userdata, message):
        if len(message.payload) > 32768:
            self.dropped += 1
            self.ack(message)
            return
        if message.qos:
            while not self.closing.is_set():
                try:
                    self.inbound.put(message, timeout=0.1)
                    return
                except queue.Full:
                    continue
        else:
            try:
                self.inbound.put_nowait(message)
            except queue.Full:
                self.dropped += 1

    def ack(self, message):
        if message.qos:
            self.client.ack(message.mid, message.qos)

    def publish(self, topic, payload, qos=0, retain=False):
        if self.connected.is_set():
            return self.client.publish(topic, payload, qos=qos, retain=retain)
        return None

    def status(self, **values):
        self.publish(self.status_topic, json.dumps(dict(online=True, **values)), retain=True)

    def close(self):
        self.closing.set()
        info = self.publish(self.status_topic, '{"online":false}', qos=1, retain=True)
        if info:
            try:
                info.wait_for_publish(timeout=1)
            except RuntimeError:
                pass
        self.client.disconnect()
        self.client.loop_stop()


class Outbox:
    def __init__(self):
        self.inflight = None

    def tick(self, bus, store):
        if self.inflight:
            key, info = self.inflight
            if info.is_published():
                store.ack(key)
                self.inflight = None
        if self.inflight is None:
            first = store.pending(limit=1)
            if first:
                key, topic, payload = first[0]
                info = bus.publish(topic, payload, qos=1)
                if info and info.rc == mqtt.MQTT_ERR_SUCCESS:
                    self.inflight = key, info

