import argparse
from logger import Logger, Event, EventType
import paho.mqtt.client as mqtt 
from config import Config, SEND_TOPIC
from paho.mqtt.enums import CallbackAPIVersion
import logging
import time
from pathlib import Path
import json


logging.basicConfig(level=logging.DEBUG)

parser = argparse.ArgumentParser()
parser.add_argument('name',help='the run name used for the log file')
parser.add_argument("-c","--count", type=int,required=True, help="the number of messages to send")
parser.add_argument("-r","--rate", type=int,required=True, help="the rate at which messages are sent")
parser.add_argument("--cloud", action='store_true', help="configure wether to connect to cloud or local broker")
args = parser.parse_args()

COUNT,RATE,CLOUD,NAME = args.count, args.rate, args.cloud, args.name
settings = Config.load_config(cloud=CLOUD)

MSG_LIST = ['LIGHT_ON','LIGHT_OF']
logger = Logger(path=Path(__file__).parent.resolve(),run=NAME)

def on_connect(client, userdata, flags, reason_code, properties):
    print('publisher is connected')

def run(client: mqtt.Client) -> list[mqtt.MQTTMessageInfo]:
    infos = []
    for i in range(COUNT):
        sent_ns = time.time_ns()  # taken first: it goes inside the payload
        msg = json.dumps({'data':'OFF' if i % 2 == 0 else 'ON', 'seq': i, 'sent_ns': sent_ns}).encode('UTF-8')
        infos.append(client.publish(topic=SEND_TOPIC, payload=msg, qos=1))
        # log after publish so file I/O doesn't sit between the timestamp and the send
        logger.log(Event(name='sender', seq=i, event=EventType.SEND, time_ns=sent_ns))
        time.sleep(1 / RATE)
    return infos

client = mqtt.Client(CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.connect(settings.host, settings.port, 60)
client.loop_start()

# connect() only queues CONNECT; the loop thread finishes the handshake
while not client.is_connected():
    time.sleep(0.01)

infos = run(client=client)

# publish() only queues; wait until the broker has acked every message (QoS 1)
for info in infos:
    try:
        info.wait_for_publish(timeout=10)
    except RuntimeError as e:
        print(f'mid {info.mid} failed: {e}')
unacked = sum(not info.is_published() for info in infos)
if unacked:
    print(f'{unacked} message(s) never acked by the broker')

# disconnect() also just queues DISCONNECT, so the loop must still be running to send it
client.disconnect()
client.loop_stop()
