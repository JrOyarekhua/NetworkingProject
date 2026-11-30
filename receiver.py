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
parser.add_argument("--cloud", action='store_true', help="connect to cloud or local")
args = parser.parse_args()

CLOUD,NAME = args.cloud, args.name
settings = Config.load_config(cloud=CLOUD)

logger = Logger(path=Path(__file__).parent.resolve(), run=NAME)

def on_connect(client, userdata, flags, reason_code, properties):
    print('receiver is connected')
    client.subscribe(SEND_TOPIC, qos=1)

def on_message(client, userdata, msg):
    arrival_ns = time.time_ns() 
    payload = json.loads(msg.payload.decode('UTF-8'))
    logger.log(Event(name='receiver', seq=payload['seq'], event=EventType.ARRIVAL, time_ns=arrival_ns))

client = mqtt.Client(CallbackAPIVersion.VERSION2, client_id='receiver', clean_session=False)
client.on_connect = on_connect
client.on_message = on_message
client.connect(settings.host, settings.port, 60)


try:
    client.loop_forever()
except KeyboardInterrupt:
    client.disconnect()

