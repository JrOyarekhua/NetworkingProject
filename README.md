# Smart-Home Messaging: Cloud vs. Local Hub

> 🚧 **Work in progress.** The design is still being finalized and the code is incomplete.

Measures how latency, message loss and duplication degrade for a **cloud MQTT broker** versus a **local hub broker** under normal, degraded and offline network conditions, to find out whether a local hub is the more reliable option for in-home smart-home commands.

**Scope:** commands that start and end inside the home. Remote control from outside the home is out of scope.

## How it works

Publish/subscribe over MQTT (TCP). Both setups are identical except for where the broker runs.

| Configuration | Test machine (home)      | Broker                                   |
|---------------|--------------------------|------------------------------------------|
| Local         | Sender, receiver, logger | Separate device on the home network      |
| Cloud         | Sender, receiver, logger | Hosted server, reached over the internet |

- **Sender** publishes commands carrying a sequence number and a send timestamp, and logs every sequence number it sends.
- **Receiver** subscribes to the command topic and timestamps each message on arrival.
- **Logger** writes CSVs: the sender's log (sequence number, send time) and the receiver's log (sequence number, send time, arrival time, arrival count).
- **Broker** and MQTT client library (`paho-mqtt`) are off-the-shelf.

**What's measured:** one-way latency from sender to broker to receiver, i.e. how long until a command reaches the device. Sender and receiver run on the same machine and read the same system clock (`time.time_ns()`), so no clock synchronization is needed. If they are ever split across devices, the clocks must be tightly synced: NTP error of a few ms is about as large as the local hub's latency.

Planned settings: QoS 1 on both hops, persistent sessions, and sequence numbers in the payload to detect loss and duplicates. The sender and receiver logs are joined on sequence number: a message with no arrival is lost, one that arrives more than once is duplicated, and one that arrives after the 10 s deadline is late (secondary check at 1 s).

## Test conditions

- **Normal:** no impairment.
- **Degraded:** added delay, jitter and packet loss.
- **Offline:** internet cut, home network still up.

## Running

1. **Install dependencies** (Python 3.12+):

   ```bash
   uv sync                                # with uv
   pip install paho-mqtt python-dotenv    # or with pip
   ```

2. **Configure the brokers.** Create `.env.local` and `.env.cloud` in the project root (only the address differs):

   ```
   HOST=<broker host>
   PORT=1883
   ```

3. **Start the broker** for the configuration you're testing (local hub device or cloud server).

4. **Apply the network condition** (normal, degraded or offline).

5. **Run the reciever**, start the reciever to be able to listed to messages the sender publishes 

   ```bash
   python reciever.py <name>      
   ```

   (Use `uv run reciever.py ...` if you installed with uv.)

5. **Run the sender**, using the same count and rate for every run:

   ```bash
   python sender.py <name> --count <messages> --rate <rate>           # local broker
   python sender.py <name> --count <messages> --rate <rate> --cloud   # cloud broker
   ```

   (Use `uv run sender.py ...` if you installed with uv.)

6. **Repeat** for each system and condition, then compare the CSV logs.

## Status

- [x] Config loading (`config.py`)
- [x] CSV logger (`logger.py`)
- [x] Sender (`sender.py`)
- [x] Receiver
- [ ] Analysis / classification
- [x] Cloud broker choice (ec2 hosted container)
- [ ] Degraded-condition values
