# TCP Fan-Out Splitter (`tcp_fanout.sh`)

## Overview

`tcp_fanout.sh` is a TCP stream duplicator (fan-out tool) that connects to one
or more TCP source ports and forwards each incoming stream to:
- A local TCP listener (so multiple local clients can connect), and/or
- Static destination IPs.

Each destination receives an identical byte-for-byte copy of the data.

Example use case:
- A telemetry or sensor device publishes data on ports like 27997, 27998, 27999.
- Several analysis or logging systems need copies of that data.
- The source only supports one TCP client.
- `tcp_fanout.sh` connects once and fans out the stream to all outputs.

---

## Features

- Supports multiple source ports
- Local TCP listener per port (multiple clients can connect)
- Optional fan-out to multiple static destination IPs
- Optional same-port mapping or per-port overrides
- Auto-reconnect on connection loss
- Runs one worker per port (isolated pipelines)
- Fully parallel - each port handled independently

---

## How It Works

For each source port, the script:

1. Connects to `SRC_IP:<port>`
2. Reads the inbound TCP data stream
3. Broadcasts the stream to:
   - All clients connected to the local listener (optional)
   - Each static destination IP:port (optional)
4. On connection failure, automatically retries after a short delay

Each port runs in its own background loop, so a failure on one stream does not
interrupt the others.

---

## Requirements

- Linux or macOS
- Bash
- Python 3 (for the fan-out helper)

---

## Installation

Clone or copy the script:

```bash
chmod +x tcp_fanout.sh
```

Run it:

```bash
./tcp_fanout.sh
```

---

## Configuration

Edit the top part of the script:

```bash
SRC_IP="192.168.1.150"
SRC_BIND_IP="192.168.1.10"

SOURCE_PORTS=(
    29979
    29982
    29981
    29984
    29986
    29988  # add more ports as needed
)

# Optional labels aligned with SOURCE_PORTS (default label = port).
# These should match EchoShield's Default Ports
PORT_LABELS=(
  "Status"
  "Tracks"
  "Detections"
  "Measurements"
  "Beams"
  "Kinematics (Output)"
)

ENABLE_LISTENER=true
LISTEN_IP="0.0.0.0"

ENABLE_FORWARD=true
DEST_IPS=(
  "192.168.1.151"
  "192.168.1.152"
)
```

### Parameters

| Variable | Description |
|---------|-------------|
| `SRC_IP` | Device or host providing the TCP data streams |
| `SOURCE_PORTS` | All source ports to read from and fan out |
| `SRC_BIND_IP` | Local IP to bind the source connection (interface1) |
| `ENABLE_LISTENER` | Enable local TCP listener per port (clients connect here) |
| `LISTEN_IP` | Local bind IP/interface (example: `0.0.0.0` or `192.168.1.10`) |
| `LISTEN_PORTS` | Optional per-port overrides for local listener ports |
| `ENABLE_FORWARD` | Enable static destination forwarding |
| `DEST_IPS` | All static destinations to forward data to |
| `DEST_PORTS` | Optional per-port overrides for static destination ports |
| `QUEUE_DEPTH` | Max buffered chunks per output before a slow consumer is dropped & resynced (default 256) |
| `THROUGHPUT_INTERVAL` | Throughput stats sample interval in seconds (0 to disable) |
| `PORT_LABELS` | Optional labels aligned with `SOURCE_PORTS` (default label = port) |
| `THROUGHPUT_LOG_FORMAT` | Throughput log format: `plain` or `json` |
| `THROUGHPUT_COLOR` | Throughput color mode for `plain`: `auto`, `always`, `never` |

---

## Example

If you configure:

```bash
SRC_IP="192.168.1.150"

SOURCE_PORTS=(27997 27998)

ENABLE_LISTENER=true
LISTEN_IP="0.0.0.0"

ENABLE_FORWARD=true
DEST_IPS=("192.168.1.151" "192.168.1.152")
```

The script will create the following paths:

```
Source 192.168.1.150:27997 -> local listener 0.0.0.0:27997
                            -> 192.168.1.151:27997
                            -> 192.168.1.152:27997

Source 192.168.1.150:27998 -> local listener 0.0.0.0:27998
                            -> 192.168.1.151:27998
                            -> 192.168.1.152:27998
```

Each stream is duplicated identically.

---

## Throughput Monitoring

Each port logs periodic throughput stats in Mbps:

```
[STAT] 2026-01-21 19:44:01 Radar-A (27997) in 12.345 Mbps out 37.035 Mbps clients=2 [192.168.1.10:50123, 192.168.1.11:50124] drops=0 slow_sends=0 overflow=0 errors=0 client_drops=0 dest_drops=0
```

Drop counters are disaggregated so a real outage is distinguishable from routine
backpressure:

| Field | Meaning |
|-------|---------|
| `drops` | total consumers dropped (all reasons) |
| `slow_sends` | successful sends that took >= half the send timeout |
| `overflow` | drops caused by a full per-output queue (sustained backpressure) |
| `errors` | drops caused by a genuine socket error (reset/broken pipe) |
| `client_drops` / `dest_drops` | drops attributed to listener clients vs static dests |

Configure the sample interval (or disable) with `THROUGHPUT_INTERVAL`.

### JSON Log Format

Set `THROUGHPUT_LOG_FORMAT="json"` to emit one JSON line per update:

```
{"type":"stat","ts":"2026-01-21 19:44:01","label":"Radar-A","port":27997,"mbps_in":12.345,"mbps_out":37.035,"clients":["192.168.1.10:50123","192.168.1.11:50124"],"drops":0,"slow_sends":0,"overflow_drops":0,"error_drops":0,"client_drops":0,"dest_drops":0}
```

---

## How the Fan-Out Pipeline Works

Each source port runs a small Python helper that:
- Connects to the source once
- Accepts multiple local clients (optional)
- Connects to each static destination (optional)
- Broadcasts each incoming chunk to all outputs

---

## Limitations

### 1. Backpressure
Each output (listener client or static dest) has its own bounded queue
(`QUEUE_DEPTH` chunks) and a dedicated writer, so one slow consumer can no longer
stall the source read or starve the other outputs. A consumer that keeps falling
behind fills its queue and is then dropped at a clean chunk boundary ("disconnect
& resync") — it is never sent a partial/spliced record, which would corrupt a
framed stream. A brief, transient slowness that fits inside the queue is absorbed
and does **not** drop the consumer (no flapping). Listener clients reconnect by
redialing; static dests reconnect on their own. A momentary send timeout is no
longer treated as a disconnect.

### 2. Destination applications must accept multiple TCP clients
Some services accept only one TCP connection at a time.
If so, forwarding will fail or silently ignore duplicates.

### 3. No return path
Data flows source -> destinations only. Responses from destination apps
are not forwarded back upstream.

### 4. Not suitable for high-fan-out with heavy traffic
For >10-20 destinations or very high bandwidth, consider:
- NATS
- ZeroMQ
- Redis PUBSUB
- Kafka
- Custom broker

---

## Troubleshooting

### "Connection refused"
Destination application is not listening or accepts only a single client.

### "Broken pipe"
Destination closed its TCP connection unexpectedly.

### Script reconnects continuously
Source device may allow only one client, or someone else connected already.

### No data on some destinations
Slow consumer causing backpressure; the entire pipeline stalls.

---

## Running as a Service

If desired, you can run this script under systemd.
Ask and a ready-made `tcp_fanout.service` file can be generated for you.

---

## License

MIT License (or specify your own)

---

## Contact

For enhancements, customization, or multi-protocol fan-out (UDP, serial, etc.),
reach out or open an issue.
