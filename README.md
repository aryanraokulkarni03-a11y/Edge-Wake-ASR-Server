# Edge-Wake ASR Server

Team Luna's voice command prototype sends triggered audio to a Python WebSocket service. The [Command Centre](https://github.com/aryanraokulkarni03-a11y/Edge-Wake-Dashboard) receives device status and transcript events over a second socket.

**Try it without an ESP32.** A simulator sends a one-second tone. The null backend measures the audio and replies with `<no ASR configured: 1.00 s captured>`. This checks framing, duration and delivery. It cannot measure speech recognition accuracy or wake-word performance.

## Run the loopback demo

From the repository root, use Python 3.11 in a fresh virtual environment. After installing the dependency, the demo runs locally without a key, microphone or model download.

```sh
python -m pip install -r requirements.txt
python -m unittest -v
```

Both [integration tests](test_replay.py) start a server on an available loopback port and close it automatically. One replays the tone. The other connects two devices and reloads a dashboard as the devices leave.

To watch the same exchange manually, start the service in one terminal.

```sh
python ws_asr_server.py --host 127.0.0.1 --port 8770 --asr null --out-dir=
```

Open the [dashboard](https://github.com/aryanraokulkarni03-a11y/Edge-Wake-Dashboard#run-the-dashboard) before replaying the tone, or observe the JSON directly with `python -m websockets ws://127.0.0.1:8770/dashboard`. Run the simulator in another terminal using the same environment.

```sh
python test_client.py --uri ws://127.0.0.1:8770/stream --seconds 1 --realtime
```

```text
replaying 32000 bytes (1.00 s) to ws://127.0.0.1:8770/stream from 1 device(s)
[dev0] server -> final: <no ASR configured: 1.00 s captured>
```

The explicit port keeps the simulator, service and browser in sync. The empty `--out-dir=` disables WAV files. Stop the service with Ctrl+C.

## What crosses each socket

On **`/stream`**, the [simulator](test_client.py) sends binary frames. An eight-byte control frame contains `AKWS`, a one-byte command, a one-byte argument and a little-endian 16-bit sequence number. See [protocol.py](protocol.py) for the encoder and parser.

| Frame | One-second example |
| --- | --- |
| `HELLO` | Protocol version 1 |
| `STREAM_START` | Sequence 1, pre-roll argument 50 in 10 ms units |
| Audio | 16,000 bytes of pre-roll, then 25 chunks of 640 bytes. Signed 16-bit mono PCM at 16 kHz |
| `STREAM_END` | Sequence 1, silence reason 0 |

On **`/dashboard`**, the service emits JSON text. This local run uses a normalized client port. The client port changes on each connection.

```jsonl
{"type":"devices_snapshot","devices":[]}
{"type":"device_connected","device":"127.0.0.1:49152"}
{"type":"stream_started","device":"127.0.0.1:49152","seq":1}
{"type":"final","device":"127.0.0.1:49152","text":"<no ASR configured: 1.00 s captured>","durationMs":1000}
{"type":"device_disconnected","device":"127.0.0.1:49152"}
```

A dashboard reconnect receives a fresh, sorted `devices_snapshot` of all open device sockets. It does not recover earlier transcripts or reconstruct an in-progress command. A streaming backend can also emit `partial` events before the final result. The browser never needs raw PCM or a recognition provider key.

## Implementation and limits

Aryan Vishnu Rao's work on the service includes [waiting for the final simulator response](https://github.com/aryanraokulkarni03-a11y/Edge-Wake-ASR-Server/commit/7f61db8) and [replaying active devices](https://github.com/aryanraokulkarni03-a11y/Edge-Wake-ASR-Server/commit/55da4c2). The firmware is a separate part of Team Luna's project.

[ws_asr_server.py](ws_asr_server.py) owns connection and session state in memory. [asr_backend.py](asr_backend.py) separates the null backend from optional Faster Whisper, Vosk and Deepgram integrations. The loopback checks cover the null path only.

The service has no client authentication. Keep the demo on loopback with synthetic audio. [render.yaml](render.yaml) describes a separate Deepgram deployment using Render's assigned `PORT` and a server-side `DEEPGRAM_API_KEY`. That configuration sends audio to a provider and may incur charges. It was excluded from this walkthrough.
