# Audio Share

Stream Ubuntu desktop audio to a phone over local Wi-Fi or a hotspot — no
internet, no cloud, no CDN. The phone opens a URL in its browser and plays the
system audio live.

Built for Ubuntu 24.04 / 26.04 LTS with PipeWire (via the PulseAudio
compatibility layer).

---

## Quick start

```bash
# 1. system dependencies (once)
sudo apt update
sudo apt install -y pulseaudio-utils python3 python3-venv

# 2. run
./run.sh
```

`run.sh` creates a `.venv`, installs the Python dependencies, and starts the
server. It prints the LAN URL and a scannable QR code:

```
==============================================================
  audio-share  -  local network audio streaming
==============================================================
  Source     : alsa_output.pci-0000_00_1f.3.analog-stereo.monitor
  Format     : s16le 48000Hz 2ch (20ms frames)
  Capture    : parec
==============================================================
  Open this on your phone (same Wi-Fi / hotspot):
      http://192.168.1.50:8080
==============================================================
```

Point the phone camera at the QR code, tap **Start Listening**, done.

---

## CLI options

| Flag | Default | Description |
|---|---|---|
| `--port` | `8080` | HTTP/WebSocket port |
| `--host` | `0.0.0.0` | Bind address |
| `--source` | auto | Explicit monitor source (e.g. `alsa_output.usb-...monitor`) |
| `--sample-rate` | `48000` | Sample rate in Hz |
| `--channels` | `2` | Channel count (1 or 2) |
| `--chunk-ms` | `20` | Capture chunk size, 10–100 ms |
| `--capture-backend` | `auto` | `parec` or `pacat` |
| `--no-qr` | off | Suppress the terminal QR code |
| `--verbose` | off | Debug logging |

Examples:

```bash
./run.sh --port 9090 --chunk-ms 40        # larger chunks, less CPU
./run.sh --source alsa_output.usb-DAC.monitor
./run.sh --capture-backend pacat
```

> `parec` is the default and is the backend that resolves PulseAudio
> `.monitor` source names in every case. `pacat` works as well, but
> `pw-record` is deliberately not offered: it records PipeWire *nodes*
> rather than PulseAudio sources, so given a monitor name it captures the
> microphone instead of the desktop output.

---

## Choosing the right source

The server auto-detects the default output monitor — the source that carries
"what the speakers are playing". List what is available:

```bash
pactl list short sources
```

```
57  alsa_output.pci-0000_00_1f.3.analog-stereo.monitor   PipeWire  s32le 2ch 48000Hz
57  alsa_output.pci-0000_00_1f.3.analog-stereo            PipeWire  s32le 2ch 48000Hz
```

The `.monitor` entry is the one to use. The non-monitor entry is the *input*
(microphone) side.

To capture a different sink, pass it explicitly:

```bash
./run.sh --source alsa_output.usb-Generic_USB_Audio-00.monitor
```

---

## Firewall

Only the server port needs to be open, and only on the local network.

```bash
# allow the port (any local network, no internet exposure)
sudo ufw allow 8080/tcp

# or restrict to the local subnet
sudo ufw allow from 192.168.0.0/16 to any port 8080 proto tcp

sudo ufw status
```

To remove it later:

```bash
sudo ufw delete allow 8080/tcp
```

If the phone cannot connect:

- Confirm both devices are on the **same** network (a phone on cellular data
  will not reach your LAN IP).
- If the laptop is sharing its connection via a hotspot, the phone's gateway
  is the laptop — the URL printed by the server is already correct for that.
- Check that the host firewall is not blocking: `sudo ufw status`.

---

## How it works

```
desktop sink  →  .monitor source  →  parec  →  server  →  WebSocket  →  browser
              (PulseAudio/PipeWire)  (s16le)            (binary frames)  (AudioWorklet)
```

**Capture.** `parec` is launched against the detected monitor, forced to
`s16le / 48000Hz / 2ch` regardless of the sink's native format, with a 20 ms
latency target. Frames are read in a dedicated thread and appended to a
thread-safe deque.

**Fan-out.** A single writer loop drains the deque, stamps each frame with a
sequence number and capture timestamp, and sends it to every connected client.
The buffer is capped (64 frames ≈ 1.3 s); when a client stalls, old frames are
dropped rather than letting latency grow.

**Wire format.** Each frame is a 11-byte header followed by raw PCM:

```
magic (1B, 0xA5) | seq (4B, big-endian uint32) | capture timestamp (8B, float64 epoch-ms)
```

**Playback.** The browser decodes s16le to float32 and feeds an `AudioWorklet`
ring buffer. The worklet owns the buffer, so the main thread never blocks on
audio. The jitter slider sets the target fill level of that ring buffer:
higher values trade latency for stability on a noisy Wi-Fi link.

---

## Troubleshooting

**"No monitor source found"** — no default sink is configured, or PulseAudio
is not running. Check with `pactl info` and `pactl list short sources`.

**Silence in the app but sound on the laptop** — the source is muted or the
sink is suspended. The server log will warn `capturing silence from ...`.
Muted sinks produce silence on the monitor. Check with `pactl list sinks` for
a `MUTE` flag.

**"source is not in the current source list"** — PipeWire creates a silent
placeholder for unknown device names rather than failing, so the stream runs
but is silent. Verify the name with `pactl list short sources`.

**Latency is high** — lower the jitter buffer slider on the phone, use
`--chunk-ms 20` (default), and get closer to the Wi-Fi access point. Wired
Ethernet to the laptop works well too.

**Client disconnects** — the server removes the client, logs the disconnect,
and keeps streaming. Reconnect automatically from the phone with the
**Reconnect** button.

**Device changes** — if the sink disappears, the capture thread detects the
backend exit, waits for the source to come back, and resumes automatically.
Watch the server log for `audio device changed or disconnected`.

---

## Project layout

```
audio-share/
├── run.sh              # venv bootstrap + launcher
├── requirements.txt    # aiohttp, qrcode
├── server.py           # capture, WebSocket server, LAN/QR detection
└── static/
    └── index.html      # mobile client (no external dependencies)
```

---

## Notes and limits

- The phone and the computer must be on the same network segment. This does
  not work across the internet without a tunnel (the stream is unencrypted
  PCM).
- Audio is sent unencrypted over plain HTTP. Use it on a trusted network.
- The stream is uncompressed PCM at 48 kHz stereo — roughly 1.5 Mbit/s per
  client.
- Latency is bounded by the jitter buffer plus Wi-Fi round-trip time; in
  practice 80–200 ms on a good local network.
