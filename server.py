#!/usr/bin/env python3
"""
audio-share - lightweight local-network desktop audio streaming for Ubuntu (PipeWire/PulseAudio).

Captures the default output monitor and streams raw PCM over a WebSocket to any
browser on the same LAN/hotspot. No internet required, no cloud, no CDN.

Run:  ./run.sh  |  python3 server.py --port 8080
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from collections import deque
import ipaddress
import logging
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Optional

try:
    from aiohttp import web, WSMsgType
except ImportError:
    sys.exit("Missing aiohttp. Install it with:  pip install -r requirements.txt")

try:
    import qrcode
except ImportError:
    qrcode = None

LOG = logging.getLogger("audio-share")

HERE = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(HERE, "static")

# Broadcast payload = one capture frame of s16le stereo.
# Each frame carries a small header so the client can measure latency/jitter
# without extra round-trips:
#   magic(1) | seq(4, big-endian uint32) | capture timestamp ms (8, float64)
#   | pad(1, reserved, always zero)
# That makes the header 14 bytes, so the PCM payload starts on an even byte
# offset - browsers require this to build a typed Int16Array over the payload
# without an extra copy.
#
# Field offsets (verified against struct.calcsize):
#   magic=0  seq=1  timestamp=5  pad=13  payload=14
FRAME_MAGIC = 0xA5
HEADER_FORMAT = "!BIdB"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 14 bytes

# Guard the wire layout: the browser client hard-codes these offsets, so a
# change to HEADER_FORMAT must be mirrored there. Assert the exact geometry
# we documented above and that the payload stays 2-byte aligned.
assert HEADER_SIZE == 14, f"unexpected header size {HEADER_SIZE}"
assert HEADER_SIZE % 2 == 0, "header must be even so PCM is 16-bit aligned"

# Peak amplitude (s16 scale, 0-32767) above which a frame counts as "signal".
# Low enough to catch real audio, high enough to ignore dither/noise floor.
SILENCE_THRESHOLD = 64

# Consecutive silent frames before we consider the source dead (~2s at 20ms).
SILENT_FRAME_LIMIT = 100


# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
@dataclass
class Config:
    host: str = "0.0.0.0"
    port: int = 8080
    sample_rate: int = 48000
    channels: int = 2
    chunk_ms: int = 20
    source: Optional[str] = None  # explicit monitor source, e.g. "sink.monitor"
    capture_backend: str = "auto"  # auto | parec | pacat
    max_clients: int = 16

    @property
    def chunk_frames(self) -> int:
        """Frames per channel in one capture chunk."""
        return max(1, int(self.sample_rate * self.chunk_ms / 1000))

    @property
    def chunk_bytes(self) -> int:
        """Bytes of PCM per chunk (header excluded)."""
        return self.chunk_frames * self.channels * 2  # s16le = 2 bytes/sample


# --------------------------------------------------------------------------
# Audio source discovery
# --------------------------------------------------------------------------
def _pactl(*args: str) -> Optional[str]:
    """Run a pactl command, return stripped stdout, or None on any failure."""
    if not shutil.which("pactl"):
        return None
    try:
        out = subprocess.run(
            ["pactl", *args],
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (subprocess.TimeoutExpired, OSError):
        return None
    if out.returncode != 0:
        return None
    return out.stdout.strip()


def _pactl_lines(*args: str) -> list[str]:
    raw = _pactl(*args)
    if not raw:
        return []
    return [ln for ln in raw.splitlines() if ln.strip()]


def list_sources() -> list[dict]:
    """Return all available sources with a flag marking which are monitors."""
    sources = []
    for line in _pactl_lines("list", "short", "sources"):
        parts = line.split("\t")
        if len(parts) < 2:
            continue
        sources.append(
            {
                "name": parts[1],
                "index": parts[0],
                "is_monitor": parts[1].endswith(".monitor"),
                "description": parts[1],
                "state": parts[2] if len(parts) > 2 else "",
            }
        )
    return sources


def detect_default_monitor() -> Optional[str]:
    """
    Resolve the default output monitor source.

    Preference order:
      1. The sink that PulseAudio/PipeWire reports as the default sink,
         with '.monitor' appended (the canonical desktop-audio source).
      2. Any source whose name ends in '.monitor'.
    """
    default_sink = _pactl("get-default-sink")
    if default_sink:
        monitor = f"{default_sink}.monitor"
        names = {s["name"] for s in list_sources()}
        if monitor in names:
            return monitor

    monitors = [s["name"] for s in list_sources() if s["is_monitor"]]
    if monitors:
        return monitors[0]
    return None


# --------------------------------------------------------------------------
# Capture backends
# --------------------------------------------------------------------------
def build_capture_command(source: str, cfg: Config) -> list[str]:
    """
    Construct the capture command for the configured backend.

    All backends are forced to s16le / 48kHz / Nch so the wire format is
    identical regardless of what the sink natively provides.

    Only backends that can address a PulseAudio ".monitor" source are
    offered here. `pw-record` is deliberately not among them: it records
    PipeWire *nodes* rather than PulseAudio sources, so it captures the
    microphone instead of the desktop output when given a monitor name.
    """
    backend = cfg.capture_backend
    if backend == "auto":
        backend = "parec" if shutil.which("parec") else "pacat"

    if backend == "pacat":
        # --record captures a source to stdout (--playback would send audio
        # to the sink instead, which is the opposite of what we want).
        # pacat takes PulseAudio names, so the ".monitor" suffix works here.
        return [
            "pacat",
            "--record",
            "--stream-name=audio-share",
            "--client-name=audio-share",
            "--device", source,
            "--format=s16le",
            f"--rate={cfg.sample_rate}",
            f"--channels={cfg.channels}",
            "--latency-msec=20",
        ]

    # parec (default)
    return [
        "parec",
        "--device", source,
        "--format=s16le",
        f"--rate={cfg.sample_rate}",
        f"--channels={cfg.channels}",
        "--latency-msec=20",
        "--client-name=audio-share",
        "--stream-name=audio-share",
    ]


class AudioCapture:
    """
    Captures PCM from a monitor source in a background thread and hands
    frames to the broadcaster.

    The capture thread never blocks on slow clients: frames are appended to a
    thread-safe deque and the deque is allowed to overflow (old frames
    dropped) rather than stalling capture.
    """

    def __init__(self, source: str, cfg: Config, on_frame, on_error=None):
        self.source = source
        self.cfg = cfg
        self.on_frame = on_frame
        self.on_error = on_error
        self._proc: Optional[subprocess.Popen] = None
        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self.restarts = 0

    # -- lifecycle ---------------------------------------------------------
    def start(self) -> None:
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="audio-capture", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        proc = self._proc
        if proc and proc.poll() is None:
            # Terminate the capture client so PulseAudio releases the source.
            with contextlib.suppress(Exception):
                proc.terminate()
                proc.wait(timeout=2)
            if proc.poll() is None:
                with contextlib.suppress(Exception):
                    proc.kill()
        self._proc = None

    @property
    def running(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    # -- internals ---------------------------------------------------------
    def _spawn(self) -> Optional[subprocess.Popen]:
        cmd = build_capture_command(self.source, self.cfg)
        LOG.info("capture backend: %s", " ".join(cmd))
        try:
            return subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                bufsize=0,
            )
        except (OSError, FileNotFoundError) as exc:
            LOG.error("failed to start capture (%s): %s", cmd[0], exc)
            if self.on_error:
                self.on_error(f"cannot start capture backend '{cmd[0]}': {exc}")
            return None

    def _run(self) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            proc = self._spawn()
            if proc is None:
                break
            self._proc = proc

            err_buf: list[bytes] = []
            err_thread = threading.Thread(
                target=self._drain_stderr, args=(proc, err_buf), daemon=True
            )
            err_thread.start()

            LOG.info("capturing from %s", self.source)
            chunk_bytes = self.cfg.chunk_bytes
            frames_sent = 0

            try:
                while not self._stop.is_set():
                    data = proc.stdout.read(chunk_bytes)
                    if not data:
                        break  # EOF: device vanished or backend exited
                    # A read can return a short/partial frame; accumulate until
                    # we have a full chunk so the client always gets whole frames.
                    while len(data) < chunk_bytes and not self._stop.is_set():
                        extra = proc.stdout.read(chunk_bytes - len(data))
                        if not extra:
                            break
                        data += extra
                    if len(data) < chunk_bytes:
                        # Flush the partial tail so nothing is silently lost.
                        if data:
                            self._emit(data)
                            frames_sent += 1
                        break
                    self._emit(data)
                    frames_sent += 1
            except Exception as exc:  # pragma: no cover - defensive
                LOG.error("capture read error: %s", exc)
                if self.on_error:
                    self.on_error(f"capture error: {exc}")
            finally:
                with contextlib.suppress(Exception):
                    proc.stdout.close()

            if self._stop.is_set():
                break

            # Backend exited on its own -> the device probably disappeared.
            stderr_text = b"".join(err_buf[-20:]).decode("utf-8", "replace").strip()
            reason = stderr_text.splitlines()[-1] if stderr_text else "capture backend exited"
            LOG.warning("capture stopped (%s); restarting", reason)
            if self.on_error:
                self.on_error(f"audio device changed or disconnected ({reason}) - reconnecting")

            # Verify the source still exists; if not, wait for it to come back.
            while not self._stop.is_set():
                if detect_default_monitor() or list_sources():
                    break
                time.sleep(2)

            self.restarts += 1
            time.sleep(backoff)
            backoff = min(backoff * 2, 8.0)

    def _drain_stderr(self, proc, buf: list[bytes]) -> None:
        try:
            for line in iter(proc.stderr.readline, b""):
                buf.append(line)
                LOG.debug("capture stderr: %s", line.decode("utf-8", "replace").strip())
        except Exception:
            pass

    def _emit(self, pcm: bytes) -> None:
        try:
            self.on_frame(pcm)
        except Exception as exc:
            LOG.error("frame dispatch error: %s", exc)


# --------------------------------------------------------------------------
# Client registry + broadcast
# --------------------------------------------------------------------------
@dataclass
class Client:
    ws: web.WebSocketResponse
    id: int
    connected_at: float = field(default_factory=time.time)
    packets_sent: int = 0
    bytes_sent: int = 0
    dropped: int = 0


class Broadcaster:
    """Fan-out of captured frames to every connected websocket client.

    Buffering uses a plain deque guarded by a threading.Lock rather than an
    asyncio.Queue: the capture thread produces frames at a fixed rate and the
    event loop consumes them, but the two live in different threads and the
    asyncio.Queue bridging proved fragile under sustained load. A deque gives
    us O(1) append/popleft with no cross-thread event-loop callbacks at all.
    """

    # Max frames buffered before the oldest are dropped. At 20ms/frame this is
    # ~1.3s of slack, far more than any healthy network needs.
    MAX_BUFFERED_FRAMES = 64

    # Seconds to wait for a single client to accept a frame before treating
    # it as stalled and dropping it.
    SEND_TIMEOUT = 2.0

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.clients: dict[int, Client] = {}
        self._seq = 0
        self._lock = asyncio.Lock()
        self._buf: deque = deque()
        self._buf_lock = threading.Lock()
        self._capture: Optional[AudioCapture] = None
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.frames_captured = 0
        self.frames_dropped = 0
        self._peak = 0
        self._silent_frames = 0

    # -- capture wiring ----------------------------------------------------
    def start_capture(self, source: str, on_error=None) -> None:
        self._capture = AudioCapture(source, self.cfg, self._on_pcm, on_error)
        self._capture.start()

    def stop_capture(self) -> None:
        if self._capture:
            self._capture.stop()
            self._capture = None

    def _on_pcm(self, pcm: bytes) -> None:
        """Called from the capture thread: append to the thread-safe buffer."""
        with self._buf_lock:
            self._buf.append(pcm)
            # Drop oldest frames rather than growing without bound. Fresh audio
            # matters more than stale audio for a live stream.
            while len(self._buf) > self.MAX_BUFFERED_FRAMES:
                self._buf.popleft()
                self.frames_dropped += 1

        # Track signal level so we can tell "silence" apart from "dead source".
        self._track_level(pcm)

    def _track_level(self, pcm: bytes) -> None:
        """Cheap peak estimate over the chunk, used for silence detection."""
        if len(pcm) < 2:
            return
        # s16le -> sample magnitude. Sampling every 4th sample keeps this
        # cheap enough to run on every frame.
        peak = 0
        for off in range(0, len(pcm) - 1, 8):
            v = pcm[off] | (pcm[off + 1] << 8)
            if v >= 0x8000:
                v -= 0x10000
            av = -v if v < 0 else v
            if av > peak:
                peak = av

        # Keep a decaying "recent peak" so the status still shows the last
        # level heard instead of dropping to 0 the instant audio stops.
        self._peak = max(peak, int(self._peak * 0.9))

        if peak > SILENCE_THRESHOLD:
            self._silent_frames = 0
        else:
            self._silent_frames += 1

    def _drain(self) -> list:
        """Move everything currently buffered onto the local list."""
        with self._buf_lock:
            if not self._buf:
                return []
            out = list(self._buf)
            self._buf.clear()
        return out

    # -- broadcast loop ----------------------------------------------------
    async def run(self) -> None:
        """Poll the buffer and fan out frames to every client.

        Polling at a fixed cadence (finer than the frame period) keeps the
        loop responsive to cancellation while guaranteeing we never let the
        buffer grow stale.

        The loop must never die: an exception while building or sending a
        frame is logged and the stream continues.
        """
        interval = max(0.005, (self.cfg.chunk_ms / 1000.0) / 4.0)
        while True:
            try:
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                raise

            for pcm in self._drain():
                try:
                    self.frames_captured += 1
                    self._seq = (self._seq + 1) & 0xFFFFFFFF

                    # Capture timestamp (ms since epoch) as float64, for
                    # latency estimation on the client. The trailing byte is
                    # padding so the PCM starts on an even offset.
                    ts_ms = time.time() * 1000.0
                    header = struct.pack(HEADER_FORMAT, FRAME_MAGIC, self._seq, ts_ms, 0)
                    payload = header + pcm

                    await self.broadcast(payload)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    LOG.error("broadcast error (continuing): %s", exc)

    async def broadcast(self, payload: bytes) -> None:
        if not self.clients:
            return
        dead: list[int] = []
        for cid, client in list(self.clients.items()):
            try:
                await asyncio.wait_for(client.ws.send_bytes(payload), timeout=self.SEND_TIMEOUT)
                client.packets_sent += 1
                client.bytes_sent += len(payload)
            except asyncio.TimeoutError:
                LOG.warning("client %d is too slow, dropping it", cid)
                dead.append(cid)
            except (ConnectionResetError, asyncio.CancelledError):
                dead.append(cid)
            except Exception as exc:
                LOG.debug("send failed for client %s: %s", cid, exc)
                dead.append(cid)
        for cid in dead:
            await self.remove_client(cid)

    # -- client management -------------------------------------------------
    async def add_client(self, ws: web.WebSocketResponse) -> Client:
        async with self._lock:
            cid = (max(self.clients) + 1) if self.clients else 1
            client = Client(ws=ws, id=cid)
            self.clients[cid] = client
            LOG.info("client %d connected (%d total)", cid, len(self.clients))
            return client

    async def remove_client(self, cid: int) -> None:
        async with self._lock:
            client = self.clients.pop(cid, None)
        if client:
            LOG.info("client %d disconnected", cid)
            with contextlib.suppress(Exception):
                await client.ws.close()

    @property
    def client_count(self) -> int:
        return len(self.clients)

    @property
    def signal_active(self) -> bool:
        """True when real (non-silent) audio is flowing from the source.

        A dead or placeholder sink still produces frames, but they are
        silent - this distinguishes "capturing" from "actually hearing audio".
        """
        return self._silent_frames < SILENT_FRAME_LIMIT

    @property
    def peak_level(self) -> int:
        return self._peak


# --------------------------------------------------------------------------
# Networking helpers
# --------------------------------------------------------------------------
def detect_lan_ip() -> Optional[str]:
    """
    Find the address of this host on the local network.

    Trick: open a UDP socket toward a public IP and read back the local
    address the kernel chose. No traffic is actually sent. Falls back to
    enumerating interfaces.
    """
    sock = None
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(0.5)
        sock.connect(("8.8.8.8", 80))
        ip = sock.getsockname()[0]
        if ip and not ip.startswith("127."):
            return ip
    except OSError:
        pass
    finally:
        if sock:
            with contextlib.suppress(Exception):
                sock.close()

    # Fallback: resolve the machine's hostname.
    with contextlib.suppress(Exception):
        host = socket.gethostname()
        for info in socket.getaddrinfo(host, None, socket.AF_INET):
            ip = info[4][0]
            if not ip.startswith("127."):
                return ip
    return None


# Well-known virtual / container interface ranges that a phone cannot reach.
_VIRTUAL_RANGES = [
    ("172.17.0.0", 16),   # Docker default bridge
    ("172.18.0.0", 16),   # Docker user-defined bridges
    ("172.19.0.0", 16),
    ("172.20.0.0", 16),
    ("192.168.122.0", 24),  # libvirt / virbr0
    ("10.0.2.0", 24),      # QEMU SLIRP user-mode networking
]


def _is_virtual_ip(ip: str) -> bool:
    """True for addresses on container/VM bridges a phone will not reach."""
    try:
        addr = ipaddress.ip_address(ip)
    except ValueError:
        return False
    for base, prefix in _VIRTUAL_RANGES:
        try:
            if addr in ipaddress.ip_network(f"{base}/{prefix}"):
                return True
        except ValueError:
            continue
    return False


def all_local_ips() -> list[str]:
    """Best-effort enumeration of non-loopback IPv4 addresses."""
    ips = set()
    primary = detect_lan_ip()
    if primary:
        ips.add(primary)
    try:
        out = subprocess.run(
            ["ip", "-4", "-o", "addr", "show"],
            capture_output=True, text=True, timeout=5,
        )
        if out.returncode == 0:
            for line in out.stdout.splitlines():
                parts = line.split()
                if "inet" in parts:
                    ip = parts[parts.index("inet") + 1].split("/")[0]
                    if not ip.startswith("127."):
                        ips.add(ip)
    except (OSError, subprocess.TimeoutExpired):
        pass
    return sorted(ips)


def print_banner(cfg: Config, urls: list[str]) -> None:
    """Print connection info and a scannable QR code to the terminal."""
    line = "=" * 58
    print(f"\n{line}")
    print("  audio-share  -  local network audio streaming")
    print(line)
    print(f"  Source     : {cfg.source}")
    print(f"  Format     : s16le {cfg.sample_rate}Hz {cfg.channels}ch "
          f"({cfg.chunk_ms}ms frames)")
    print(f"  Capture    : {cfg.capture_backend}")
    print(f"  Clients    : {0}")
    print(line)
    print("  Open this on your phone (same Wi-Fi / hotspot):")
    for url in urls:
        print(f"      {url}")
    print(line)

    if qrcode is not None and urls:
        try:
            qr = qrcode.QRCode(border=1)
            qr.add_data(urls[0])
            qr.make(fit=True)
            qr.print_ascii(invert=True)
        except Exception as exc:
            LOG.debug("QR generation failed: %s", exc)

    print(f"{line}\n  Press Ctrl+C to stop.\n")


# --------------------------------------------------------------------------
# HTTP / WebSocket handlers
# --------------------------------------------------------------------------
class AppContext:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.broadcaster = Broadcaster(cfg)
        self.started_at = time.time()


async def handle_index(request: web.Request) -> web.Response:
    ctx: AppContext = request.app["ctx"]
    index_path = os.path.join(STATIC_DIR, "index.html")
    try:
        with open(index_path, "r", encoding="utf-8") as fh:
            html = fh.read()
    except OSError:
        return web.Response(
            text="index.html missing from static/", status=500,
            content_type="text/plain",
        )
    return web.Response(text=html, content_type="text/html", charset="utf-8")


async def handle_status(request: web.Request) -> web.Response:
    ctx: AppContext = request.app["ctx"]
    bc = ctx.broadcaster
    clients = [
        {
            "id": c.id,
            "uptime_s": round(time.time() - c.connected_at, 1),
            "packets_sent": c.packets_sent,
            "kb_sent": round(c.bytes_sent / 1024, 1),
        }
        for c in bc.clients.values()
    ]
    return web.json_response(
        {
            "source": ctx.cfg.source,
            "format": {
                "sample_rate": ctx.cfg.sample_rate,
                "channels": ctx.cfg.channels,
                "encoding": "s16le",
                "chunk_ms": ctx.cfg.chunk_ms,
            },
            "capture_running": bool(bc._capture and bc._capture.running),
            "capture_restarts": bc._capture.restarts if bc._capture else 0,
            "signal_active": bc.signal_active,
            "peak_level": bc.peak_level,
            "frames_captured": bc.frames_captured,
            "frames_dropped": bc.frames_dropped,
            "clients_connected": bc.client_count,
            "clients": clients,
            "uptime_s": round(time.time() - ctx.started_at, 1),
        }
    )


async def handle_ws(request: web.Request) -> web.WebSocketResponse:
    ctx: AppContext = request.app["ctx"]
    ws = web.WebSocketResponse(
        heartbeat=20.0,
        max_msg_size=1024 * 1024,
        compress=False,  # audio is already raw; compression would add latency
    )
    await ws.prepare(request)

    client = await ctx.broadcaster.add_client(ws)
    try:
        await ws.send_json(
            {
                "type": "hello",
                "sample_rate": ctx.cfg.sample_rate,
                "channels": ctx.cfg.channels,
                "chunk_ms": ctx.cfg.chunk_ms,
                "encoding": "s16le",
                "client_id": client.id,
            }
        )
        async for msg in ws:
            if msg.type == WSMsgType.ERROR:
                LOG.warning("ws error (client %d): %s", client.id, ws.exception())
                break
            elif msg.type == WSMsgType.TEXT:
                # Client may send {"type":"ping"} for latency measurement.
                try:
                    import json
                    payload = json.loads(msg.data)
                    if payload.get("type") == "ping":
                        await ws.send_json(
                            {"type": "pong", "client_time": payload.get("client_time")}
                        )
                except (ValueError, TypeError):
                    pass
            elif msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED):
                break
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        LOG.debug("ws handler exception (client %d): %s", client.id, exc)
    finally:
        await ctx.broadcaster.remove_client(client.id)
    return ws


# --------------------------------------------------------------------------
# Application setup
# --------------------------------------------------------------------------
async def _heartbeat(ctx: AppContext) -> None:
    """Periodically report capture health to the terminal."""
    was_silent = False
    while True:
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            raise

        bc = ctx.broadcaster
        if not bc.frames_captured:
            continue

        silent = not bc.signal_active
        if silent and not was_silent:
            LOG.warning(
                "capturing silence from '%s' - the source may be disconnected "
                "or muted. Run 'pactl list short sources' to check.",
                ctx.cfg.source,
            )
        elif not silent and was_silent:
            LOG.info("audio signal restored")
        was_silent = silent

        LOG.info(
            "clients=%d frames=%d dropped=%d peak=%d signal=%s",
            bc.client_count,
            bc.frames_captured,
            bc.frames_dropped,
            bc.peak_level,
            "yes" if not silent else "NO",
        )


def create_app(cfg: Config) -> web.Application:
    app = web.Application()
    app["ctx"] = AppContext(cfg)

    app.router.add_get("/", handle_index)
    app.router.add_get("/index.html", handle_index)
    app.router.add_get("/status", handle_status)
    app.router.add_get("/ws/audio", handle_ws)

    async def on_startup(app: web.Application) -> None:
        ctx: AppContext = app["ctx"]
        bc = ctx.broadcaster
        bc.loop = asyncio.get_running_loop()
        bc.start_capture(
            ctx.cfg.source,
            on_error=lambda msg: LOG.warning("%s", msg),
        )
        app["broadcast_task"] = asyncio.create_task(bc.run())
        app["heartbeat_task"] = asyncio.create_task(_heartbeat(ctx))

    async def on_cleanup(app: web.Application) -> None:
        bc: Broadcaster = app["ctx"].broadcaster
        for key in ("broadcast_task", "heartbeat_task"):
            task = app.get(key)
            if task:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        bc.stop_capture()

    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


async def main() -> int:
    parser = argparse.ArgumentParser(
        prog="audio-share",
        description="Stream Ubuntu desktop audio to a phone over the local network.",
    )
    parser.add_argument("--host", default="0.0.0.0", help="bind address (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port (default: 8080)")
    parser.add_argument("--source", default=None,
                        help="explicit monitor source (default: auto-detect default sink monitor)")
    parser.add_argument("--sample-rate", type=int, default=48000,
                        help="sample rate in Hz (default: 48000)")
    parser.add_argument("--channels", type=int, default=2, choices=(1, 2),
                        help="channel count (default: 2)")
    parser.add_argument("--chunk-ms", type=int, default=20,
                        help="capture chunk size in ms, 10-100 (default: 20)")
    parser.add_argument("--capture-backend", default="auto",
                        choices=("auto", "parec", "pacat"),
                        help="capture backend (default: auto)")
    parser.add_argument("--no-qr", action="store_true", help="do not print a QR code")
    parser.add_argument("--verbose", "-v", action="store_true", help="verbose logging")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    cfg = Config(
        host=args.host,
        port=args.port,
        sample_rate=args.sample_rate,
        channels=args.channels,
        chunk_ms=max(10, min(100, args.chunk_ms)),
        source=args.source,
        capture_backend=args.capture_backend,
    )

    # Resolve the source.
    if cfg.source:
        known = {s["name"] for s in list_sources()}
        if cfg.source not in known:
            LOG.warning(
                "source '%s' is not in the current source list.\n"
                "  PipeWire may create a silent placeholder for unknown devices.\n"
                "  Run 'pactl list short sources' to see what is available.",
                cfg.source,
            )
            if known:
                LOG.info("available sources:")
                for s in list_sources():
                    LOG.info("  %s%s", s["name"], "  (monitor)" if s["is_monitor"] else "")
    else:
        detected = detect_default_monitor()
        if not detected:
            LOG.error(
                "No monitor source found. Is a default sink configured?\n"
                "  Try:  pactl list short sources\n"
                "  Then pass --source <name>.monitor"
            )
            return 1
        cfg.source = detected
        LOG.info("auto-detected default output monitor: %s", cfg.source)

    if cfg.capture_backend == "auto":
        if shutil.which("parec"):
            cfg.capture_backend = "parec"
        elif shutil.which("pacat"):
            cfg.capture_backend = "pacat"
        else:
            LOG.error("no capture backend found. Install: sudo apt install pulseaudio-utils")
            return 1

    # Build URLs to advertise. The phone needs an address on the same LAN,
    # so real Wi-Fi/Ethernet interfaces come first and virtual bridges (Docker,
    # libvirt, container networks) are demoted to the end.
    urls = []
    if args.host in ("0.0.0.0", "::"):
        primary = detect_lan_ip()
        candidates = all_local_ips()

        real, virtual = [], []
        for ip in candidates:
            if _is_virtual_ip(ip):
                virtual.append(ip)
            else:
                real.append(ip)

        ordered = []
        if primary:
            ordered.append(primary)
        ordered += [ip for ip in real if ip != primary]
        ordered += virtual

        for ip in ordered:
            urls.append(f"http://{ip}:{cfg.port}")
    else:
        urls.append(f"http://{args.host}:{cfg.port}")

    if not urls:
        urls.append(f"http://127.0.0.1:{cfg.port}")

    if args.no_qr:
        globals()["qrcode"] = None

    print_banner(cfg, urls)

    app = create_app(cfg)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()

    site = web.TCPSite(runner, cfg.host, cfg.port, reuse_address=True)
    try:
        await site.start()
    except OSError as exc:
        LOG.error("cannot bind %s:%s -> %s", cfg.host, cfg.port, exc)
        await runner.cleanup()
        return 1

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    await stop_event.wait()

    print("\nShutting down...")
    await runner.cleanup()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except KeyboardInterrupt:
        sys.exit(0)
    except Exception as exc:
        LOG.critical("fatal: %s", exc, exc_info=True)
        sys.exit(1)
