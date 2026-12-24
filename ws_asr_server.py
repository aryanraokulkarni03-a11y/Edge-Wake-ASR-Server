#!/usr/bin/env python3
"""Concurrent WebSocket ingestion server for the ESP32 KWS streaming node.

Accepts many devices at once. For each activation it receives:

    [CTRL STREAM_START] [16 000 B pre-roll] [640 B chunk] x N [CTRL STREAM_END]

assembles the payload into a standard 16 kHz / 16-bit / mono WAV container,
and forwards it to the configured ASR pipeline.

Run:
    python ws_asr_server.py --host 127.0.0.1 --port 8770 --asr null --out-dir=
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import datetime as dt
import json
import logging
import os
import signal
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Awaitable, Callable, Optional

try:  # websockets >= 13
    from websockets.asyncio.server import ServerConnection, serve
except ImportError:  # pragma: no cover - older releases
    from websockets.server import WebSocketServerProtocol as ServerConnection  # type: ignore
    from websockets.server import serve  # type: ignore

from asr_backend import AsrBackend, AsrSession, build_backend, pcm_to_wav_bytes
from protocol import (
    CHUNK_BYTES,
    PREROLL_BYTES,
    CtrlType,
    EosReason,
    duration_ms,
    parse,
)

log = logging.getLogger("server")
DashboardEvent = dict[str, object]
DashboardBroadcast = Callable[[DashboardEvent], Awaitable[None]]


# ---------------------------------------------------------------------------
# Per-utterance session
# ---------------------------------------------------------------------------
@dataclass
class Session:
    device: str
    seq: int
    asr: AsrSession
    started: float
    preroll_bytes: int = 0
    live_bytes: int = 0
    pcm: bytearray = field(default_factory=bytearray)
    partial: str = ""

    @property
    def total_bytes(self) -> int:
        return len(self.pcm)


class DeviceConnection:
    """Owns one socket: session lifecycle, WAV assembly, ASR hand-off."""

    def __init__(self, ws: ServerConnection, backend: AsrBackend,
                 out_dir: Optional[Path], idle_finalize_s: float,
                 broadcast: DashboardBroadcast) -> None:
        self.ws = ws
        self.backend = backend
        self.out_dir = out_dir
        self.idle_finalize_s = idle_finalize_s
        self.broadcast = broadcast

        peer = getattr(ws, "remote_address", None)
        self.device = f"{peer[0]}:{peer[1]}" if peer else "unknown"

        self.session: Optional[Session] = None
        self._watchdog: Optional[asyncio.Task] = None
        self._last_audio: float = 0.0
        self._loop = asyncio.get_running_loop()

    # -- lifecycle ---------------------------------------------------------
    async def run(self) -> None:
        log.info("[%s] connected", self.device)
        await self.broadcast({"type": "device_connected", "device": self.device})
        self._watchdog = asyncio.create_task(self._watchdog_run())
        try:
            async for message in self.ws:
                if isinstance(message, str):
                    log.debug("[%s] text frame ignored: %s", self.device, message[:120])
                    continue
                await self._on_binary(message)
        except Exception as exc:  # noqa: BLE001 - report and clean up
            log.warning("[%s] receive loop ended: %s", self.device, exc)
        finally:
            if self.session is not None:
                log.warning("[%s] socket closed mid-session, finalising", self.device)
                await self._finalize(EosReason.TRANSPORT)
            self._cancel_watchdog()
            await self.broadcast({"type": "device_disconnected", "device": self.device})
            log.info("[%s] disconnected", self.device)

    async def _on_binary(self, payload: bytes) -> None:
        ctrl = parse(payload)
        if ctrl is not None:
            await self._on_control(ctrl)
            return
        await self._on_audio(payload)

    # -- control -----------------------------------------------------------
    async def _on_control(self, ctrl) -> None:
        log.info("[%s] %s", self.device, ctrl)

        if ctrl.type is CtrlType.HELLO:
            return

        if ctrl.type is CtrlType.STREAM_START:
            if self.session is not None:
                log.warning("[%s] STREAM_START inside a session; closing the old one",
                            self.device)
                await self._finalize(EosReason.TRANSPORT)
            self._open_session(ctrl.seq)
            await self.broadcast({
                "type": "stream_started", "device": self.device, "seq": ctrl.seq,
            })
            return

        if ctrl.type is CtrlType.STREAM_END:
            try:
                reason = EosReason(ctrl.arg)
            except ValueError:
                reason = EosReason.TRANSPORT
            await self._finalize(reason)

    # -- audio -------------------------------------------------------------
    async def _on_audio(self, payload: bytes) -> None:
        if self.session is None:
            # A device that only sends the specified END frame still works:
            # the first audio implicitly opens a session.
            log.info("[%s] audio with no open session, opening implicitly", self.device)
            self._open_session(seq=0)

        s = self.session
        assert s is not None

        if s.total_bytes == 0 and len(payload) > CHUNK_BYTES:
            s.preroll_bytes = len(payload)
            log.info("[%s] pre-roll received: %d B (%.0f ms)%s",
                     self.device, len(payload), duration_ms(len(payload)),
                     "" if len(payload) == PREROLL_BYTES else "  [!= expected 16000 B]")
        else:
            s.live_bytes += len(payload)

        s.pcm += payload
        self._touch_watchdog()

        # Streaming engines get audio as it lands; buffered ones only append,
        # which is cheap enough to do on the event loop.
        if self.backend.streaming:
            partial = await self._loop.run_in_executor(None, s.asr.feed, payload)
            if partial and partial != s.partial:
                s.partial = partial
                await self._send_text(f"partial: {partial}")
                await self.broadcast({
                    "type": "partial", "device": self.device, "text": partial,
                })
        else:
            s.asr.feed(payload)

    # -- session helpers ---------------------------------------------------
    def _open_session(self, seq: int) -> None:
        self.session = Session(
            device=self.device,
            seq=seq,
            asr=self.backend.new_session(),
            started=self._loop.time(),
        )
        self._touch_watchdog()

    async def _finalize(self, reason: EosReason) -> None:
        s, self.session = self.session, None
        if s is None:
            return

        wall = self._loop.time() - s.started
        audio_ms = duration_ms(s.total_bytes)
        log.info("[%s] session #%d closed (%s): %d B = %.0f ms audio "
                 "(pre-roll %d B + live %d B) in %.2f s wall",
                 self.device, s.seq, reason.label, s.total_bytes, audio_ms,
                 s.preroll_bytes, s.live_bytes, wall)

        if s.total_bytes == 0:
            return

        wav = pcm_to_wav_bytes(bytes(s.pcm))
        path = self._write_wav(s, wav)

        transcript = await self._loop.run_in_executor(None, s.asr.finish)
        log.info("[%s] transcript: %s", self.device, transcript or "<empty>")

        await self._send_text(f"final: {transcript}")
        await self.broadcast({
            "type": "final", "device": self.device, "text": transcript,
            "durationMs": round(audio_ms),
        })
        if path is not None:
            log.debug("[%s] wav written to %s", self.device, path)

    def _write_wav(self, s: Session, wav: bytes) -> Optional[Path]:
        if self.out_dir is None:
            return None
        stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
        safe = s.device.replace(":", "_").replace(".", "-")
        path = self.out_dir / f"{stamp}_{safe}_s{s.seq:04d}.wav"
        path.write_bytes(wav)
        return path

    async def _send_text(self, text: str) -> None:
        with contextlib.suppress(Exception):
            await self.ws.send(text)

    # -- watchdog ----------------------------------------------------------
    # One long-lived poller per connection rather than a task per 20 ms chunk:
    # at 50 chunks/second the create-and-cancel churn would dominate the
    # server's CPU profile long before the ASR does.
    def _touch_watchdog(self) -> None:
        self._last_audio = self._loop.time()

    def _cancel_watchdog(self) -> None:
        if self._watchdog is not None:
            self._watchdog.cancel()
            self._watchdog = None

    async def _watchdog_run(self) -> None:
        """Close a session whose END frame never arrived (Wi-Fi drop, reset)."""
        poll = min(0.5, max(0.1, self.idle_finalize_s / 4.0))
        try:
            while True:
                await asyncio.sleep(poll)
                if self.session is None:
                    continue
                if self._loop.time() - self._last_audio >= self.idle_finalize_s:
                    log.warning("[%s] no audio for %.1f s and no END frame; finalising",
                                self.device, self.idle_finalize_s)
                    await self._finalize(EosReason.TRANSPORT)
        except asyncio.CancelledError:
            return


# ---------------------------------------------------------------------------
def make_handler(
    backend: AsrBackend, out_dir: Optional[Path], idle_finalize_s: float
) -> Callable[[ServerConnection], Awaitable[None]]:
    """Keep dashboard subscribers and the live roster scoped to one server."""
    dashboard_clients: set[ServerConnection] = set()
    active_devices: set[str] = set()

    async def broadcast(event: DashboardEvent) -> None:
        device = event.get("device")
        if isinstance(device, str):
            if event.get("type") == "device_connected":
                active_devices.add(device)
            elif event.get("type") == "device_disconnected":
                active_devices.discard(device)

        if not dashboard_clients:
            return
        message = json.dumps(event)
        dead: list[ServerConnection] = []
        for client in tuple(dashboard_clients):
            try:
                await client.send(message)
            except Exception:  # noqa: BLE001 - remove disconnected dashboards
                dead.append(client)
        dashboard_clients.difference_update(dead)

    async def dashboard_handler(ws: ServerConnection) -> None:
        dashboard_clients.add(ws)
        try:
            await ws.send(json.dumps({"type": "devices_snapshot", "devices": sorted(active_devices)}))
            log.info("dashboard connected")
            async for _message in ws:
                pass
        finally:
            dashboard_clients.discard(ws)
            log.info("dashboard disconnected")

    async def handler(ws: ServerConnection) -> None:
        request = getattr(ws, "request", None)
        path = getattr(request, "path", "")
        if path.split("?", 1)[0] == "/dashboard":
            await dashboard_handler(ws)
            return
        await DeviceConnection(ws, backend, out_dir, idle_finalize_s, broadcast).run()

    return handler


async def main_async(args: argparse.Namespace) -> None:
    out_dir: Optional[Path] = None
    if args.out_dir:
        out_dir = Path(args.out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        log.info("writing WAV captures to %s", out_dir.resolve())

    backend_kwargs: dict = {}
    if args.asr in ("whisper", "faster-whisper"):
        backend_kwargs = {
            "model_size": args.whisper_model,
            "device": args.whisper_device,
            "compute_type": args.whisper_compute,
            "language": args.language,
        }
    elif args.asr == "deepgram":
        backend_kwargs = {
            "model": args.deepgram_model,
            "language": args.language,
        }
    elif args.asr == "vosk":
        if not args.vosk_model:
            sys.exit("--vosk-model is required when --asr vosk")
        backend_kwargs = {"model_path": args.vosk_model}

    backend = build_backend(args.asr, **backend_kwargs)
    log.info("ASR backend: %s (%s)", backend.name,
             "streaming" if backend.streaming else "buffered")

    handler = make_handler(backend, out_dir, args.idle_finalize)
    stop = asyncio.get_running_loop().create_future()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError, AttributeError):
            asyncio.get_running_loop().add_signal_handler(
                sig, lambda: stop.done() or stop.set_result(None))

    async with serve(
        handler,
        args.host,
        args.port,
        # The pre-roll arrives as one 16 000-byte message; leave headroom.
        max_size=1 << 20,
        # Server-side keepalive complements the device's own ping cadence.
        ping_interval=20,
        ping_timeout=20,
        compression=None,          # PCM does not compress; skip the CPU cost
    ):
        log.info("listening on ws://%s:%d%s", args.host, args.port, args.path_hint)
        try:
            await stop
        except (KeyboardInterrupt, asyncio.CancelledError):
            pass
    log.info("shut down")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=int(os.getenv("PORT", "8770")))
    p.add_argument("--out-dir", default="./captures",
                   help="directory for assembled WAV files ('' to disable)")
    p.add_argument("--asr", default="null",
                    choices=["null", "none", "whisper", "faster-whisper", "vosk", "deepgram"])
    p.add_argument("--deepgram-model", default="nova-3")
    p.add_argument("--whisper-model", default="base.en")
    p.add_argument("--whisper-device", default="auto", choices=["auto", "cpu", "cuda"])
    p.add_argument("--whisper-compute", default="int8")
    p.add_argument("--vosk-model", default=None, help="path to an unpacked Vosk model")
    p.add_argument("--language", default="en")
    p.add_argument("--idle-finalize", type=float, default=3.0,
                   help="seconds of silence on the socket before force-closing a session")
    p.add_argument("--log-level", default="INFO")
    p.add_argument("--path-hint", default="/stream",
                   help="cosmetic; the server accepts any path")
    return p


def main() -> None:
    args = build_parser().parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)-7s %(name)-7s %(message)s",
    )
    if args.out_dir == "":
        args.out_dir = None
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
