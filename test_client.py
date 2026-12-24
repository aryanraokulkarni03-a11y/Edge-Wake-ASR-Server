#!/usr/bin/env python3
"""Loopback client that impersonates the ESP32 node.

Replays a WAV file (or a synthetic tone) with exactly the framing the firmware
uses, so the server, the WAV assembly and the ASR pipeline can be validated
before any hardware exists.

    python test_client.py --uri ws://127.0.0.1:8770/stream --wav sample.wav
    python test_client.py --devices 3          # concurrency check, tone audio
"""

from __future__ import annotations

import argparse
import asyncio
import math
import struct
import sys
import wave

import websockets

from protocol import (
    CHUNK_BYTES,
    PREROLL_BYTES,
    PROTOCOL_VERSION,
    SAMPLE_RATE,
    CtrlType,
    EosReason,
    pack,
)


def load_pcm(path: str | None, seconds: float) -> bytes:
    if path is None:
        # 440 Hz tone with a slow amplitude envelope, so the WAV is obviously
        # correct when you open it.
        n = int(SAMPLE_RATE * seconds)
        out = bytearray()
        for i in range(n):
            env = 0.5 * (1.0 - math.cos(2 * math.pi * min(i / n, 1.0)))
            v = int(12000 * env * math.sin(2 * math.pi * 440.0 * i / SAMPLE_RATE))
            out += struct.pack("<h", v)
        return bytes(out)

    with wave.open(path, "rb") as w:
        if w.getframerate() != SAMPLE_RATE or w.getsampwidth() != 2 or w.getnchannels() != 1:
            sys.exit(f"{path}: need 16 kHz / 16-bit / mono, got "
                     f"{w.getframerate()} Hz / {w.getsampwidth()*8}-bit / {w.getnchannels()}ch")
        return w.readframes(w.getnframes())


async def one_device(uri: str, pcm: bytes, index: int, realtime: bool) -> None:
    async with websockets.connect(uri, max_size=1 << 20) as ws:
        await ws.send(pack(CtrlType.HELLO, PROTOCOL_VERSION, 0))

        seq = index + 1
        await ws.send(pack(CtrlType.STREAM_START, PREROLL_MS_UNITS, seq))

        # Pre-roll: exactly one 16 000-byte binary message, as the device sends
        # it (the firmware fragments it at the WebSocket layer; the library
        # reassembles, so a single send is equivalent on the wire semantics).
        preroll, live = pcm[:PREROLL_BYTES], pcm[PREROLL_BYTES:]
        if len(preroll) < PREROLL_BYTES:
            preroll = preroll + b"\x00" * (PREROLL_BYTES - len(preroll))
        await ws.send(preroll)

        for off in range(0, len(live), CHUNK_BYTES):
            await ws.send(live[off:off + CHUNK_BYTES])
            if realtime:
                await asyncio.sleep(0.020)

        await ws.send(pack(CtrlType.STREAM_END, int(EosReason.SILENCE), seq))

        try:
            while True:
                reply = await asyncio.wait_for(ws.recv(), timeout=120)
                print(f"[dev{index}] server -> {reply}")
                if isinstance(reply, str) and reply.startswith("final:"):
                    return
        except asyncio.TimeoutError:
            raise TimeoutError(f"[dev{index}] no final reply within 120 s") from None


PREROLL_MS_UNITS = 50   # 500 ms expressed in the protocol's 10 ms units


async def main_async(args: argparse.Namespace) -> None:
    pcm = load_pcm(args.wav, args.seconds)
    print(f"replaying {len(pcm)} bytes "
          f"({len(pcm) / (SAMPLE_RATE * 2):.2f} s) to {args.uri} "
          f"from {args.devices} device(s)")
    await asyncio.gather(*[
        one_device(args.uri, pcm, i, args.realtime) for i in range(args.devices)
    ])


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--uri", default="ws://127.0.0.1:8770/stream")
    p.add_argument("--wav", default=None, help="16 kHz/16-bit/mono WAV to replay")
    p.add_argument("--seconds", type=float, default=3.0, help="tone length if no --wav")
    p.add_argument("--devices", type=int, default=1, help="simultaneous connections")
    p.add_argument("--realtime", action="store_true",
                   help="pace chunks at 20 ms, as the hardware does")
    asyncio.run(main_async(p.parse_args()))


if __name__ == "__main__":
    main()
