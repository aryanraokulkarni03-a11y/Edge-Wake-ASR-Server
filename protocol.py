"""Wire format shared with the firmware.

Mirrors firmware/main/kws_protocol.h. Every message is a WebSocket BINARY
frame; an 8-byte frame whose first four bytes are ``AKWS`` is a control frame,
anything else is raw little-endian signed 16-bit mono PCM at 16 kHz.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from enum import IntEnum

MAGIC = b"AKWS"
CTRL_FRAME_LEN = 8
PROTOCOL_VERSION = 1

SAMPLE_RATE = 16000
SAMPLE_WIDTH = 2          # bytes, signed 16-bit
CHANNELS = 1

PREROLL_MS = 500
CHUNK_MS = 20
CHUNK_BYTES = SAMPLE_RATE * CHUNK_MS // 1000 * SAMPLE_WIDTH      # 640
PREROLL_BYTES = SAMPLE_RATE * PREROLL_MS // 1000 * SAMPLE_WIDTH  # 16000


class CtrlType(IntEnum):
    HELLO = 0x00
    STREAM_START = 0x01
    STREAM_END = 0x02


class EosReason(IntEnum):
    SILENCE = 0
    MAX_LEN = 1
    TRANSPORT = 2

    @property
    def label(self) -> str:
        return {
            EosReason.SILENCE: "vad-silence",
            EosReason.MAX_LEN: "max-length",
            EosReason.TRANSPORT: "transport-drop",
        }[self]


@dataclass(frozen=True)
class ControlFrame:
    type: CtrlType
    arg: int
    seq: int

    def __str__(self) -> str:  # pragma: no cover - logging sugar
        if self.type is CtrlType.STREAM_END:
            try:
                detail = EosReason(self.arg).label
            except ValueError:
                detail = f"reason={self.arg}"
        elif self.type is CtrlType.STREAM_START:
            detail = f"preroll={self.arg * 10}ms"
        else:
            detail = f"version={self.arg}"
        return f"{self.type.name}(seq={self.seq}, {detail})"


def parse(payload: bytes) -> ControlFrame | None:
    """Return a ControlFrame if ``payload`` is one, else None (it is audio).

    The length check comes first so the common case — a 640-byte audio chunk —
    costs one integer comparison.
    """
    if len(payload) != CTRL_FRAME_LEN or not payload.startswith(MAGIC):
        return None

    raw_type, arg, seq = struct.unpack_from("<BBH", payload, 4)
    try:
        ctrl_type = CtrlType(raw_type)
    except ValueError:
        return None
    return ControlFrame(ctrl_type, arg, seq)


def pack(ctrl_type: CtrlType, arg: int = 0, seq: int = 0) -> bytes:
    """Build a control frame (used by the loopback test client)."""
    return MAGIC + struct.pack("<BBH", int(ctrl_type), arg & 0xFF, seq & 0xFFFF)


def duration_ms(pcm_bytes: int) -> float:
    return pcm_bytes / (SAMPLE_RATE * SAMPLE_WIDTH) * 1000.0
