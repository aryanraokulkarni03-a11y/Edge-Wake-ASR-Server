"""Pluggable automatic speech recognition back ends.

The WebSocket server does not care which engine is behind this interface; it
feeds PCM in as it arrives and asks for a transcript when the device sends its
end-of-stream control frame.

Two behaviours are supported:

* buffered  -- ``feed`` accumulates, ``finish`` transcribes the whole utterance
* streaming -- ``feed`` transcribes incrementally and ``finish`` flushes

``FasterWhisperBackend`` is buffered (Whisper needs the whole segment to be
any good on short commands). ``VoskBackend`` is genuinely streaming and emits
partial hypotheses. ``NullBackend`` just measures, for wiring up the pipeline
before you commit to an engine.
"""

from __future__ import annotations

import abc
import io
import json
import logging
import os
import threading
import wave
from typing import Optional

from websockets.sync.client import connect

from protocol import CHANNELS, SAMPLE_RATE, SAMPLE_WIDTH, duration_ms

log = logging.getLogger("asr")


def pcm_to_wav_bytes(pcm: bytes) -> bytes:
    """Wrap raw PCM in a canonical 16 kHz / 16-bit / mono WAV container."""
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wav:
        wav.setnchannels(CHANNELS)
        wav.setsampwidth(SAMPLE_WIDTH)
        wav.setframerate(SAMPLE_RATE)
        wav.writeframes(pcm)
    return buf.getvalue()


class AsrBackend(abc.ABC):
    """One instance per server; ``new_session`` returns per-utterance state."""

    name = "abstract"
    streaming = False

    @abc.abstractmethod
    def new_session(self) -> "AsrSession":
        ...


class AsrSession(abc.ABC):
    @abc.abstractmethod
    def feed(self, pcm: bytes) -> Optional[str]:
        """Accept more audio. May return a partial hypothesis."""

    @abc.abstractmethod
    def finish(self) -> str:
        """Return the final transcript for this utterance."""


# ---------------------------------------------------------------------------
# Null / measurement backend
# ---------------------------------------------------------------------------
class NullBackend(AsrBackend):
    name = "null"

    def new_session(self) -> AsrSession:
        return _NullSession()


class _NullSession(AsrSession):
    def __init__(self) -> None:
        self._n = 0

    def feed(self, pcm: bytes) -> Optional[str]:
        self._n += len(pcm)
        return None

    def finish(self) -> str:
        return f"<no ASR configured: {duration_ms(self._n) / 1000:.2f} s captured>"


# ---------------------------------------------------------------------------
# faster-whisper (buffered)
# ---------------------------------------------------------------------------
class FasterWhisperBackend(AsrBackend):
    name = "faster-whisper"

    def __init__(self, model_size: str = "base.en", device: str = "auto",
                 compute_type: str = "int8", language: str = "en") -> None:
        from faster_whisper import WhisperModel  # imported lazily

        log.info("loading faster-whisper '%s' (%s / %s)", model_size, device, compute_type)
        self._model = WhisperModel(model_size, device=device, compute_type=compute_type)
        self._language = language

    def new_session(self) -> AsrSession:
        return _WhisperSession(self._model, self._language)


class _WhisperSession(AsrSession):
    def __init__(self, model, language: str) -> None:
        self._model = model
        self._language = language
        self._buf = bytearray()

    def feed(self, pcm: bytes) -> Optional[str]:
        self._buf += pcm
        return None

    def finish(self) -> str:
        if not self._buf:
            return ""

        import numpy as np

        # Whisper wants float32 in [-1, 1] at 16 kHz, which is exactly the
        # rate the device streams at, so no resampling is needed.
        audio = np.frombuffer(bytes(self._buf), dtype="<i2").astype("float32") / 32768.0
        segments, _info = self._model.transcribe(
            audio,
            language=self._language,
            beam_size=5,
            vad_filter=False,          # the device already gated on RMS VAD
            condition_on_previous_text=False,
        )
        return " ".join(s.text.strip() for s in segments).strip()


# ---------------------------------------------------------------------------
# Vosk (true streaming)
# ---------------------------------------------------------------------------
class VoskBackend(AsrBackend):
    name = "vosk"
    streaming = True

    def __init__(self, model_path: str) -> None:
        from vosk import Model, SetLogLevel  # imported lazily

        SetLogLevel(-1)
        log.info("loading vosk model from %s", model_path)
        self._model = Model(model_path)

    def new_session(self) -> AsrSession:
        from vosk import KaldiRecognizer

        return _VoskSession(KaldiRecognizer(self._model, SAMPLE_RATE))


class _VoskSession(AsrSession):
    def __init__(self, recognizer) -> None:
        self._rec = recognizer
        self._parts: list[str] = []

    def feed(self, pcm: bytes) -> Optional[str]:
        if self._rec.AcceptWaveform(pcm):
            text = json.loads(self._rec.Result()).get("text", "")
            if text:
                self._parts.append(text)
                return text
            return None
        return json.loads(self._rec.PartialResult()).get("partial") or None

    def finish(self) -> str:
        tail = json.loads(self._rec.FinalResult()).get("text", "")
        if tail:
            self._parts.append(tail)
        return " ".join(p for p in self._parts if p).strip()


# ---------------------------------------------------------------------------
# Deepgram live WebSocket backend
# ---------------------------------------------------------------------------
class DeepgramBackend(AsrBackend):
    name = "deepgram"
    streaming = True

    def __init__(self, model: str = "nova-3", language: str = "en") -> None:
        api_key = os.getenv("DEEPGRAM_API_KEY")
        if not api_key:
            raise RuntimeError("DEEPGRAM_API_KEY is required when --asr deepgram")
        self._api_key = api_key
        self._model = model
        self._language = language

    def new_session(self) -> AsrSession:
        return _DeepgramSession(self._api_key, self._model, self._language)


class _DeepgramSession(AsrSession):
    def __init__(self, api_key: str, model: str, language: str) -> None:
        self._api_key = api_key
        self._url = (
            "wss://api.deepgram.com/v1/listen?"
            f"model={model}&language={language}&encoding=linear16&"
            "sample_rate=16000&channels=1&interim_results=true&smart_format=true"
        )
        self._ws = None
        self._reader: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._latest = ""
        self._final = ""
        self._closed = False

    def _ensure_connected(self) -> None:
        if self._ws is not None:
            return
        self._ws = connect(
            self._url,
            additional_headers={"Authorization": f"Token {self._api_key}"},
            ping_interval=20,
            ping_timeout=20,
        )
        self._reader = threading.Thread(target=self._receive, daemon=True)
        self._reader.start()

    def _receive(self) -> None:
        assert self._ws is not None
        try:
            for message in self._ws:
                if not isinstance(message, str):
                    continue
                data = json.loads(message)
                if data.get("type") != "Results":
                    continue
                alternatives = data.get("channel", {}).get("alternatives", [])
                text = alternatives[0].get("transcript", "") if alternatives else ""
                if not text:
                    continue
                with self._lock:
                    self._latest = text
                    if data.get("is_final"):
                        self._final = text
        except Exception as exc:  # noqa: BLE001 - surfaced as an empty result
            log.warning("Deepgram receive loop ended: %s", exc)

    def feed(self, pcm: bytes) -> Optional[str]:
        if self._closed:
            return None
        self._ensure_connected()
        assert self._ws is not None
        self._ws.send(pcm)
        with self._lock:
            return self._latest or None

    def finish(self) -> str:
        if self._ws is None:
            return ""
        try:
            self._ws.send(json.dumps({"type": "Finalize"}))
            if self._reader is not None:
                self._reader.join(timeout=2.0)
            with self._lock:
                result = self._final or self._latest
            self._ws.send(json.dumps({"type": "CloseStream"}))
            self._ws.close()
            return result
        finally:
            self._closed = True


# ---------------------------------------------------------------------------
def build_backend(kind: str, **kwargs) -> AsrBackend:
    kind = kind.lower()
    if kind in ("none", "null"):
        return NullBackend()
    if kind in ("whisper", "faster-whisper"):
        return FasterWhisperBackend(**kwargs)
    if kind == "vosk":
        return VoskBackend(**kwargs)
    if kind == "deepgram":
        return DeepgramBackend(**kwargs)
    raise ValueError(f"unknown ASR backend: {kind!r}")
