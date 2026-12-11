"""Protocol primitives shared by the simulated CRI stream service."""

import json
import struct
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, Optional

from .limits import BufferLimitError


class StreamKind(str, Enum):
    EXEC = "exec"
    ATTACH = "attach"
    PORT_FORWARD = "port-forward"

    @classmethod
    def parse(cls, value: str) -> "StreamKind":
        if isinstance(value, StreamKind):
            return value
        try:
            return cls(str(value).strip().lower())
        except ValueError:
            raise ValueError("unknown stream kind: {!r}".format(value))


class GenerationState(str, Enum):
    ACTIVE = "active"
    FROZEN = "frozen"
    RETIRED = "retired"
    CLOSED = "closed"
    EXITED = "exited"


class ConnectionState(str, Enum):
    ACTIVE = "active"
    STALE = "stale"
    CLOSED = "closed"


class RecoveryMode(str, Enum):
    RESUME = "resume-generation"
    NEW_STREAM = "new-isolated-stream"


FRAME_MAGIC = b"CRSF"
FRAME_HEADER = struct.Struct(">4sI")


@dataclass(frozen=True)
class ExitNotice:
    """The one final exit result owned by one backend process generation."""

    notice_id: str
    stream_id: str
    generation_id: str
    process_id: str
    code: int
    seq: int
    timestamp: float
    source: str = "runtime"
    signal: Optional[int] = None

    def as_dict(self) -> Dict[str, Any]:
        return {
            "notice_id": self.notice_id,
            "stream_id": self.stream_id,
            "generation_id": self.generation_id,
            "process_id": self.process_id,
            "code": self.code,
            "seq": self.seq,
            "timestamp": self.timestamp,
            "source": self.source,
            "signal": self.signal,
        }


@dataclass
class WindowSize:
    rows: int
    cols: int
    x_pixels: int = 0
    y_pixels: int = 0

    def validate(self) -> None:
        values = (self.rows, self.cols, self.x_pixels, self.y_pixels)
        if any(not isinstance(value, int) or isinstance(value, bool) for value in values):
            raise ValueError("window dimensions must be integers")
        if not (1 <= self.rows <= 10000 and 1 <= self.cols <= 10000):
            raise ValueError("rows and cols must be between 1 and 10000")
        if self.x_pixels < 0 or self.y_pixels < 0:
            raise ValueError("pixel dimensions cannot be negative")

    def as_tuple(self):
        return (self.rows, self.cols, self.x_pixels, self.y_pixels)


def encode_frame(message: Dict[str, Any]) -> bytes:
    payload = json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return FRAME_HEADER.pack(FRAME_MAGIC, len(payload)) + payload


class FrameDecoder:
    """Incremental length-prefixed JSON frame decoder with a hard frame cap."""

    def __init__(self, max_frame_bytes: int = 1024 * 1024):
        if max_frame_bytes <= 0:
            raise ValueError("max_frame_bytes must be positive")
        self.max_frame_bytes = max_frame_bytes
        self._buffer = bytearray()
        self.frames_decoded = 0

    def feed(self, data: bytes):
        self._buffer.extend(bytes(data))
        while True:
            if len(self._buffer) < FRAME_HEADER.size:
                return
            magic, length = FRAME_HEADER.unpack_from(self._buffer, 0)
            if magic != FRAME_MAGIC:
                raise BufferLimitError("invalid frame magic")
            if length > self.max_frame_bytes:
                raise BufferLimitError("frame length {} exceeds cap {}".format(
                    length, self.max_frame_bytes
                ))
            total = FRAME_HEADER.size + length
            if len(self._buffer) < total:
                return
            payload = bytes(self._buffer[FRAME_HEADER.size:total])
            del self._buffer[:total]
            message = json.loads(payload.decode("utf-8"))
            self.frames_decoded += 1
            yield message

    def buffered_bytes(self) -> int:
        return len(self._buffer)
