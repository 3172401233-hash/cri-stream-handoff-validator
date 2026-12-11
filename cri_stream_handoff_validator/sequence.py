"""Monotonic offsets, bounded queues, replay deduplication, and input ledger."""

from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Deque, Dict, List, Optional

from .limits import BufferLimitError, MemoryAccountant, SequenceGapError


@dataclass(frozen=True)
class OutputChunk:
    """One output fragment in a generation's byte-offset namespace."""

    seq: int
    start: int
    end: int
    data: bytes


class BoundedOutputQueue:
    """Unacknowledged output chunks with hard byte and chunk-count caps."""

    def __init__(
        self,
        max_bytes: int,
        max_chunks: int,
        accountant: Optional[MemoryAccountant] = None,
        category: str = "output",
    ):
        if max_bytes <= 0 or max_chunks <= 0:
            raise ValueError("queue limits must be positive")
        self.max_bytes = max_bytes
        self.max_chunks = max_chunks
        self.accountant = accountant
        self.category = category
        self._chunks: Deque[OutputChunk] = deque()
        self.payload_bytes = 0

    def __len__(self) -> int:
        return len(self._chunks)

    def push(self, seq: int, start: int, data: bytes) -> OutputChunk:
        data = bytes(data)
        end = start + len(data)
        if len(data) > self.max_bytes:
            raise BufferLimitError("single output chunk exceeds queue byte cap")
        if self.payload_bytes + len(data) > self.max_bytes:
            raise BufferLimitError("output queue byte cap exceeded")
        if len(self._chunks) + 1 > self.max_chunks:
            raise BufferLimitError("output queue chunk cap exceeded")
        if self.accountant is not None:
            self.accountant.reserve(self.category, len(data), 1)
        chunk = OutputChunk(seq=seq, start=start, end=end, data=data)
        self._chunks.append(chunk)
        self.payload_bytes += len(data)
        return chunk

    def ack_through(self, ack_offset: int) -> int:
        """Remove chunks whose complete byte range is before ``ack_offset``."""
        removed_bytes = 0
        removed_chunks = 0
        while self._chunks and self._chunks[0].end <= ack_offset:
            chunk = self._chunks.popleft()
            removed_bytes += len(chunk.data)
            removed_chunks += 1
        self.payload_bytes -= removed_bytes
        if self.accountant is not None and removed_bytes:
            self.accountant.release(self.category, removed_bytes, removed_chunks)
        return removed_bytes

    def chunks(self) -> List[OutputChunk]:
        return list(self._chunks)

    def snapshot(self):
        return {
            "payload_bytes": self.payload_bytes,
            "chunks": len(self._chunks),
            "max_bytes": self.max_bytes,
            "max_chunks": self.max_chunks,
        }


@dataclass
class WindowEvent:
    seq: int
    rows: int
    cols: int
    x_pixels: int = 0
    y_pixels: int = 0
    timestamp: float = 0.0

    def byte_size(self) -> int:
        return 64

    def as_dict(self):
        return {
            "seq": self.seq,
            "rows": self.rows,
            "cols": self.cols,
            "x_pixels": self.x_pixels,
            "y_pixels": self.y_pixels,
            "timestamp": self.timestamp,
        }


class BoundedEventRing:
    """Fixed-capacity ring for resize/window and other small control events."""

    def __init__(self, max_events: int, max_payload_bytes: int = 256 * 1024):
        if max_events <= 0:
            raise ValueError("max_events must be positive")
        self.max_events = max_events
        self.max_payload_bytes = max_payload_bytes
        self._events: Deque[WindowEvent] = deque(maxlen=max_events)
        self.payload_bytes = 0
        self.evicted = 0

    def append(self, event: WindowEvent) -> None:
        size = event.byte_size()
        if size > self.max_payload_bytes:
            raise BufferLimitError("control event exceeds event byte cap")
        if len(self._events) == self.max_events:
            old = self._events[0]
            self.payload_bytes -= old.byte_size()
            self.evicted += 1
        self._events.append(event)
        self.payload_bytes += size

    def latest(self) -> Optional[WindowEvent]:
        return self._events[-1] if self._events else None

    def list(self) -> List[WindowEvent]:
        return list(self._events)

    def snapshot(self):
        return {
            "events": len(self._events),
            "max_events": self.max_events,
            "payload_bytes": self.payload_bytes,
            "evicted": self.evicted,
        }


class ByteReassembler:
    """Reassemble one generation's offset stream and dedupe replays.

    The reassembler only retains out-of-order gaps. Contiguous bytes are
    returned to the caller and are not retained here, so a long-lived client
    transcript has to enforce its own cap.
    """

    def __init__(self, max_gap_bytes: int = 1024 * 1024):
        self.max_gap_bytes = max_gap_bytes
        self.next_offset = 0
        self.gap_bytes = 0
        self.deduplicated_bytes = 0
        self._pending: Dict[int, bytes] = {}

    def feed(self, start: int, data: bytes) -> bytes:
        data = bytes(data)
        if start < 0:
            raise ValueError("negative offset")
        end = start + len(data)
        if end <= self.next_offset:
            self.deduplicated_bytes += len(data)
            return b""
        if start < self.next_offset:
            overlap = self.next_offset - start
            data = data[overlap:]
            start = self.next_offset
        if start == self.next_offset:
            emitted = bytearray(data)
            self.next_offset = start + len(data)
            while self.next_offset in self._pending:
                chunk = self._pending.pop(self.next_offset)
                self.gap_bytes -= len(chunk)
                emitted.extend(chunk)
                self.next_offset += len(chunk)
            return bytes(emitted)
        if self.gap_bytes + len(data) > self.max_gap_bytes:
            raise BufferLimitError("reassembly gap byte cap exceeded")
        if start in self._pending:
            raise SequenceGapError("overlapping future fragment without merge support")
        self._pending[start] = data
        self.gap_bytes += len(data)
        return b""

    def snapshot(self):
        return {
            "next_offset": self.next_offset,
            "pending_fragments": len(self._pending),
            "gap_bytes": self.gap_bytes,
            "max_gap_bytes": self.max_gap_bytes,
            "deduplicated_bytes": self.deduplicated_bytes,
        }


@dataclass
class PendingInput:
    seq: int
    data: bytes
    byte_offset: int
    written: int = 0


class InputLedger:
    """Ordered client input with partial-write tracking and hard caps."""

    def __init__(self, max_bytes: int, max_frames: int):
        self.max_bytes = max_bytes
        self.max_frames = max_frames
        self._pending: Deque[PendingInput] = deque()
        self.next_seq = 0
        self.accepted_bytes = 0
        self.written_bytes = 0
        self.accepted_frames = 0
        self.duplicate_frames = 0

    def accept(self, seq: int, data: bytes) -> bool:
        data = bytes(data)
        if seq < self.next_seq:
            self.duplicate_frames += 1
            return True
        if seq != self.next_seq:
            raise SequenceGapError(
                "expected input seq {}, got {}".format(self.next_seq, seq)
            )
        pending_bytes = sum(len(item.data) - item.written for item in self._pending)
        if len(data) > self.max_bytes or pending_bytes + len(data) > self.max_bytes:
            raise BufferLimitError("input buffer byte cap exceeded")
        if self.accepted_frames + 1 > self.max_frames:
            raise BufferLimitError("input frame cap exceeded")
        self._pending.append(
            PendingInput(seq=seq, data=data, byte_offset=self.accepted_bytes)
        )
        self.next_seq += 1
        self.accepted_bytes += len(data)
        self.accepted_frames += 1
        return False

    def pump(self, write: Callable[[bytes], int]) -> int:
        while self._pending:
            item = self._pending[0]
            chunk = item.data[item.written:]
            written = int(write(chunk))
            if written < 0 or written > len(chunk):
                raise OSError("backend write returned an invalid length")
            if written == 0:
                break
            item.written += written
            self.written_bytes += written
            if item.written == len(item.data):
                self._pending.popleft()
        return self.written_bytes

    def pending_bytes(self) -> int:
        return sum(len(item.data) - item.written for item in self._pending)

    def snapshot(self):
        return {
            "accepted_frames": self.accepted_frames,
            "accepted_bytes": self.accepted_bytes,
            "written_bytes": self.written_bytes,
            "pending_bytes": self.pending_bytes(),
            "pending_frames": len(self._pending),
            "duplicate_frames": self.duplicate_frames,
            "max_bytes": self.max_bytes,
            "max_frames": self.max_frames,
        }
