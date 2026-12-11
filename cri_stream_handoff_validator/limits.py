"""Errors and explicit resource budgets for stream handoff validation."""

from dataclasses import dataclass


class StreamHandoffError(RuntimeError):
    """Base class for handoff protocol failures."""


class GenerationFencedError(StreamHandoffError):
    """A message arrived for a connection/generation that is no longer active."""


class UnknownConnectionError(StreamHandoffError):
    """The client connection id is not known to this service incarnation."""


class StreamNotFoundError(StreamHandoffError):
    """The logical stream id does not exist."""


class ResumeTokenError(StreamHandoffError):
    """A resume token is missing, unknown, mismatched, or retired."""


class BufferLimitError(StreamHandoffError):
    """A bounded queue, ring, reassembler, or global budget was exceeded."""


class SequenceGapError(StreamHandoffError):
    """Client input sequence numbers skipped or moved backwards unexpectedly."""


class UnsupportedControlError(StreamHandoffError):
    """A control operation is not valid for this stream kind."""


class ProcessExitedError(StreamHandoffError):
    """Data or control was sent to a backend process that has already exited."""


class SLOViolation(StreamHandoffError):
    """A recovery, throughput, or latency acceptance threshold was missed."""


@dataclass(frozen=True)
class MemoryLimits:
    """Hard caps for every long-lived stream-related structure.

    Payload caps are enforced on actual ``bytes`` objects. Item caps prevent
    metadata and tiny messages from growing without bound. The values are
    deliberately small enough for deterministic tests while remaining far
    above the workload used by the benchmark.
    """

    max_streams: int = 128
    max_generations_per_stream: int = 4
    max_connections_per_generation: int = 2
    max_connections_total: int = 1024
    max_input_bytes_per_generation: int = 1024 * 1024
    max_output_bytes_per_generation: int = 4 * 1024 * 1024
    max_output_chunks: int = 4096
    max_input_frames: int = 1024
    max_window_events: int = 256
    max_exit_notices: int = 1024
    max_frame_bytes: int = 1024 * 1024
    max_reassembly_gap_bytes: int = 1024 * 1024
    max_transcript_bytes: int = 16 * 1024 * 1024
    max_tracked_payload_bytes: int = 64 * 1024 * 1024
    stream_metadata_bytes: int = 512
    trace_events: int = 20000
    denial_events: int = 1000
    recovery_deadline_seconds: float = 3.0
    throughput_min_ratio: float = 0.75
    p99_max_ratio: float = 1.15

    def validate(self) -> None:
        positive_ints = {
            "max_streams": self.max_streams,
            "max_generations_per_stream": self.max_generations_per_stream,
            "max_connections_per_generation": self.max_connections_per_generation,
            "max_connections_total": self.max_connections_total,
            "max_input_bytes_per_generation": self.max_input_bytes_per_generation,
            "max_output_bytes_per_generation": self.max_output_bytes_per_generation,
            "max_output_chunks": self.max_output_chunks,
            "max_input_frames": self.max_input_frames,
            "max_window_events": self.max_window_events,
            "max_exit_notices": self.max_exit_notices,
            "max_frame_bytes": self.max_frame_bytes,
            "max_reassembly_gap_bytes": self.max_reassembly_gap_bytes,
            "max_transcript_bytes": self.max_transcript_bytes,
            "max_tracked_payload_bytes": self.max_tracked_payload_bytes,
            "stream_metadata_bytes": self.stream_metadata_bytes,
            "trace_events": self.trace_events,
            "denial_events": self.denial_events,
        }
        for name, value in positive_ints.items():
            if not isinstance(value, int) or value <= 0:
                raise ValueError("{} must be a positive integer".format(name))
        if self.recovery_deadline_seconds <= 0:
            raise ValueError("recovery_deadline_seconds must be positive")
        if not 0 < self.throughput_min_ratio <= 1:
            raise ValueError("throughput_min_ratio must be in (0, 1]")
        if self.p99_max_ratio < 1:
            raise ValueError("p99_max_ratio must be >= 1")


class MemoryAccountant:
    """Track current payload bytes and item counts across bounded structures."""

    def __init__(self, limits: MemoryLimits):
        limits.validate()
        self.limits = limits
        self.bytes_by_category = {}
        self.items_by_category = {}
        self.peak_bytes = 0

    def reserve(self, category: str, size: int = 0, items: int = 1) -> None:
        size = int(size)
        items = int(items)
        if size < 0 or items < 0:
            raise BufferLimitError("negative memory reservation")
        current_bytes = self.bytes_by_category.get(category, 0)
        current_items = self.items_by_category.get(category, 0)
        total = self.total_bytes() + size
        if total > self.limits.max_tracked_payload_bytes:
            raise BufferLimitError(
                "global tracked payload budget exceeded: {} > {}".format(
                    total, self.limits.max_tracked_payload_bytes
                )
            )
        self.bytes_by_category[category] = current_bytes + size
        self.items_by_category[category] = current_items + items
        self.peak_bytes = max(self.peak_bytes, self.total_bytes())

    def release(self, category: str, size: int = 0, items: int = 1) -> None:
        current_bytes = self.bytes_by_category.get(category, 0)
        current_items = self.items_by_category.get(category, 0)
        self.bytes_by_category[category] = max(0, current_bytes - int(size))
        self.items_by_category[category] = max(0, current_items - int(items))

    def total_bytes(self) -> int:
        return sum(self.bytes_by_category.values())

    def total_items(self) -> int:
        return sum(self.items_by_category.values())

    def snapshot(self):
        return {
            "tracked_payload_bytes": self.total_bytes(),
            "tracked_items": self.total_items(),
            "peak_tracked_payload_bytes": self.peak_bytes,
            "bytes_by_category": dict(self.bytes_by_category),
            "items_by_category": dict(self.items_by_category),
            "global_limit_bytes": self.limits.max_tracked_payload_bytes,
        }
