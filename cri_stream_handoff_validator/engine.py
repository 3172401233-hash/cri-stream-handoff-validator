"""Fenced CRI stream/exec/attach/port-forward handoff service.

The engine is intentionally transport-independent. Scenarios and benchmarks call
the same operations a real streaming proxy would expose: open/resume, input,
resize, output, ACK, close, and exit publication.
"""

import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from .limits import (
    BufferLimitError,
    GenerationFencedError,
    MemoryAccountant,
    MemoryLimits,
    ProcessExitedError,
    ResumeTokenError,
    StreamNotFoundError,
    UnknownConnectionError,
    UnsupportedControlError,
)
from .protocol import (
    ConnectionState,
    ExitNotice,
    GenerationState,
    RecoveryMode,
    StreamKind,
    WindowSize,
)
from .sequence import (
    BoundedEventRing,
    BoundedOutputQueue,
    ByteReassembler,
    InputLedger,
    WindowEvent,
)


@dataclass
class OpenRequest:
    kind: Any
    pod: str
    container: str = "container"
    stream_id: Optional[str] = None
    exec_id: Optional[str] = None
    command: Optional[List[str]] = None
    port: Optional[int] = None
    resume_token: Optional[str] = None
    record_transcript: Optional[bool] = None

    def validate(self) -> StreamKind:
        kind = StreamKind.parse(self.kind)
        if not isinstance(self.pod, str) or not self.pod.strip():
            raise ValueError("pod is required")
        if not isinstance(self.container, str) or not self.container.strip():
            raise ValueError("container is required")
        if kind == StreamKind.PORT_FORWARD:
            if not isinstance(self.port, int) or isinstance(self.port, bool):
                raise ValueError("port is required for port-forward")
            if not 1 <= self.port <= 65535:
                raise ValueError("port must be between 1 and 65535")
        return kind


@dataclass
class OpenAck:
    stream_id: str
    generation_id: str
    connection_id: str
    resume_token: str
    recovery_mode: str
    generation_epoch: int
    service_epoch: int
    output_offset: int
    window: Optional[Dict[str, Any]] = None
    exit: Optional[Dict[str, Any]] = None

    def as_dict(self) -> Dict[str, Any]:
        return {
            "stream_id": self.stream_id,
            "generation_id": self.generation_id,
            "connection_id": self.connection_id,
            "resume_token": self.resume_token,
            "recovery_mode": self.recovery_mode,
            "generation_epoch": self.generation_epoch,
            "service_epoch": self.service_epoch,
            "output_offset": self.output_offset,
            "window": self.window,
            "exit": self.exit,
        }


class BoundedBackendLog:
    """Small bounded audit log for bytes written to a simulated backend."""

    def __init__(self, max_bytes: int = 1024 * 1024, max_chunks: int = 256):
        self.max_bytes = max_bytes
        self.max_chunks = max_chunks
        self._chunks: deque = deque()
        self.byte_count = 0

    def append(self, data: bytes) -> None:
        data = bytes(data)
        while self._chunks and (
            len(self._chunks) >= self.max_chunks
            or self.byte_count + len(data) > self.max_bytes
        ):
            old = self._chunks.popleft()
            self.byte_count -= len(old)
        if len(data) > self.max_bytes:
            data = data[: self.max_bytes]
        self._chunks.append(data)
        self.byte_count += len(data)

    def __contains__(self, item: object) -> bool:
        return item in self._chunks

    def __len__(self) -> int:
        return len(self._chunks)


class VirtualProcess:
    """Deterministic stand-in for a CRI exec/attach process."""

    def __init__(
        self,
        process_id: str,
        external_id: str,
        kind: StreamKind,
        pod: str,
        container: str,
        clock: Callable[[], float],
        input_log_bytes: int = 1024 * 1024,
        input_log_chunks: int = 256,
        window_limit: int = 256,
    ):
        self.process_id = process_id
        self.external_id = external_id
        self.kind = kind
        self.pod = pod
        self.container = container
        self.clock = clock
        self.created_at = clock()
        self.state = "running"
        self.exit_code: Optional[int] = None
        self.canceled = False
        self.input_log = BoundedBackendLog(input_log_bytes, input_log_chunks)
        self.input_bytes = 0
        self.window_events: deque = deque(maxlen=window_limit)
        self.last_window: Optional[WindowSize] = None

    def write(self, data: bytes) -> int:
        if self.state != "running":
            raise ProcessExitedError(
                "process {} is {}".format(self.process_id, self.state)
            )
        data = bytes(data)
        self.input_log.append(data)
        self.input_bytes += len(data)
        return len(data)

    def resize(self, window: WindowSize) -> None:
        window.validate()
        self.window_events.append(window)
        self.last_window = window

    def terminate(self, code: int = 137) -> Optional[int]:
        if self.state != "running":
            return None
        self.canceled = True
        self.state = "exited"
        self.exit_code = code
        return code

    def complete(self, code: int) -> Tuple[int, bool]:
        if self.state == "exited":
            return self.exit_code if self.exit_code is not None else code, False
        self.state = "exited"
        self.exit_code = code
        return code, True


class ForwardEndpoint:
    """Stand-in for a port-forward backend to a pod TCP port."""

    def __init__(
        self,
        process_id: str,
        external_id: str,
        kind: StreamKind,
        pod: str,
        container: str,
        port: int,
        clock: Callable[[], float],
        input_log_bytes: int = 1024 * 1024,
        input_log_chunks: int = 256,
    ):
        self.process_id = process_id
        self.external_id = external_id
        self.kind = kind
        self.pod = pod
        self.container = container
        self.port = port
        self.target = "{}:{}".format(pod, port)
        self.clock = clock
        self.created_at = clock()
        self.open = True
        self.closed = False
        self.input_log = BoundedBackendLog(input_log_bytes, input_log_chunks)
        self.input_bytes = 0
        self.bytes_from_target = 0

    def write(self, data: bytes) -> int:
        if not self.open:
            raise ProcessExitedError("forward {} is closed".format(self.target))
        data = bytes(data)
        self.input_log.append(data)
        self.input_bytes += len(data)
        return len(data)

    def close(self) -> None:
        self.open = False
        self.closed = True


@dataclass
class ClientConnection:
    connection_id: str
    stream_id: str
    generation_id: str
    service_epoch: int
    created_at: float
    record_transcript: bool = True
    state: ConnectionState = ConnectionState.ACTIVE
    transcript: bytearray = field(default_factory=bytearray)
    reassembler: Optional[ByteReassembler] = None
    chunks_received: int = 0
    bytes_received: int = 0
    exit_codes: List[int] = field(default_factory=list)
    exit_notices: List[ExitNotice] = field(default_factory=list)
    last_ack_offset: int = 0
    input_messages: int = 0
    resize_messages: int = 0
    close_messages: int = 0

    def __post_init__(self) -> None:
        if self.reassembler is None:
            self.reassembler = ByteReassembler()


class StreamGeneration:
    def __init__(
        self,
        generation_id: str,
        epoch: int,
        kind: StreamKind,
        backend: Any,
        limits: MemoryLimits,
        accountant: MemoryAccountant,
        clock: Callable[[], float],
    ):
        self.generation_id = generation_id
        self.epoch = epoch
        self.kind = kind
        self.backend = backend
        self.limits = limits
        self.clock = clock
        self.state = GenerationState.ACTIVE
        self.created_at = clock()
        self.output_queue = BoundedOutputQueue(
            limits.max_output_bytes_per_generation,
            limits.max_output_chunks,
            accountant=accountant,
            category="output",
        )
        self.input_ledger = InputLedger(
            limits.max_input_bytes_per_generation,
            limits.max_input_frames,
        )
        self.window_ring = BoundedEventRing(limits.max_window_events)
        self.exit_notice: Optional[ExitNotice] = None
        self.active_connection_id: Optional[str] = None
        self.connections = set()
        self.output_offset = 0
        self.next_output_seq = 0
        self.next_window_seq = 0
        self.close_requested = False
        self.closed_at: Optional[float] = None


class StreamRecord:
    def __init__(
        self,
        stream_id: str,
        client_stream_id: str,
        kind: StreamKind,
        pod: str,
        container: str,
    ):
        self.stream_id = stream_id
        self.client_stream_id = client_stream_id
        self.kind = kind
        self.pod = pod
        self.container = container
        self.state = "open"
        self.generations: Dict[str, StreamGeneration] = {}
        self.order: List[str] = []
        self.current_generation_id: Optional[str] = None


class HandoffStreamService:
    """Registry and state machine enforcing one active generation per stream."""

    def __init__(
        self,
        limits: Optional[MemoryLimits] = None,
        clock: Optional[Callable[[], float]] = None,
        record_transcripts: bool = True,
    ):
        self.limits = limits or MemoryLimits()
        self.limits.validate()
        self.clock = clock or time.monotonic
        self.record_transcripts_default = record_transcripts
        self.accountant = MemoryAccountant(self.limits)
        self._lock = threading.RLock()
        self._uuid = uuid.uuid4
        self._exit_seq = 0
        self.epoch = 1
        self.restart_count = 0
        self.restart_started_at: Optional[float] = None
        self.streams: Dict[str, StreamRecord] = {}
        self.connections: Dict[str, ClientConnection] = {}
        self.resume_tokens: Dict[str, Tuple[str, str]] = {}
        self.trace = deque(maxlen=self.limits.trace_events)
        self.denials = deque(maxlen=self.limits.denial_events)
        self.exit_log = deque(maxlen=self.limits.max_exit_notices)
        self.counters = {
            "opens": 0,
            "resumes": 0,
            "new_generations": 0,
            "input_messages": 0,
            "output_chunks": 0,
            "output_bytes": 0,
            "resize_messages": 0,
            "close_messages": 0,
            "exit_publications": 0,
            "denied_messages": 0,
        }

    def _new_id(self, prefix: str) -> str:
        return "{}-{}".format(prefix, self._uuid().hex[:12])

    def _log(self, event_type: str, **details: Any) -> None:
        record = {"timestamp": self.clock(), "event": event_type}
        record.update(details)
        self.trace.append(record)

    def _deny(self, reason: str, **details: Any) -> None:
        record = {"timestamp": self.clock(), "reason": reason}
        record.update(details)
        self.denials.append(record)
        self.counters["denied_messages"] += 1
        self._log("message_denied", reason=reason, **details)

    def restart_proxy(self) -> int:
        """Simulate a runtime-proxy process restart.

        Stream/process records survive in this laboratory because the container
        runtime and backend processes are separate from the proxy. Every
        connection from the old proxy incarnation is immediately stale.
        """
        with self._lock:
            self.restart_count += 1
            self.restart_started_at = self.clock()
            self.epoch += 1
            stale_connections = 0
            for connection in self.connections.values():
                if connection.state == ConnectionState.ACTIVE:
                    connection.state = ConnectionState.STALE
                    stale_connections += 1
            self._log(
                "proxy_restart",
                epoch=self.epoch,
                stale_connections=stale_connections,
                streams=len(self.streams),
            )
            return self.epoch

    def open_stream(self, request: OpenRequest) -> OpenAck:
        kind = request.validate()
        record_transcript = (
            request.record_transcript
            if request.record_transcript is not None
            else self.record_transcripts_default
        )
        with self._lock:
            if request.resume_token:
                return self._open_resume(request, kind, record_transcript)
            return self._open_new_generation(request, kind, record_transcript)

    def _make_connection(
        self, stream_id: str, generation_id: str, record_transcript: bool
    ) -> ClientConnection:
        connection_id = self._new_id("conn")
        connection = ClientConnection(
            connection_id=connection_id,
            stream_id=stream_id,
            generation_id=generation_id,
            service_epoch=self.epoch,
            created_at=self.clock(),
            record_transcript=record_transcript,
            reassembler=ByteReassembler(self.limits.max_reassembly_gap_bytes),
        )
        if len(self.connections) >= self.limits.max_connections_total:
            stale_id = next(
                (
                    cid
                    for cid, existing in self.connections.items()
                    if existing.state != ConnectionState.ACTIVE
                ),
                None,
            )
            if stale_id is None:
                raise BufferLimitError("max connection count exceeded")
            del self.connections[stale_id]
        self.connections[connection_id] = connection
        return connection

    def _open_resume(
        self, request: OpenRequest, kind: StreamKind, record_transcript: bool
    ) -> OpenAck:
        token = request.resume_token or ""
        binding = self.resume_tokens.get(token)
        if binding is None:
            self._deny("unknown_resume_token", token=token)
            raise ResumeTokenError("unknown resume token")
        stream_id, generation_id = binding
        stream = self.streams.get(stream_id)
        generation = stream.generations.get(generation_id) if stream else None
        if stream is None or generation is None:
            self._deny("resume_binding_missing", stream_id=stream_id, generation_id=generation_id)
            raise ResumeTokenError("resume binding no longer exists")
        if request.stream_id and request.stream_id not in (
            stream_id,
            stream.client_stream_id,
        ):
            self._deny("resume_stream_mismatch", requested=request.stream_id, bound=stream_id)
            raise ResumeTokenError("resume token is bound to another stream")
        if (
            kind != stream.kind
            or request.pod != stream.pod
            or request.container != stream.container
        ):
            self._deny("resume_target_mismatch", stream_id=stream_id)
            raise ResumeTokenError("resume token target does not match request")
        if generation.state in (GenerationState.RETIRED, GenerationState.CLOSED):
            self._deny(
                "resume_generation_retired",
                stream_id=stream_id,
                generation_id=generation_id,
                state=generation.state.value,
            )
            raise ResumeTokenError("resume generation is retired or closed")

        if generation.active_connection_id:
            old_connection = self.connections.get(generation.active_connection_id)
            if old_connection is not None and old_connection.state == ConnectionState.ACTIVE:
                old_connection.state = ConnectionState.STALE

        connection = self._make_connection(stream_id, generation_id, record_transcript)
        generation.active_connection_id = connection.connection_id
        generation.connections.add(connection.connection_id)

        if generation.exit_notice is not None:
            notice = generation.exit_notice
            connection.exit_codes.append(notice.code)
            connection.exit_notices.append(notice)

        for chunk in generation.output_queue.chunks():
            self._deliver_chunk(connection, chunk)

        self.counters["resumes"] += 1
        self.counters["opens"] += 1
        self._log(
            "stream_resumed",
            stream_id=stream_id,
            generation_id=generation_id,
            connection_id=connection.connection_id,
            epoch=generation.epoch,
            replayed_chunks=len(generation.output_queue),
            exit_replayed=generation.exit_notice is not None,
        )
        window = generation.window_ring.latest()
        return OpenAck(
            stream_id=stream_id,
            generation_id=generation_id,
            connection_id=connection.connection_id,
            resume_token=token,
            recovery_mode=RecoveryMode.RESUME.value,
            generation_epoch=generation.epoch,
            service_epoch=self.epoch,
            output_offset=generation.output_offset,
            window=window.as_dict() if window else None,
            exit=generation.exit_notice.as_dict() if generation.exit_notice else None,
        )

    def _create_backend(self, request: OpenRequest, kind: StreamKind) -> Any:
        external_id = request.exec_id or self._new_id("exec")
        process_id = self._new_id("proc")
        if kind == StreamKind.PORT_FORWARD:
            return ForwardEndpoint(
                process_id=process_id,
                external_id=external_id,
                kind=kind,
                pod=request.pod,
                container=request.container,
                port=request.port or 0,
                clock=self.clock,
                input_log_bytes=self.limits.max_input_bytes_per_generation,
                input_log_chunks=min(256, self.limits.max_input_frames),
            )
        return VirtualProcess(
            process_id=process_id,
            external_id=external_id,
            kind=kind,
            pod=request.pod,
            container=request.container,
            clock=self.clock,
            input_log_bytes=self.limits.max_input_bytes_per_generation,
            input_log_chunks=min(256, self.limits.max_input_frames),
            window_limit=self.limits.max_window_events,
        )

    def _retire_generation(self, generation: StreamGeneration) -> None:
        generation.state = GenerationState.RETIRED
        if generation.active_connection_id:
            connection = self.connections.get(generation.active_connection_id)
            if connection is not None and connection.state == ConnectionState.ACTIVE:
                connection.state = ConnectionState.STALE
        generation.active_connection_id = None

    def _open_new_generation(
        self, request: OpenRequest, kind: StreamKind, record_transcript: bool
    ) -> OpenAck:
        client_stream_id = request.stream_id
        if client_stream_id and client_stream_id in self.streams:
            stream = self.streams[client_stream_id]
            if stream.state == "closed":
                self._deny("closed_stream_reopen", stream_id=client_stream_id)
                raise StreamNotFoundError("stream is closed")
            old_generation = stream.generations.get(stream.current_generation_id or "")
            if old_generation is not None:
                self._retire_generation(old_generation)
            stream_id = client_stream_id
            self.counters["new_generations"] += 1
        else:
            if len(self.streams) >= self.limits.max_streams:
                raise BufferLimitError("max streams exceeded")
            stream_id = client_stream_id or self._new_id("stream")
            if stream_id in self.streams:
                raise BufferLimitError("stream id collision")
            stream = StreamRecord(
                stream_id=stream_id,
                client_stream_id=client_stream_id or stream_id,
                kind=kind,
                pod=request.pod,
                container=request.container,
            )
            self.streams[stream_id] = stream
            self.accountant.reserve(
                "stream", self.limits.stream_metadata_bytes, 1
            )

        if len(stream.order) >= self.limits.max_generations_per_stream:
            raise BufferLimitError("max generations per stream exceeded")

        backend = self._create_backend(request, kind)
        generation_id = self._new_id("gen")
        generation = StreamGeneration(
            generation_id=generation_id,
            epoch=len(stream.order) + 1,
            kind=kind,
            backend=backend,
            limits=self.limits,
            accountant=self.accountant,
            clock=self.clock,
        )
        stream.generations[generation_id] = generation
        stream.order.append(generation_id)
        stream.current_generation_id = generation_id

        token = self._new_id("resume")
        self.resume_tokens[token] = (stream_id, generation_id)
        connection = self._make_connection(stream_id, generation_id, record_transcript)
        generation.active_connection_id = connection.connection_id
        generation.connections.add(connection.connection_id)

        self.counters["opens"] += 1
        self._log(
            "stream_opened",
            stream_id=stream_id,
            generation_id=generation_id,
            connection_id=connection.connection_id,
            token=token,
            kind=kind.value,
            pod=request.pod,
            container=request.container,
            external_exec_id=backend.external_id,
            process_id=backend.process_id,
            generation_epoch=generation.epoch,
        )
        return OpenAck(
            stream_id=stream_id,
            generation_id=generation_id,
            connection_id=connection.connection_id,
            resume_token=token,
            recovery_mode=RecoveryMode.NEW_STREAM.value,
            generation_epoch=generation.epoch,
            service_epoch=self.epoch,
            output_offset=0,
            window=None,
            exit=None,
        )

    def _authorize(
        self,
        connection_id: str,
        stream_id: str,
        generation_id: str,
        operation: str,
    ) -> Tuple[StreamRecord, StreamGeneration, ClientConnection]:
        connection = self.connections.get(connection_id)
        if connection is None:
            self._deny(
                "unknown_connection",
                operation=operation,
                connection_id=connection_id,
            )
            raise UnknownConnectionError("unknown connection")
        if connection.state != ConnectionState.ACTIVE:
            self._deny(
                "stale_connection",
                operation=operation,
                connection_id=connection_id,
                state=connection.state.value,
                stream_id=stream_id,
                generation_id=generation_id,
            )
            raise GenerationFencedError("connection is no longer active")
        if connection.service_epoch != self.epoch:
            self._deny(
                "old_service_epoch",
                operation=operation,
                connection_id=connection_id,
                connection_epoch=connection.service_epoch,
                current_epoch=self.epoch,
            )
            raise GenerationFencedError("connection belongs to an old proxy epoch")
        if connection.stream_id != stream_id or connection.generation_id != generation_id:
            self._deny(
                "generation_binding_mismatch",
                operation=operation,
                connection_id=connection_id,
                connection_stream=connection.stream_id,
                connection_generation=connection.generation_id,
                requested_stream=stream_id,
                requested_generation=generation_id,
            )
            raise GenerationFencedError("connection is bound to another generation")
        stream = self.streams.get(stream_id)
        if stream is None:
            self._deny("unknown_stream", operation=operation, stream_id=stream_id)
            raise StreamNotFoundError("unknown stream")
        generation = stream.generations.get(generation_id)
        if generation is None or stream.current_generation_id != generation_id:
            self._deny(
                "not_current_generation",
                operation=operation,
                stream_id=stream_id,
                generation_id=generation_id,
                current_generation=stream.current_generation_id,
            )
            raise GenerationFencedError("generation is not the active generation")
        if generation.state in (GenerationState.RETIRED, GenerationState.CLOSED):
            self._deny(
                "generation_closed",
                operation=operation,
                stream_id=stream_id,
                generation_id=generation_id,
                state=generation.state.value,
            )
            raise GenerationFencedError("generation is retired or closed")
        if generation.active_connection_id != connection_id:
            self._deny(
                "not_active_connection",
                operation=operation,
                stream_id=stream_id,
                generation_id=generation_id,
                connection_id=connection_id,
                active_connection=generation.active_connection_id,
            )
            raise GenerationFencedError("connection is not the generation owner")
        return stream, generation, connection

    def _deliver_chunk(self, connection: ClientConnection, chunk: Any) -> None:
        assert connection.reassembler is not None
        contiguous = connection.reassembler.feed(chunk.start, chunk.data)
        connection.chunks_received += 1
        connection.bytes_received += len(chunk.data)
        if connection.record_transcript and contiguous:
            if len(connection.transcript) + len(contiguous) > self.limits.max_transcript_bytes:
                raise BufferLimitError("client transcript cap exceeded")
            connection.transcript.extend(contiguous)

    def client_input(
        self,
        connection_id: str,
        stream_id: str,
        generation_id: str,
        seq: int,
        data: bytes,
    ) -> Dict[str, Any]:
        with self._lock:
            _, generation, connection = self._authorize(
                connection_id, stream_id, generation_id, "input"
            )
            if generation.state != GenerationState.ACTIVE:
                raise GenerationFencedError("generation is not accepting input")
            if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
                raise ValueError("input seq must be a non-negative integer")
            data = bytes(data)
            if len(data) > self.limits.max_input_bytes_per_generation:
                raise BufferLimitError("input message exceeds per-generation cap")
            duplicate = generation.input_ledger.accept(seq, data)
            generation.input_ledger.pump(generation.backend.write)
            connection.input_messages += 1
            self.counters["input_messages"] += 1
            return {
                "accepted_seq": seq,
                "duplicate": duplicate,
                "written_bytes": generation.input_ledger.written_bytes,
                "pending_bytes": generation.input_ledger.pending_bytes(),
            }

    def client_resize(
        self,
        connection_id: str,
        stream_id: str,
        generation_id: str,
        rows: int,
        cols: int,
        x_pixels: int = 0,
        y_pixels: int = 0,
    ) -> Dict[str, Any]:
        with self._lock:
            _, generation, connection = self._authorize(
                connection_id, stream_id, generation_id, "resize"
            )
            if generation.kind == StreamKind.PORT_FORWARD:
                raise UnsupportedControlError("port-forward has no terminal window")
            if generation.state != GenerationState.ACTIVE:
                raise GenerationFencedError("generation is not accepting resize")
            window = WindowSize(rows, cols, x_pixels, y_pixels)
            window.validate()
            event = WindowEvent(
                seq=generation.next_window_seq,
                rows=rows,
                cols=cols,
                x_pixels=x_pixels,
                y_pixels=y_pixels,
                timestamp=self.clock(),
            )
            generation.next_window_seq += 1
            generation.window_ring.append(event)
            generation.backend.resize(window)
            connection.resize_messages += 1
            self.counters["resize_messages"] += 1
            return event.as_dict()

    def client_close(
        self, connection_id: str, stream_id: str, generation_id: str
    ) -> Dict[str, Any]:
        with self._lock:
            _, generation, connection = self._authorize(
                connection_id, stream_id, generation_id, "close"
            )
            if generation.close_requested:
                return {
                    "closed": True,
                    "duplicate": True,
                    "generation_id": generation_id,
                    "exit": generation.exit_notice.as_dict()
                    if generation.exit_notice
                    else None,
                }
            generation.close_requested = True
            if isinstance(generation.backend, VirtualProcess):
                code = generation.backend.terminate(137)
                if code is not None and generation.exit_notice is None:
                    self._publish_exit_locked(
                        stream_id, generation_id, code, source="client-close"
                    )
                if generation.exit_notice is None:
                    generation.state = GenerationState.CLOSED
            else:
                generation.backend.close()
                generation.state = GenerationState.CLOSED
            generation.closed_at = self.clock()
            connection.state = ConnectionState.CLOSED
            generation.active_connection_id = None
            connection.close_messages += 1
            self.counters["close_messages"] += 1
            self._log(
                "stream_closed",
                stream_id=stream_id,
                generation_id=generation_id,
                connection_id=connection_id,
            )
            return {
                "closed": True,
                "duplicate": False,
                "generation_id": generation_id,
                "exit": generation.exit_notice.as_dict()
                if generation.exit_notice
                else None,
            }

    def publish_output(
        self, stream_id: str, generation_id: str, data: bytes
    ) -> Dict[str, Any]:
        with self._lock:
            stream = self.streams.get(stream_id)
            generation = stream.generations.get(generation_id) if stream else None
            if stream is None or generation is None:
                self._deny("output_unknown_generation", stream_id=stream_id, generation_id=generation_id)
                raise GenerationFencedError("output generation does not exist")
            if stream.current_generation_id != generation_id:
                self._deny(
                    "stale_output_generation",
                    stream_id=stream_id,
                    generation_id=generation_id,
                    current_generation=stream.current_generation_id,
                )
                raise GenerationFencedError("output belongs to a retired generation")
            if generation.state in (GenerationState.RETIRED, GenerationState.CLOSED):
                raise GenerationFencedError("generation is not producing output")
            chunk = generation.output_queue.push(
                generation.next_output_seq, generation.output_offset, data
            )
            generation.next_output_seq += 1
            generation.output_offset = chunk.end
            connection = self.connections.get(generation.active_connection_id or "")
            if connection is not None and connection.state == ConnectionState.ACTIVE:
                self._deliver_chunk(connection, chunk)
            self.counters["output_chunks"] += 1
            self.counters["output_bytes"] += len(chunk.data)
            return {
                "seq": chunk.seq,
                "start": chunk.start,
                "end": chunk.end,
                "bytes": len(chunk.data),
            }

    def ack_output(
        self,
        connection_id: str,
        stream_id: str,
        generation_id: str,
        ack_offset: int,
    ) -> int:
        with self._lock:
            _, generation, connection = self._authorize(
                connection_id, stream_id, generation_id, "ack-output"
            )
            if not isinstance(ack_offset, int) or ack_offset < 0:
                raise ValueError("ack_offset must be a non-negative integer")
            removed = generation.output_queue.ack_through(ack_offset)
            connection.last_ack_offset = max(connection.last_ack_offset, ack_offset)
            return removed

    def _publish_exit_locked(
        self,
        stream_id: str,
        generation_id: str,
        code: int,
        source: str = "runtime",
        signal: Optional[int] = None,
    ) -> Tuple[ExitNotice, bool]:
        if not isinstance(code, int) or isinstance(code, bool):
            raise ValueError("exit code must be an integer")
        stream = self.streams.get(stream_id)
        generation = stream.generations.get(generation_id) if stream else None
        if stream is None or generation is None:
            self._deny("exit_unknown_generation", stream_id=stream_id, generation_id=generation_id)
            raise GenerationFencedError("exit generation does not exist")
        if stream.current_generation_id != generation_id or generation.state == GenerationState.RETIRED:
            self._deny(
                "stale_exit_generation",
                stream_id=stream_id,
                generation_id=generation_id,
                code=code,
                current_generation=stream.current_generation_id,
            )
            raise GenerationFencedError("exit report belongs to a retired generation")
        if generation.exit_notice is not None:
            return generation.exit_notice, False
        self._exit_seq += 1
        notice = ExitNotice(
            notice_id=self._new_id("exit"),
            stream_id=stream_id,
            generation_id=generation_id,
            process_id=generation.backend.process_id,
            code=code,
            seq=self._exit_seq,
            timestamp=self.clock(),
            source=source,
            signal=signal,
        )
        generation.exit_notice = notice
        generation.state = GenerationState.EXITED
        self.exit_log.append(notice)
        connection = self.connections.get(generation.active_connection_id or "")
        if connection is not None and connection.state == ConnectionState.ACTIVE:
            connection.exit_codes.append(code)
            connection.exit_notices.append(notice)
        self.counters["exit_publications"] += 1
        self._log(
            "exit_published",
            stream_id=stream_id,
            generation_id=generation_id,
            process_id=notice.process_id,
            code=code,
            source=source,
            notice_id=notice.notice_id,
        )
        return notice, True

    def publish_exit(
        self,
        stream_id: str,
        generation_id: str,
        code: int,
        source: str = "runtime",
        signal: Optional[int] = None,
    ) -> Tuple[ExitNotice, bool]:
        with self._lock:
            return self._publish_exit_locked(stream_id, generation_id, code, source, signal)

    def report_client_exit(
        self,
        connection_id: str,
        stream_id: str,
        generation_id: str,
        code: int,
        source: str = "client-report",
    ) -> Tuple[ExitNotice, bool]:
        with self._lock:
            self._authorize(connection_id, stream_id, generation_id, "report-exit")
            return self._publish_exit_locked(stream_id, generation_id, code, source)

    def get_generation(self, stream_id: str, generation_id: str) -> StreamGeneration:
        with self._lock:
            stream = self.streams[stream_id]
            return stream.generations[generation_id]

    def connection(self, connection_id: str) -> ClientConnection:
        with self._lock:
            return self.connections[connection_id]

    def memory_snapshot(self) -> Dict[str, Any]:
        with self._lock:
            output = {"payload_bytes": 0, "chunks": 0}
            input_stats = {"accepted_bytes": 0, "pending_bytes": 0, "pending_frames": 0}
            window_events = 0
            window_payload = 0
            transcript_bytes = 0
            generations = 0
            for stream in self.streams.values():
                for generation in stream.generations.values():
                    generations += 1
                    queue_snapshot = generation.output_queue.snapshot()
                    output["payload_bytes"] += queue_snapshot["payload_bytes"]
                    output["chunks"] += queue_snapshot["chunks"]
                    ledger = generation.input_ledger.snapshot()
                    input_stats["accepted_bytes"] += ledger["accepted_bytes"]
                    input_stats["pending_bytes"] += ledger["pending_bytes"]
                    input_stats["pending_frames"] += ledger["pending_frames"]
                    window_snapshot = generation.window_ring.snapshot()
                    window_events += window_snapshot["events"]
                    window_payload += window_snapshot["payload_bytes"]
            for connection in self.connections.values():
                transcript_bytes += len(connection.transcript)
            return {
                "streams": len(self.streams),
                "generations": generations,
                "connections": len(self.connections),
                "output_queue": output,
                "input_ledger": input_stats,
                "window_events": {
                    "events": window_events,
                    "payload_bytes": window_payload,
                    "default_max_per_generation": self.limits.max_window_events,
                },
                "client_transcript_bytes": transcript_bytes,
                "exit_notices": len(self.exit_log),
                "exit_notice_limit": self.limits.max_exit_notices,
                "denial_records": len(self.denials),
                "accountant": self.accountant.snapshot(),
                "limits": {
                    "max_streams": self.limits.max_streams,
                    "max_output_bytes_per_generation": self.limits.max_output_bytes_per_generation,
                    "max_input_bytes_per_generation": self.limits.max_input_bytes_per_generation,
                    "max_window_events": self.limits.max_window_events,
                    "max_exit_notices": self.limits.max_exit_notices,
                    "max_connections_total": self.limits.max_connections_total,
                    "max_tracked_payload_bytes": self.limits.max_tracked_payload_bytes,
                },
            }

    def denial_records(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self.denials)

    def trace_records(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self.trace)
