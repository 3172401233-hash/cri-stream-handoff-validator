"""Known-bad stream router used as a negative control.

This implementation intentionally models the failure described in the task:
stream ids and external exec/forward ids are used as the only registry keys,
a new request overwrites the old session, and stale client connections keep
routing controls to the current process. It is not used by the hardened
service.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

from .protocol import StreamKind, WindowSize


@dataclass
class LegacyProcess:
    external_id: str
    internal_pid: int
    kind: StreamKind
    input_log: List[bytes] = field(default_factory=list)
    windows: List[WindowSize] = field(default_factory=list)
    canceled: bool = False
    exit_code: Optional[int] = None

    def write(self, data: bytes) -> None:
        self.input_log.append(bytes(data))

    def resize(self, window: WindowSize) -> None:
        window.validate()
        self.windows.append(window)

    def cancel(self, code: int = 137) -> int:
        self.canceled = True
        self.exit_code = code
        return code


@dataclass
class LegacySession:
    stream_id: str
    external_id: str
    kind: StreamKind
    process: LegacyProcess
    output_parts: List[bytes] = field(default_factory=list)
    exit_codes: List[int] = field(default_factory=list)
    closed: bool = False


class LegacyStreamRouter:
    """A router with no generation fence and no connection epoch."""

    def __init__(self):
        self.sessions: Dict[str, LegacySession] = {}
        self.processes: Dict[str, LegacyProcess] = {}
        self.subscribers: Dict[str, Set[str]] = {}
        self.transcripts: Dict[str, bytearray] = {}
        self.output_transcripts: Dict[str, bytearray] = {}
        self.exit_delivery: List[Dict[str, object]] = []
        self.restarts = 0
        self._pid = 20000

    def restart_proxy(self) -> None:
        # The buggy deployment restarts the proxy but keeps the reused id map
        # and does not invalidate old clients or connection bindings.
        self.restarts += 1

    def _transcript(self, connection_id: str) -> bytearray:
        if connection_id not in self.transcripts:
            self.transcripts[connection_id] = bytearray()
        return self.transcripts[connection_id]

    def _output_transcript(self, connection_id: str) -> bytearray:
        if connection_id not in self.output_transcripts:
            self.output_transcripts[connection_id] = bytearray()
        return self.output_transcripts[connection_id]

    def open(
        self,
        stream_id: str,
        external_id: str,
        connection_id: str,
        kind: StreamKind = StreamKind.EXEC,
    ) -> LegacySession:
        kind = StreamKind.parse(kind)
        self._pid += 1
        process = LegacyProcess(
            external_id=external_id,
            internal_pid=self._pid,
            kind=kind,
        )
        self.processes[external_id] = process
        session = LegacySession(
            stream_id=stream_id,
            external_id=external_id,
            kind=kind,
            process=process,
        )
        # Deliberate root cause: same stream id overwrites the old session.
        self.sessions[stream_id] = session
        self.subscribers.setdefault(stream_id, set()).add(connection_id)
        self._transcript(connection_id)
        return session

    def _session(self, stream_id: str) -> LegacySession:
        if stream_id not in self.sessions:
            raise KeyError("unknown legacy stream {}".format(stream_id))
        return self.sessions[stream_id]

    def publish_output(self, stream_id: str, data: bytes) -> None:
        session = self._session(stream_id)
        data = bytes(data)
        session.output_parts.append(data)
        for connection_id in self.subscribers.get(stream_id, set()):
            self._transcript(connection_id).extend(data)
            self._output_transcript(connection_id).extend(data)

    def client_input(self, connection_id: str, stream_id: str, data: bytes) -> None:
        # connection_id is ignored for authorization; stream id is the only key.
        session = self._session(stream_id)
        session.process.write(data)

    def client_resize(
        self,
        connection_id: str,
        stream_id: str,
        rows: int,
        cols: int,
    ) -> None:
        session = self._session(stream_id)
        if session.kind != StreamKind.PORT_FORWARD:
            session.process.resize(WindowSize(rows, cols))

    def client_close(self, connection_id: str, stream_id: str) -> int:
        session = self._session(stream_id)
        session.closed = True
        if session.kind == StreamKind.PORT_FORWARD:
            session.process.cancel(0)
            return 0
        code = session.process.cancel(137)
        self.publish_exit(stream_id, code, source="old-client-close")
        return code

    def publish_exit(self, stream_id: str, code: int, source: str = "runtime") -> None:
        session = self._session(stream_id)
        session.exit_codes.append(code)
        for connection_id in self.subscribers.get(stream_id, set()):
            self.exit_delivery.append(
                {
                    "connection_id": connection_id,
                    "stream_id": stream_id,
                    "code": code,
                    "source": source,
                }
            )
            # A real client would receive a control frame; the transcript stores
            # exit codes separately so two conflicting results are explicit.
            transcript = self._transcript(connection_id)
            transcript.extend(b"EXIT:%d\n" % int(code))
