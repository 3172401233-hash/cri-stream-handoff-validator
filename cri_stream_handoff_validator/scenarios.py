"""Deterministic acceptance scenarios for the CRI stream handoff incident."""

import threading
import time
from typing import Any, Callable, Dict, List, Optional

from .engine import HandoffStreamService, OpenRequest
from .legacy import LegacyStreamRouter
from .limits import BufferLimitError, GenerationFencedError, MemoryLimits
from .protocol import (
    ConnectionState,
    GenerationState,
    RecoveryMode,
    StreamKind,
    WindowSize,
)


def check(name: str, ok: bool, **details: Any) -> Dict[str, Any]:
    return {"name": name, "ok": bool(ok), "details": details}


def error_name(callback: Callable[[], Any]) -> Optional[str]:
    try:
        callback()
    except Exception as exc:  # noqa: BLE001 - record concrete fence type
        return type(exc).__name__
    return None


def standard_request(kind: StreamKind, stream_id: str = "stream-cri-80095") -> OpenRequest:
    return OpenRequest(
        kind=kind,
        pod="pod-a",
        container="container-a",
        stream_id=stream_id,
        exec_id="exec-reuse-80095",
        command=["/bin/sh"],
        port=9100 if kind == StreamKind.PORT_FORWARD else None,
    )


def run_legacy_incident(kind: Any = StreamKind.EXEC) -> Dict[str, Any]:
    kind = StreamKind.parse(kind)
    router = LegacyStreamRouter()
    stream_id = "stream-reuse-80095"
    external_id = (
        "forward-reuse-80095"
        if kind == StreamKind.PORT_FORWARD
        else "exec-reuse-80095"
    )
    old_conn = "legacy-old-client"
    first = router.open(stream_id, external_id, old_conn, kind)
    old_process = first.process

    old_parts = [b"OLD-" + kind.value.encode("ascii") + b"-", b"OUTPUT\n"]
    old_output = b"".join(old_parts)
    for part in old_parts:
        router.publish_output(stream_id, part)
    if kind != StreamKind.PORT_FORWARD:
        router.publish_exit(stream_id, 0, source="original-process")

    router.restart_proxy()
    new_conn = "legacy-new-client"
    second = router.open(stream_id, external_id, new_conn, kind)
    new_process = second.process

    new_parts = [b"NEW-" + kind.value.encode("ascii") + b"-", b"OUTPUT\n"]
    new_output = b"".join(new_parts)
    for part in new_parts:
        router.publish_output(stream_id, part)

    crossed_input = b"OLD_CLIENT_INPUT_AFTER_RESTART"
    router.client_input(old_conn, stream_id, crossed_input)
    crossed_window = None
    if kind != StreamKind.PORT_FORWARD:
        crossed_window = WindowSize(24, 80)
        router.client_resize(old_conn, stream_id, 24, 80)
    close_code = router.client_close(old_conn, stream_id)

    old_raw = bytes(router.output_transcripts[old_conn])
    new_raw = bytes(router.output_transcripts[new_conn])
    old_exits = [item["code"] for item in router.exit_delivery if item["connection_id"] == old_conn]
    new_exits = [item["code"] for item in router.exit_delivery if item["connection_id"] == new_conn]
    expected_old_exits = [] if kind == StreamKind.PORT_FORWARD else [0, 137]
    expected_new_exits = [] if kind == StreamKind.PORT_FORWARD else [137]

    violations = {
        "mixed_output_to_old_client": old_raw == old_output + new_output,
        "new_client_output_isolated_in_legacy_router": new_raw == new_output,
        "old_input_reaches_new_process": (
            crossed_input in new_process.input_log
            and crossed_input not in old_process.input_log
        ),
        "old_resize_reaches_new_process": (
            crossed_window is None
            or (crossed_window in new_process.windows and crossed_window not in old_process.windows)
        ),
        "old_close_cancels_new_process": new_process.canceled and not old_process.canceled,
        "old_client_gets_two_exits": old_exits == expected_old_exits,
        "new_client_gets_cancel_exit": new_exits == expected_new_exits,
        "close_code_valid": close_code in (0, 137),
    }
    return check(
        "legacy_reproduces_{}".format(kind.value.replace("-", "_")),
        all(violations.values()),
        kind=kind.value,
        violations=violations,
        old_raw_output=old_raw.decode("utf-8", "replace"),
        new_raw_output=new_raw.decode("utf-8", "replace"),
        old_exit_codes=old_exits,
        new_exit_codes=new_exits,
        old_process_pid=old_process.internal_pid,
        new_process_pid=new_process.internal_pid,
        reused_external_id=external_id,
    )


def run_resume_scenario(kind: Any = StreamKind.EXEC) -> Dict[str, Any]:
    kind = StreamKind.parse(kind)
    limits = MemoryLimits()
    service = HandoffStreamService(limits)
    first = service.open_stream(standard_request(kind))
    old_conn = first.connection_id
    sid = first.stream_id
    gid = first.generation_id
    token = first.resume_token

    old_payload = b"OLD-" + kind.value.encode("ascii") + b"-RESUME\n"
    service.publish_output(sid, gid, old_payload)
    service.restart_proxy()
    stale = {
        "input": error_name(lambda: service.client_input(old_conn, sid, gid, 0, b"STALE")),
        "close": error_name(lambda: service.client_close(old_conn, sid, gid)),
    }
    if kind != StreamKind.PORT_FORWARD:
        stale["resize"] = error_name(lambda: service.client_resize(old_conn, sid, gid, 10, 20))
        stale["exit"] = error_name(lambda: service.report_client_exit(old_conn, sid, gid, 137))

    started = time.perf_counter()
    resumed = service.open_stream(
        OpenRequest(kind=kind, pod="pod-a", container="container-a",
                    stream_id=sid, exec_id="exec-reuse-80095", resume_token=token,
                    port=9100 if kind == StreamKind.PORT_FORWARD else None)
    )
    recovery_seconds = time.perf_counter() - started
    new_conn = resumed.connection_id
    generation = service.get_generation(sid, gid)

    service.client_input(new_conn, sid, gid, 0, b"RESUME-INPUT")
    if kind != StreamKind.PORT_FORWARD:
        service.client_resize(new_conn, sid, gid, 30, 100)
    after = b"AFTER-RESUME\n"
    service.publish_output(sid, gid, after)

    exit_info: Dict[str, Any] = {}
    if kind != StreamKind.PORT_FORWARD:
        notice, created = service.publish_exit(sid, gid, 0)
        duplicate, duplicate_created = service.publish_exit(sid, gid, 7)
        exit_info = {
            "code": notice.code,
            "duplicate_code": duplicate.code,
            "created": created,
            "duplicate_created": duplicate_created,
            "client_codes": service.connection(new_conn).exit_codes,
            "notice_count": len(service.exit_log),
        }
    else:
        service.client_close(new_conn, sid, gid)
        exit_info = {"forward_closed": generation.backend.closed}

    checks = {
        "same_generation_restored": resumed.generation_id == gid,
        "new_connection_issued": new_conn != old_conn,
        "resume_mode_explicit": resumed.recovery_mode == RecoveryMode.RESUME.value,
        "old_connection_stale": service.connection(old_conn).state == ConnectionState.STALE,
        "stale_controls_fenced": all(v == GenerationFencedError.__name__ for v in stale.values()),
        "replayed_and_new_output_exact": bytes(service.connection(new_conn).transcript)
        == old_payload + after,
        "old_client_keeps_only_old_output": bytes(service.connection(old_conn).transcript)
        == old_payload,
        "one_generation_record": len(service.streams[sid].generations) == 1,
        "input_reaches_same_backend": b"RESUME-INPUT" in generation.backend.input_log,
        "resize_reaches_same_backend": kind == StreamKind.PORT_FORWARD
        or generation.backend.last_window == WindowSize(30, 100),
        "recovery_under_3_seconds": recovery_seconds < limits.recovery_deadline_seconds,
    }
    if kind != StreamKind.PORT_FORWARD:
        checks.update({
            "one_process_one_exit": exit_info["code"] == 0
            and exit_info["duplicate_code"] == 0 and exit_info["created"]
            and not exit_info["duplicate_created"],
            "resumed_client_one_exit": exit_info["client_codes"] == [0],
            "one_exit_notice": exit_info["notice_count"] == 1,
        })
    else:
        checks["resumed_forward_closed_by_owner"] = exit_info["forward_closed"]

    return check(
        "resume_original_generation_{}".format(kind.value.replace("-", "_")),
        all(checks.values()), checks=checks, stale=stale,
        recovery_seconds=recovery_seconds, exit=exit_info,
        denial_count=len(service.denial_records()),
    )


def run_resume_after_exit_scenario() -> Dict[str, Any]:
    service = HandoffStreamService(MemoryLimits())
    first = service.open_stream(standard_request(StreamKind.EXEC))
    old_conn, sid, gid, token = (
        first.connection_id, first.stream_id, first.generation_id, first.resume_token
    )
    service.publish_output(sid, gid, b"FINAL-OUTPUT\n")
    notice, _ = service.publish_exit(sid, gid, 0)
    service.restart_proxy()
    stale_close = error_name(lambda: service.client_close(old_conn, sid, gid))
    resumed = service.open_stream(OpenRequest(
        kind=StreamKind.EXEC, pod="pod-a", container="container-a",
        stream_id=sid, exec_id="exec-reuse-80095", resume_token=token,
    ))
    new_conn = resumed.connection_id
    duplicate_report = error_name(
        lambda: service.report_client_exit(new_conn, sid, gid, 137)
    )
    stale_exit = error_name(lambda: service.report_client_exit(old_conn, sid, gid, 137))
    conn = service.connection(new_conn)
    checks = {
        "same_exit_notice_replayed": resumed.exit is not None
        and resumed.exit["notice_id"] == notice.notice_id and resumed.exit["code"] == 0,
        "reconnect_client_sees_one_code": conn.exit_codes == [0],
        "service_has_one_notice": len(service.exit_log) == 1,
        "stale_close_fenced": stale_close == GenerationFencedError.__name__,
        "duplicate_report_idempotent": duplicate_report is None,
        "old_exit_report_fenced": stale_exit == GenerationFencedError.__name__,
        "output_replayed_exact": bytes(conn.transcript) == b"FINAL-OUTPUT\n",
    }
    return check("resume_after_exit_replays_single_result", all(checks.values()), checks=checks)


def run_new_generation_scenario(kind: Any = StreamKind.EXEC) -> Dict[str, Any]:
    kind = StreamKind.parse(kind)
    service = HandoffStreamService(MemoryLimits())
    first = service.open_stream(standard_request(kind))
    old_conn = first.connection_id
    sid = first.stream_id
    old_gid = first.generation_id
    old_payload = b"OLD-" + kind.value.encode("ascii") + b"-STREAM\n"
    service.publish_output(sid, old_gid, old_payload)
    old_exit = None
    if kind != StreamKind.PORT_FORWARD:
        old_exit, _ = service.publish_exit(sid, old_gid, 0)
    service.restart_proxy()

    pre_stale = {
        "input": error_name(lambda: service.client_input(old_conn, sid, old_gid, 0, b"X")),
        "close": error_name(lambda: service.client_close(old_conn, sid, old_gid)),
    }
    second = service.open_stream(standard_request(kind))
    new_conn = second.connection_id
    new_gid = second.generation_id
    old_gen = service.get_generation(sid, old_gid)
    new_gen = service.get_generation(sid, new_gid)
    new_client_empty_at_open = len(service.connection(new_conn).transcript) == 0

    new_payload = b"NEW-" + kind.value.encode("ascii") + b"-STREAM\n"
    service.publish_output(sid, new_gid, new_payload)
    post_stale = {
        "input": error_name(lambda: service.client_input(old_conn, sid, old_gid, 1, b"OLD_AFTER_NEW")),
        "close": error_name(lambda: service.client_close(old_conn, sid, old_gid)),
        "resize": None,
        "exit": None,
    }
    if kind != StreamKind.PORT_FORWARD:
        post_stale["resize"] = error_name(
            lambda: service.client_resize(old_conn, sid, old_gid, 99, 99)
        )
        post_stale["exit"] = error_name(lambda: service.publish_exit(sid, old_gid, 137))

    service.client_input(new_conn, sid, new_gid, 0, b"NEW-INPUT")
    if kind != StreamKind.PORT_FORWARD:
        service.client_resize(new_conn, sid, new_gid, 40, 120)
        notice, created = service.publish_exit(sid, new_gid, 7)
        duplicate, duplicate_created = service.publish_exit(sid, new_gid, 99)
    else:
        service.client_close(new_conn, sid, new_gid)
        notice = duplicate = None
        created = duplicate_created = None

    old_client = service.connection(old_conn)
    new_client = service.connection(new_conn)
    checks = {
        "new_generation_id": new_gid != old_gid,
        "new_mode": second.recovery_mode == RecoveryMode.NEW_STREAM.value,
        "same_logical_stream": second.stream_id == sid,
        "old_retired": old_gen.state == GenerationState.RETIRED,
        "old_connection_stale": old_client.state == ConnectionState.STALE,
        "process_ids_differ": old_gen.backend.process_id != new_gen.backend.process_id,
        "external_id_reused_but_not_key": old_gen.backend.external_id == new_gen.backend.external_id,
        "new_client_empty_start": new_client_empty_at_open,
        "new_output_isolated": bytes(new_client.transcript) == new_payload,
        "old_output_isolated": bytes(old_client.transcript) == old_payload,
        "pre_stale_fenced": all(v == GenerationFencedError.__name__ for v in pre_stale.values()),
        "post_stale_fenced": all(
            v == GenerationFencedError.__name__ for v in post_stale.values() if v is not None
        ),
        "stale_input_blocked": b"OLD_AFTER_NEW" not in new_gen.backend.input_log,
        "new_input_accepted": b"NEW-INPUT" in new_gen.backend.input_log,
        "stale_resize_blocked": kind == StreamKind.PORT_FORWARD
        or new_gen.backend.last_window == WindowSize(40, 120),
        "stale_close_blocked": not getattr(new_gen.backend, "canceled", False),
    }
    if kind != StreamKind.PORT_FORWARD:
        checks.update({
            "new_process_single_exit": notice.code == 7 and duplicate.code == 7
            and created and not duplicate_created,
            "new_client_one_exit": new_client.exit_codes == [7],
            "old_client_keeps_original_exit": old_client.exit_codes == [0],
            "old_exit_unchanged": old_exit is not None and old_exit.code == 0,
            "distinct_process_exit_notices": len(service.exit_log) == 2
            and {item.process_id for item in service.exit_log}
            == {old_gen.backend.process_id, new_gen.backend.process_id},
        })
    else:
        checks["new_forward_closed"] = new_gen.backend.closed

    return check(
        "new_isolated_stream_{}".format(kind.value.replace("-", "_")),
        all(checks.values()), checks=checks,
        stale={**pre_stale, **post_stale}, denial_count=len(service.denial_records()),
    )


def run_pod_isolation_scenario(stream_count: int = 6, rounds: int = 30) -> Dict[str, Any]:
    healthy = HandoffStreamService(MemoryLimits())
    streams = []
    for index in range(stream_count):
        ack = healthy.open_stream(OpenRequest(
            kind=StreamKind.EXEC, pod="healthy-pod-{}".format(index % 3),
            container="main", stream_id="healthy-stream-{}".format(index),
            exec_id="healthy-exec-{}".format(index),
        ))
        streams.append((index, ack))

    errors: List[str] = []
    ready = threading.Event()

    def worker(worker_index: int, owned: List[Any]) -> None:
        try:
            ready.wait(timeout=2.0)
            for index, ack in owned:
                expected = bytearray()
                for round_index in range(rounds):
                    payload = ("good-{}-{}-".format(index, round_index).encode("ascii")
                               + bytes([65 + round_index % 26]) * 64)[:96]
                    healthy.client_input(ack.connection_id, ack.stream_id,
                                         ack.generation_id, round_index, payload)
                    healthy.publish_output(ack.stream_id, ack.generation_id, payload)
                    expected.extend(payload)
                actual = bytes(healthy.connection(ack.connection_id).transcript)
                if actual != bytes(expected):
                    errors.append("stream {} transcript length {} expected {}".format(
                        index, len(actual), len(expected)))
        except Exception as exc:  # noqa: BLE001
            errors.append("worker {}: {!r}".format(worker_index, exc))

    workers = []
    for worker_index in range(3):
        owned = [item for position, item in enumerate(streams) if position % 3 == worker_index]
        thread = threading.Thread(target=worker, args=(worker_index, owned), daemon=True)
        workers.append(thread)

    started = time.perf_counter()
    for thread in workers:
        thread.start()
    ready.set()
    incident_resume = run_resume_scenario(StreamKind.EXEC)
    incident_new = run_new_generation_scenario(StreamKind.EXEC)
    for thread in workers:
        thread.join(timeout=10.0)
        if thread.is_alive():
            errors.append("healthy worker timeout")
    elapsed = time.perf_counter() - started
    messages = stream_count * rounds
    checks = {
        "workers_finished": all(not thread.is_alive() for thread in workers),
        "transcripts_exact": not errors,
        "no_healthy_denials": len(healthy.denial_records()) == 0,
        "healthy_generations_active": all(
            generation.state == ConnectionState.ACTIVE
            for stream in healthy.streams.values()
            for generation in stream.generations.values()
        ),
        "incident_resume_passed": incident_resume["ok"],
        "incident_new_passed": incident_new["ok"],
    }
    return check(
        "unaffected_pod_streams_remain_normal", all(checks.values()), checks=checks,
        errors=errors, streams=stream_count, threads=len(workers), messages=messages,
        payload_bytes=messages * 96, elapsed_seconds=elapsed,
        messages_per_second=messages / elapsed if elapsed else 0.0,
        healthy_memory=healthy.memory_snapshot(),
    )


def run_memory_bounds_scenario() -> Dict[str, Any]:
    limits = MemoryLimits(
        max_streams=4, max_generations_per_stream=2,
        max_input_bytes_per_generation=2048,
        max_output_bytes_per_generation=2048, max_output_chunks=8,
        max_input_frames=8, max_window_events=4, max_exit_notices=4,
        max_tracked_payload_bytes=200_000,
    )
    service = HandoffStreamService(limits)
    acks = [
        service.open_stream(OpenRequest(
            kind=StreamKind.EXEC, pod="pod-mem",
            stream_id="mem-stream-{}".format(index), exec_id="mem-exec-{}".format(index),
        ))
        for index in range(4)
    ]
    fifth = error_name(lambda: service.open_stream(
        OpenRequest(kind=StreamKind.EXEC, pod="pod-mem", stream_id="mem-stream-5")))
    first = acks[0]
    generation = service.get_generation(first.stream_id, first.generation_id)
    output_cap = None
    for index in range(9):
        try:
            service.publish_output(first.stream_id, first.generation_id, b"x" * 256)
        except BufferLimitError:
            output_cap = index
            break

    generation.backend.write = lambda data: 0
    service.client_input(first.connection_id, first.stream_id, first.generation_id, 0, b"i" * 2048)
    input_cap = error_name(lambda: service.client_input(
        first.connection_id, first.stream_id, first.generation_id, 1, b"j"))
    for index in range(6):
        service.client_resize(
            first.connection_id,
            first.stream_id,
            first.generation_id,
            10 + index,
            20 + index,
        )
    for ack in acks:
        service.publish_exit(ack.stream_id, ack.generation_id, acks.index(ack))
    snapshot = service.memory_snapshot()
    checks = {
        "stream_cap": fifth == BufferLimitError.__name__,
        "output_cap": output_cap is not None
        and generation.output_queue.payload_bytes <= 2048
        and len(generation.output_queue) <= 8,
        "input_cap": input_cap == BufferLimitError.__name__,
        "window_ring_cap": len(generation.window_ring.list()) == 4
        and generation.window_ring.evicted == 2,
        "exit_ring_cap": len(service.exit_log) == 4,
        "global_budget": snapshot["accountant"]["tracked_payload_bytes"]
        <= limits.max_tracked_payload_bytes,
    }
    return check("memory_bounds_are_real", all(checks.values()), checks=checks,
                 output_cap_at=output_cap, snapshot=snapshot)


def run_all_scenarios() -> List[Dict[str, Any]]:
    return [
        run_legacy_incident(StreamKind.EXEC),
        run_legacy_incident(StreamKind.ATTACH),
        run_legacy_incident(StreamKind.PORT_FORWARD),
        run_resume_scenario(StreamKind.EXEC),
        run_resume_scenario(StreamKind.ATTACH),
        run_resume_scenario(StreamKind.PORT_FORWARD),
        run_resume_after_exit_scenario(),
        run_new_generation_scenario(StreamKind.EXEC),
        run_new_generation_scenario(StreamKind.ATTACH),
        run_new_generation_scenario(StreamKind.PORT_FORWARD),
        run_pod_isolation_scenario(),
        run_memory_bounds_scenario(),
    ]
