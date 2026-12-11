"""Paired, repeated SLO benchmark for the handoff service."""

import gc
import resource
import statistics
import time
from typing import Any, Dict, List, Optional, Sequence

from .engine import HandoffStreamService, OpenAck, OpenRequest
from .limits import MemoryLimits
from .protocol import StreamKind


PROFILES = {
    "quick": {"streams": 12, "messages": 100, "payload_size": 1024, "trials": 5},
    "acceptance": {"streams": 20, "messages": 200, "payload_size": 1024, "trials": 4},
    "full": {"streams": 32, "messages": 240, "payload_size": 4096, "trials": 3},
}


def percentile(samples: Sequence[float], percent: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * percent
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def latency_stats(samples_ms: Sequence[float]) -> Dict[str, float]:
    if not samples_ms:
        return {"count": 0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0,
                "max_ms": 0.0, "mean_ms": 0.0}
    return {
        "count": len(samples_ms),
        "p50_ms": percentile(samples_ms, 0.50),
        "p95_ms": percentile(samples_ms, 0.95),
        "p99_ms": percentile(samples_ms, 0.99),
        "max_ms": max(samples_ms),
        "mean_ms": sum(samples_ms) / len(samples_ms),
    }


def _payload(stream_index: int, round_index: int, size: int) -> bytes:
    prefix = "s{:03d}r{:05d}:".format(stream_index, round_index).encode("ascii")
    if len(prefix) >= size:
        return prefix[:size]
    pattern = b"CRI-STREAM-HANDOFF-80095-"
    repeats = (size - len(prefix) + len(pattern) - 1) // len(pattern)
    return prefix + (pattern * repeats)[: size - len(prefix)]


def measure_workload(
    service: HandoffStreamService,
    acks: Sequence[OpenAck],
    messages_per_stream: int,
    payload_size: int,
    warmup_per_stream: int = 3,
    collect_samples: bool = False,
) -> Dict[str, Any]:
    for index, ack in enumerate(acks):
        for round_index in range(warmup_per_stream):
            payload = _payload(index, round_index, payload_size)
            service.client_input(
                ack.connection_id, ack.stream_id, ack.generation_id,
                round_index, payload,
            )
            service.publish_output(ack.stream_id, ack.generation_id, payload)
            generation = service.get_generation(ack.stream_id, ack.generation_id)
            service.ack_output(
                ack.connection_id, ack.stream_id, ack.generation_id,
                generation.output_offset,
            )

    wall_samples: List[float] = []
    cpu_samples: List[float] = []
    started = time.perf_counter()
    gc_was_enabled = gc.isenabled()
    gc.collect()
    gc.disable()
    try:
        for round_index in range(messages_per_stream):
            for index, ack in enumerate(acks):
                payload = _payload(index, round_index, payload_size)
                wall_started = time.perf_counter()
                cpu_started = time.process_time()
                service.client_input(
                    ack.connection_id, ack.stream_id, ack.generation_id,
                    warmup_per_stream + round_index, payload,
                )
                service.publish_output(ack.stream_id, ack.generation_id, payload)
                generation = service.get_generation(ack.stream_id, ack.generation_id)
                service.ack_output(
                    ack.connection_id, ack.stream_id, ack.generation_id,
                    generation.output_offset,
                )
                wall_samples.append((time.perf_counter() - wall_started) * 1000.0)
                cpu_samples.append((time.process_time() - cpu_started) * 1000.0)
    finally:
        if gc_was_enabled:
            gc.enable()
    elapsed = time.perf_counter() - started

    stream_count = len(acks)
    payload_bytes = stream_count * messages_per_stream * payload_size
    result = {
        "streams": stream_count,
        "messages_per_stream": messages_per_stream,
        "payload_size_bytes": payload_size,
        "messages": stream_count * messages_per_stream,
        "payload_bytes": payload_bytes,
        "elapsed_seconds": elapsed,
        "payload_throughput_bytes_per_second": payload_bytes / elapsed,
        "payload_throughput_mib_per_second": (payload_bytes / elapsed) / (1024 * 1024),
        "latency": latency_stats(wall_samples),
        "cpu_latency": latency_stats(cpu_samples),
    }
    if collect_samples:
        result["wall_samples_ms"] = wall_samples
        result["cpu_samples_ms"] = cpu_samples
    return result


def open_benchmark_streams(
    service: HandoffStreamService, stream_count: int, phase: str
) -> List[OpenAck]:
    acks = []
    for index in range(stream_count):
        acks.append(
            service.open_stream(OpenRequest(
                kind=StreamKind.EXEC,
                pod="bench-pod-{}".format(index % 4),
                container="bench-container",
                stream_id="bench-{}-stream-{}".format(phase, index),
                exec_id="bench-{}-exec-{}".format(phase, index),
            ))
        )
    return acks


def run_trial(
    phase: str, params: Dict[str, int], trial_index: int, collect_samples: bool = False
) -> Dict[str, Any]:
    limits = MemoryLimits(
        max_streams=max(64, params["streams"] * 2),
        max_input_frames=10_000,
    )
    service = HandoffStreamService(limits, record_transcripts=False)
    phase_name = "{}-{}".format(phase, trial_index)
    initial_acks = open_benchmark_streams(service, params["streams"], phase_name)
    target_acks = initial_acks
    recovery_seconds = 0.0

    if phase == "recovery":
        recovery_started = time.perf_counter()
        service.restart_proxy()
        target_acks = []
        for index, ack in enumerate(initial_acks):
            target_acks.append(
                service.open_stream(OpenRequest(
                    kind=StreamKind.EXEC,
                    pod="bench-pod-{}".format(index % 4),
                    container="bench-container",
                    stream_id=ack.stream_id,
                    exec_id="bench-recovery-exec",
                    resume_token=ack.resume_token,
                ))
            )
        recovery_seconds = time.perf_counter() - recovery_started

    workload = measure_workload(
        service,
        target_acks,
        params["messages"],
        params["payload_size"],
        collect_samples=collect_samples,
    )
    workload["phase"] = phase
    workload["trial"] = trial_index
    workload["recovery_seconds"] = recovery_seconds
    workload["memory_after_trial"] = service.memory_snapshot()
    return workload


def _aggregate_phase(trials: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    wall_samples: List[float] = []
    cpu_samples: List[float] = []
    payload_bytes = 0
    elapsed = 0.0
    recovery_seconds = []
    for trial in trials:
        wall_samples.extend(trial.get("wall_samples_ms", []))
        cpu_samples.extend(trial.get("cpu_samples_ms", []))
        payload_bytes += trial["payload_bytes"]
        elapsed += trial["elapsed_seconds"]
        if trial.get("recovery_seconds"):
            recovery_seconds.append(trial["recovery_seconds"])
    return {
        "trials": len(trials),
        "messages": sum(trial["messages"] for trial in trials),
        "payload_bytes": payload_bytes,
        "elapsed_seconds": elapsed,
        "payload_throughput_bytes_per_second": payload_bytes / elapsed if elapsed else 0.0,
        "payload_throughput_mib_per_second": (
            (payload_bytes / elapsed) / (1024 * 1024) if elapsed else 0.0
        ),
        "latency": latency_stats(wall_samples) if wall_samples else None,
        "cpu_latency": latency_stats(cpu_samples) if cpu_samples else None,
        "recovery_seconds": max(recovery_seconds) if recovery_seconds else 0.0,
        "trial_summaries": [
            {
                "trial": trial["trial"],
                "throughput_mib_per_second": trial["payload_throughput_mib_per_second"],
                "wall_p99_ms": trial["latency"]["p99_ms"],
                "cpu_p99_ms": trial["cpu_latency"]["p99_ms"],
                "recovery_seconds": trial.get("recovery_seconds", 0.0),
            }
            for trial in trials
        ],
    }


def run_benchmark(profile: str = "acceptance") -> Dict[str, Any]:
    if profile not in PROFILES:
        raise ValueError("unknown benchmark profile: {}".format(profile))
    config = PROFILES[profile]
    params = {key: int(value) for key, value in config.items() if key != "trials"}
    trial_count = int(config["trials"])
    limits = MemoryLimits()

    baseline_trials: List[Dict[str, Any]] = []
    recovery_trials: List[Dict[str, Any]] = []
    paired_ratios: List[Dict[str, float]] = []

    for trial_index in range(trial_count):
        if trial_index % 2 == 0:
            baseline = run_trial("baseline", params, trial_index, collect_samples=True)
            recovery = run_trial("recovery", params, trial_index, collect_samples=True)
        else:
            recovery = run_trial("recovery", params, trial_index, collect_samples=True)
            baseline = run_trial("baseline", params, trial_index, collect_samples=True)
        baseline_trials.append(baseline)
        recovery_trials.append(recovery)
        baseline_p99 = baseline["latency"]["p99_ms"]
        recovery_p99 = recovery["latency"]["p99_ms"]
        paired_ratios.append({
            "trial": float(trial_index),
            "throughput_ratio": (
                recovery["payload_throughput_bytes_per_second"]
                / baseline["payload_throughput_bytes_per_second"]
                if baseline["payload_throughput_bytes_per_second"] > 0 else 0.0
            ),
            "wall_p99_ratio": recovery_p99 / baseline_p99 if baseline_p99 > 0 else float("inf"),
            "cpu_p99_ratio": (
                recovery["cpu_latency"]["p99_ms"] / baseline["cpu_latency"]["p99_ms"]
                if baseline["cpu_latency"]["p99_ms"] > 0 else float("inf")
            ),
        })

    baseline = _aggregate_phase(baseline_trials)
    recovery = _aggregate_phase(recovery_trials)
    throughput_ratios = [item["throughput_ratio"] for item in paired_ratios]
    wall_p99_ratios = [item["wall_p99_ratio"] for item in paired_ratios]
    cpu_p99_ratios = [item["cpu_p99_ratio"] for item in paired_ratios]
    median_throughput_ratio = statistics.median(throughput_ratios)
    median_wall_p99_ratio = statistics.median(wall_p99_ratios)
    median_cpu_p99_ratio = statistics.median(cpu_p99_ratios)
    pooled_wall_p99_ratio = (
        recovery["latency"]["p99_ms"] / baseline["latency"]["p99_ms"]
        if baseline["latency"] and baseline["latency"]["p99_ms"] > 0 else float("inf")
    )
    pooled_cpu_p99_ratio = (
        recovery["cpu_latency"]["p99_ms"] / baseline["cpu_latency"]["p99_ms"]
        if baseline["cpu_latency"] and baseline["cpu_latency"]["p99_ms"] > 0 else float("inf")
    )

    checks = {
        "recovery_within_3_seconds": recovery["recovery_seconds"]
        < limits.recovery_deadline_seconds,
        "median_throughput_at_least_75_percent": median_throughput_ratio
        >= limits.throughput_min_ratio,
        "median_wall_p99_increase_at_most_15_percent": median_wall_p99_ratio
        <= limits.p99_max_ratio,
        "median_cpu_p99_increase_at_most_15_percent": median_cpu_p99_ratio
        <= limits.p99_max_ratio,
        "paired_trials_complete": len(paired_ratios) == trial_count,
        "latency_samples_present": bool(
            baseline["latency"] and recovery["latency"]
            and baseline["latency"]["count"] > 0
        ),
    }
    return {
        "ok": all(checks.values()),
        "profile": profile,
        "parameters": params,
        "trial_count": trial_count,
        "thresholds": {
            "recovery_deadline_seconds": limits.recovery_deadline_seconds,
            "throughput_min_ratio": limits.throughput_min_ratio,
            "p99_max_ratio": limits.p99_max_ratio,
        },
        "checks": checks,
        "recovery_seconds": recovery["recovery_seconds"],
        "throughput_ratio_recovered_vs_baseline": median_throughput_ratio,
        "p99_ratio_recovered_vs_baseline": median_wall_p99_ratio,
        "median_cpu_p99_ratio": median_cpu_p99_ratio,
        "pooled_wall_p99_ratio": pooled_wall_p99_ratio,
        "pooled_cpu_p99_ratio": pooled_cpu_p99_ratio,
        "paired_ratios": paired_ratios,
        "baseline": baseline,
        "recovered": recovery,
        "process_max_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "method": (
            "Interleaved paired trials. The gated ratios are medians across "
            "paired trials; pooled wall and CPU tail ratios are also reported. "
            "Each message times input fencing, bounded output publication, and "
            "ACK. This is a deterministic laboratory path, not a real CRI node."
        ),
    }


def run_slo_check(profile: str = "quick") -> Dict[str, Any]:
    result = run_benchmark(profile)
    return {
        "name": "performance_slo_baseline_vs_recovery",
        "ok": result["ok"],
        "details": {
            "profile": result["profile"],
            "trial_count": result["trial_count"],
            "recovery_seconds": result["recovery_seconds"],
            "throughput_ratio": result["throughput_ratio_recovered_vs_baseline"],
            "p99_ratio": result["p99_ratio_recovered_vs_baseline"],
            "median_cpu_p99_ratio": result["median_cpu_p99_ratio"],
            "pooled_wall_p99_ratio": result["pooled_wall_p99_ratio"],
            "baseline_p99_ms": result["baseline"]["latency"]["p99_ms"],
            "recovered_p99_ms": result["recovered"]["latency"]["p99_ms"],
            "baseline_mib_per_second": result["baseline"][
                "payload_throughput_mib_per_second"
            ],
            "recovered_mib_per_second": result["recovered"][
                "payload_throughput_mib_per_second"
            ],
            "checks": result["checks"],
        },
    }
