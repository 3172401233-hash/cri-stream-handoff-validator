"""Run all deterministic checks and produce a JSON acceptance report."""

import platform
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from .benchmark import run_benchmark, run_slo_check
from .protocol import FRAME_HEADER, FRAME_MAGIC, FrameDecoder, encode_frame
from .scenarios import check, error_name, run_all_scenarios


def run_protocol_check() -> Dict[str, Any]:
    message = {
        "type": "input",
        "stream_id": "stream-80095",
        "generation_id": "gen-80095",
        "seq": 17,
        "payload_b64": "Q1JJIHN0cmVhbSBoYW5kb2Zm",
    }
    frame = encode_frame(message)
    decoder = FrameDecoder(max_frame_bytes=4096)
    first_half = frame[: len(frame) // 2]
    second_half = frame[len(frame) // 2 :]
    assert list(decoder.feed(first_half)) == []
    decoded = list(decoder.feed(second_half))

    oversized = FRAME_HEADER.pack(FRAME_MAGIC, 1024) + b"x" * 32
    oversized_error = error_name(lambda: list(FrameDecoder(16).feed(oversized)))
    invalid_magic = FRAME_HEADER.pack(b"NOPE", 0)
    invalid_magic_error = error_name(lambda: list(FrameDecoder().feed(invalid_magic)))

    ok = (
        decoded == [message]
        and decoder.frames_decoded == 1
        and decoder.buffered_bytes() == 0
        and oversized_error == "BufferLimitError"
        and invalid_magic_error == "BufferLimitError"
    )
    return check(
        "length_prefixed_frame_codec_and_caps",
        ok,
        frame_bytes=len(frame),
        decoded=decoded,
        oversized_error=oversized_error,
        invalid_magic_error=invalid_magic_error,
    )


def run_acceptance(profile: str = "acceptance", include_benchmark: bool = True) -> Dict[str, Any]:
    if profile not in {"quick", "acceptance", "full"}:
        raise ValueError("profile must be quick, acceptance, or full")
    started = time.perf_counter()
    checks: List[Dict[str, Any]] = list(run_all_scenarios())
    checks.append(run_protocol_check())

    benchmark_report: Optional[Dict[str, Any]] = None
    if include_benchmark:
        benchmark_report = run_benchmark(profile)
        checks.append(
            check(
                "slo_recovery_throughput_p99_and_memory",
                benchmark_report["ok"],
                profile=benchmark_report["profile"],
                thresholds=benchmark_report["thresholds"],
                checks=benchmark_report["checks"],
                recovery_seconds=benchmark_report["recovery_seconds"],
                throughput_ratio=benchmark_report[
                    "throughput_ratio_recovered_vs_baseline"
                ],
                p99_ratio=benchmark_report["p99_ratio_recovered_vs_baseline"],
                baseline_p99_ms=benchmark_report["baseline"]["latency"]["p99_ms"],
                recovered_p99_ms=benchmark_report["recovered"]["latency"]["p99_ms"],
                process_max_rss_kib=benchmark_report["process_max_rss_kib"],
            )
        )

    elapsed = time.perf_counter() - started
    failed = [item["name"] for item in checks if not item["ok"]]
    return {
        "ok": not failed,
        "generated_at": time.time(),
        "elapsed_seconds": elapsed,
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "profile": profile,
        "check_count": len(checks),
        "passed_checks": sum(1 for item in checks if item["ok"]),
        "failed_checks": failed,
        "checks": checks,
        "benchmark": benchmark_report,
        "simulation_notice": (
            "This is a dependency-free executable validator and reference state "
            "machine, not a patch to containerd, CRI-O, kubelet, or a real "
            "Kubernetes cluster."
        ),
    }


def write_report(report: Dict[str, Any], output_path: str) -> Path:
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    import json

    path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
                    encoding="utf-8")
    return path
