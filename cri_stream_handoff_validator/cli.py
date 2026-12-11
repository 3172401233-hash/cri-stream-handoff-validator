"""Command line interface for the CRI stream handoff validator."""

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from .acceptance import run_acceptance, write_report
from .benchmark import run_benchmark
from .scenarios import run_all_scenarios


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cri-stream-handoff-validator",
        description="Validate generation-fenced CRI exec/attach/port-forward handoff.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run scenarios, protocol checks, and SLO benchmark")
    acceptance.add_argument("--profile", choices=["quick", "acceptance", "full"], default="acceptance")
    acceptance.add_argument("--strict", action="store_true",
                            help="use the full paired benchmark profile")
    acceptance.add_argument("--output", default="artifacts/cri-stream-handoff-report.json")
    acceptance.add_argument("--no-benchmark", action="store_true", help="skip timing benchmark")

    benchmark = subparsers.add_parser("benchmark", help="run baseline versus recovery benchmark")
    benchmark.add_argument("--profile", choices=["quick", "acceptance", "full"], default="acceptance")
    benchmark.add_argument("--output", default="artifacts/cri-stream-handoff-benchmark.json")

    scenarios = subparsers.add_parser("scenarios", help="run deterministic incident scenarios")
    scenarios.add_argument("--json", action="store_true", help="print JSON instead of text")
    scenarios.add_argument("--output", default="")

    return parser


def _print_checks(checks: List[dict]) -> None:
    for item in checks:
        print("{}  {}".format("PASS" if item["ok"] else "FAIL", item["name"]))


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "acceptance":
        profile = "full" if args.strict else args.profile
        report = run_acceptance(profile, include_benchmark=not args.no_benchmark)
        path = write_report(report, args.output)
        _print_checks(report["checks"])
        print(
            "acceptance ok={} checks={}/{} elapsed={:.3f}s report={}".format(
                report["ok"], report["passed_checks"], report["check_count"],
                report["elapsed_seconds"], path,
            )
        )
        if report["benchmark"] is not None:
            benchmark = report["benchmark"]
            print(
                "slo recovery={:.3f}ms throughput_ratio={:.4f} p99_ratio={:.4f}".format(
                    benchmark["recovery_seconds"] * 1000.0,
                    benchmark["throughput_ratio_recovered_vs_baseline"],
                    benchmark["p99_ratio_recovered_vs_baseline"],
                )
            )
        return 0 if report["ok"] else 1

    if args.command == "benchmark":
        result = run_benchmark(args.profile)
        if args.output:
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({
            "ok": result["ok"],
            "profile": result["profile"],
            "recovery_seconds": result["recovery_seconds"],
            "throughput_ratio": result["throughput_ratio_recovered_vs_baseline"],
            "p99_ratio": result["p99_ratio_recovered_vs_baseline"],
            "baseline_p99_ms": result["baseline"]["latency"]["p99_ms"],
            "recovered_p99_ms": result["recovered"]["latency"]["p99_ms"],
            "output": args.output,
        }, ensure_ascii=False, indent=2))
        return 0 if result["ok"] else 1

    checks = run_all_scenarios()
    if args.output:
        path = Path(args.output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(checks, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if args.json:
        print(json.dumps(checks, ensure_ascii=False, indent=2))
    else:
        _print_checks(checks)
        print("scenarios {}/{} passed".format(sum(item["ok"] for item in checks), len(checks)))
    return 0 if all(item["ok"] for item in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
