"""Command-line entry points for chaos validation and benchmarking."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from .chaos import run_full_chaos
from .slo import run_slo_benchmark


def _print_json(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ofd-lock-validator",
        description="Validate generation-safe OFD lock reclaim behavior.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    chaos_parser = subparsers.add_parser("chaos", help="run deterministic attack scenario")
    chaos_parser.add_argument("--json", action="store_true")

    bench_parser = subparsers.add_parser("benchmark", help="run throughput and P99 guards")
    bench_parser.add_argument("--pairs", type=int, default=20_000)
    bench_parser.add_argument("--threads", type=int, default=4)
    bench_parser.add_argument("--json", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "chaos":
        report = run_full_chaos()
        payload = report.to_dict()
        if args.json:
            _print_json(payload)
        else:
            print(
                f"chaos ok={report.ok} elapsed={report.elapsed_seconds:.4f}s "
                f"max_recovery={report.max_recovery_seconds * 1000:.3f}ms"
            )
            for phase in report.phases:
                status = "PASS" if phase.ok else "FAIL"
                print(f"  [{status}] {phase.name} ({phase.elapsed_seconds * 1000:.3f}ms)")
                for issue in phase.issues:
                    print(f"    - {issue}")
            for issue in report.validation.issues:
                print(f"  [VALIDATION] {issue}")
        return 0 if report.ok else 1

    if args.command == "benchmark":
        report = run_slo_benchmark(total_pairs=args.pairs, threads=args.threads)
        if args.json:
            _print_json(report)
        else:
            ratios = report["ratios"]
            print(
                f"benchmark ok={report['ok']} pairs={report['parameters']['effective_total_pairs']} "
                f"threads={report['parameters']['threads']}"
            )
            print(
                f"throughput protected={report['protected_rolling_restart']['throughput_pairs_per_second']:.1f}/s "
                f"baseline={report['baseline']['throughput_pairs_per_second']:.1f}/s "
                f"ratio={ratios['throughput_protected_over_baseline']:.3f} (>=0.75)"
            )
            print(
                f"P99 protected={report['protected_rolling_restart']['acquire']['p99_ms']:.4f}ms "
                f"baseline={report['baseline']['acquire']['p99_ms']:.4f}ms "
                f"ratio={ratios['p99_protected_over_baseline']:.3f} (<=1.20)"
            )
            print(
                f"rolling cycles={report['protected_rolling_restart']['rolling_cycles']} "
                f"recovery max={report['protected_rolling_restart']['recovery_max_ms']:.3f}ms "
                f"(<=3000ms)"
            )
        return 0 if report["ok"] else 2

    parser.error(f"unknown command: {args.command}")
    return 2


def chaos_main() -> None:
    raise SystemExit(main(["chaos", "--json"]))


def benchmark_main() -> None:
    raise SystemExit(main(["benchmark", "--json"]))


if __name__ == "__main__":
    sys.exit(main())
