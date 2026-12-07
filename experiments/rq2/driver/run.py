#!/usr/bin/env python3
"""Matched v2/v3/v4 checker performance driver (perf-comparison.md P3).

One driver for every variant; ``adapters/<name>.py`` alone decides how records
enter Redis, the checker's input config, how the spec is staged with the
latency helper outputs, and the checker flags.

  run.py latency --variant v4 OUT --redis 127.0.0.1:PORT --redis-pid PID
  run.py steady  --variant v4 OUT --redis-port PORT
  run.py replay  --variant v4 OUT
  run.py check   --variant v4 OUT          # stage specs and print configs only
"""
from __future__ import annotations

import argparse
import pathlib
import sys

import common


def rates(value: str) -> tuple[int, ...]:
    result = tuple(int(part) for part in value.split(",") if part.strip())
    if not result or any(rate <= 0 for rate in result) or len(set(result)) != len(result):
        raise argparse.ArgumentTypeError("rates must be distinct positive integers")
    return result


def cpus(value: str) -> tuple[int, ...]:
    try:
        return common.parse_cpu_list(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def parser() -> argparse.ArgumentParser:
    top = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = top.add_subparsers(dest="mode", required=True)
    shared = argparse.ArgumentParser(add_help=False)
    shared.add_argument("out", type=pathlib.Path, help="new output directory (must not exist)")
    shared.add_argument("--variant", required=True, help="v2-orig, v2-perf, v3-perf or v4 (binaries.json key)")
    shared.add_argument("--adapter", help="adapter module name (default: variant prefix, e.g. v2)")
    shared.add_argument("--checker", type=pathlib.Path, help="override binaries.json's checker path")
    shared.add_argument("--manifest", type=pathlib.Path,
                        help="P2 manifest (default: adapter DEFAULT_MANIFEST or <root>/<adapter>/manifest.json)")
    shared.add_argument("--semantics", help="replace the adapter's --semantics value (P1 fallback)")
    shared.add_argument("--records-per-cycle", type=float, help="override records/cycle for cycles/s")
    shared.add_argument("--quiet-cpus", type=cpus, default=common.QUIET_CPUS)
    shared.add_argument("--quiet-timeout", type=float, default=300.0)
    shared.add_argument("--quiet-interval", type=float, default=0.5)
    shared.add_argument("--quiet-max-busy", type=float, default=0.10)
    shared.add_argument("--checker-cpu", type=int, default=common.CHECKER_CPU)
    shared.add_argument("--sender-cpu", type=int, default=common.SENDER_CPU)
    shared.add_argument("--observer-cpu", type=int, default=common.OBSERVER_CPU)
    shared.add_argument("--sampler-cpu", type=int, default=common.SAMPLER_CPU)
    shared.add_argument("--redis-cpu", type=int, default=common.REDIS_CPU)
    shared.add_argument("--startup-timeout", type=float, default=15.0)

    latency = sub.add_parser("latency", parents=[shared], help="P3.1 latency sweep")
    latency.add_argument("--redis", required=True, help="HOST:PORT of the runner's own Redis 7")
    latency.add_argument("--redis-pid", type=int, help="host PID of that Redis (affinity provenance)")
    latency.add_argument("--rates", type=rates, default=common.LATENCY_RATES)
    latency.add_argument("--pin-redis", action="store_true", help="Apply paper affinity to the supplied Redis process when available")
    latency.add_argument("--case", action="append", dest="cases", help="limit to a manifest case; repeatable")
    latency.add_argument("--seed", type=int, default=common.SEED)
    latency.add_argument("--max-trials", type=int, help="smoke limit; the full schedule is still recorded")
    latency.add_argument("--replicates", type=int, default=common.MEASUREMENTS_PER_CELL,
                         help="measured replicates per (case, rate) cell (paper full run: 30)")
    latency.add_argument("--finding-timeout", type=float, default=15.0)
    latency.add_argument("--drain-timeout", type=float, default=15.0)

    for name, help_text in (("steady", "P3.2 steady delivery"), ("replay", "P3.3 offline replay")):
        mode = sub.add_parser(name, parents=[shared], help=help_text)
        mode.add_argument("--capture", type=pathlib.Path,
                          help="long healthy capture (default: manifest `steady.file`, else adapter default)")
    steady = sub.choices["steady"]
    steady.add_argument("--rates", type=rates, default=common.RATES)
    steady.add_argument("--redis-host", default="127.0.0.1")
    steady.add_argument("--redis-port", type=int, required=True,
                        help="free loopback port for this run's fresh per-rate Redis containers")
    steady.add_argument("--redis-image", default=common.REDIS_IMAGE)
    steady.add_argument("--duration-seconds", type=float, default=60.0)
    steady.add_argument("--warmup-seconds", type=float, default=1.5)
    steady.add_argument("--warmup-min-records", type=int, default=256)
    steady.add_argument("--warmup-drain-timeout", type=float, default=120.0)
    steady.add_argument("--drain-timeout", type=float, default=60.0)
    steady.add_argument("--max-lag-seconds", type=float, default=1.0)
    steady.add_argument("--minimum-rate-fraction", type=float, default=0.95)
    steady.add_argument("--maximum-rate-fraction", type=float, default=1.05)
    steady.add_argument("--sample-period", type=float, default=0.05)
    steady.add_argument("--steady-watch", choices=("subset", "all"), default="subset",
                        help="receiver subscription: cursor+status+sticky findings (default) or all outputs")
    steady.add_argument("--allow-short-capture", action="store_true",
                        help="smoke only: shorten the window to what the capture holds (flagged in results)")
    replay = sub.choices["replay"]
    replay.add_argument("--repeats", type=int, default=3)
    replay.add_argument("--warmups", type=int, default=1)
    replay.add_argument("--timeout", type=float, default=1800.0)
    replay.add_argument("--keep-stdout", action="store_true")
    replay.add_argument("--limit-records", type=int, help="smoke only: replay the first N records")

    check = sub.add_parser("check", parents=[shared], help="stage specs and write configs; run nothing")
    check.add_argument("--capture", type=pathlib.Path)
    return top


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    args.out = args.out.expanduser().resolve()
    if args.out.exists():
        raise SystemExit(f"output directory must be new: {args.out}")
    if not 0 <= args.quiet_max_busy <= 1:
        raise SystemExit("--quiet-max-busy must be in [0, 1] (1 disables the gate: smoke only)")
    args.adapter = args.adapter or common.adapter_name_for(args.variant)
    args.checker_entry = common.checker_entry(args.variant, args.checker)
    adapter = common.load_adapter(args.adapter, args.variant, args.checker_entry)
    if args.manifest is None:
        default = getattr(adapter, "DEFAULT_MANIFEST", None) or common.ROOT / args.adapter / "manifest.json"
        args.manifest = pathlib.Path(default)
    args.manifest = args.manifest.resolve()
    args.out.mkdir(parents=True)
    if args.mode == "latency":
        import latency
        return latency.run(args, adapter)
    if args.mode == "steady":
        import steady
        return steady.run(args, adapter)
    if args.mode == "replay":
        import replay
        return replay.run(args, adapter)
    return check(args, adapter)


def check(args: argparse.Namespace, adapter) -> int:
    """Stage the latency and steady specs and write every config, without running a checker."""
    import json
    import latency
    import steady
    manifest = latency.load_manifest(args.manifest)
    stage = latency.stage_cases(args, adapter, manifest)
    report: dict = {"variant": args.variant, "adapter": args.adapter, "checker": args.checker_entry,
                    "flags": adapter.checker_flags(), "latency_staging": {k: v["staged_spec_sha256"]
                                                                          for k, v in stage.items()}}
    case = manifest["cases"][0]
    report["latency_input_config"] = adapter.input_config(
        "ns", case["fault"]["epoch"], "127.0.0.1", 6379, latency.workload_for(manifest, case["fault"], "check"))
    try:
        capture, meta = steady.resolve_capture(args, adapter)
        info = common.read_capture(capture, common.manifest_clock(args.manifest))
        workload = {"kind": "replay", "capture": str(capture), "records": info["records"],
                    "through": info["records"], "epoch": info["epoch"],
                    "journal_clock": info["journal_clock"], "descriptor": steady.descriptor_for(capture, meta),
                    "after": 0}
        spec = common.stage_spec(adapter, args.out / "staging" / "steady.spec", [], workload)
        report["steady_capture"] = {**info, "selection": meta}
        report["steady_spec_outputs"] = len(common.output_names(spec))
        report["replay_input_config"] = adapter.input_config(None, info["epoch"], None, None, workload)
        report["live_input_config"] = adapter.input_config("ns", info["epoch"], "127.0.0.1", 6379,
                                                           {**workload, "kind": "steady"})
    except common.DriverError as error:
        report["steady_capture_error"] = str(error)
    common.json_write(args.out / "check.json", report)
    print(json.dumps(report, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
