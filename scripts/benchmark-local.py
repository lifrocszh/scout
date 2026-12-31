#!/usr/bin/env python3
"""Benchmarks that need no cluster: crawl throughput per worker count, and search latency.

    benchmark-local.py crawl  --output DIR --database-url URL   PostgreSQL URL of an empty database
    benchmark-local.py search --output DIR --docs DIR           HTML documentation of a Rust toolchain

Both run a release build of scout as ordinary processes on this machine and write results.json,
which holds the machine, the commit, the settings and one record per run. The tables in
docs/BENCHMARKS.md are `--report DIR` of such files. Python stdlib only.
"""

import argparse
import datetime
import functools
import http.client
import http.server
import importlib.util
import json
import os
import pathlib
import platform
import re
import secrets
import signal
import socket
import statistics
import subprocess
import threading
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "kubernetes", ROOT / "scripts/benchmark-distributed-kubernetes.py"
)
kubernetes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kubernetes)

COORDINATOR = "127.0.0.1:50151"
SERVE_PORT = 8181
DOCS_PORT = 8182
# Parts of the Rust documentation to crawl. `core` is left out: it repeats `std` and adds tens of
# thousands of generated CPU intrinsics.
DOCS_PARTS = """alloc book cargo edition-guide embedded-book error_codes nomicon reference
rust-by-example rustc rustdoc std style-guide unstable-book""".split()
QUERIES = """HashMap entry or_insert
Vec::retain
std::fs read file to string
borrow checker lifetime error
trait object dyn dispatch
E0382
cargo workspace members
mutex poisoning
async await future
pattern matching guard
iterator adapter lazy
RefCell interior mutability
send and sync marker traits
drop order of variables
unsafe raw pointer dereference
macro_rules repetition
Result question mark operator
Arc strong_count
slice binary search
target feature flags
cargo publish registry
build script rerun-if-changed
string formatting width precision
closure captures environment
const generics
panic unwind catch
TcpListener accept incoming connections
sort_unstable_by_key
edition 2024 changes
"interior mutability"
phantom data variance
channel sender receiver
integer overflow wrapping
derive Debug
module visibility pub crate
memory ordering acquire release
zero sized types
environment variables args
operator overloading Add
linker script no_std""".splitlines()


def command(*arguments):
    return subprocess.run(arguments, capture_output=True, text=True, check=True).stdout.strip()


def environment():
    cpu = re.search(r"model name\s*: (.*)", pathlib.Path("/proc/cpuinfo").read_text())
    memory = re.search(r"MemTotal:\s*(\d+)", pathlib.Path("/proc/meminfo").read_text())
    return {
        "date": datetime.date.today().isoformat(),
        "commit": command("git", "-C", str(ROOT), "rev-parse", "HEAD"),
        "uncommitted_source_changes": bool(
            command("git", "-C", str(ROOT), "status", "--porcelain", "src", "migrations")
        ),
        "cpu": cpu.group(1) if cpu else platform.processor(),
        "cpus": os.cpu_count(),
        "memory_gib": round(int(memory.group(1)) / 2**20, 1),
        "kernel": platform.release(),
        "rustc": command("rustc", "--version"),
    }


def busy_cpu_seconds():
    """CPU time used by the whole machine: everything here runs on it, Postgres included."""
    fields = [int(value) for value in open("/proc/stat").readline().split()[1:9]]
    idle = fields[3] + fields[4]
    return (sum(fields) - idle) / os.sysconf("SC_CLK_TCK")


def wait(what, ready, seconds=60):
    deadline = time.time() + seconds
    while not ready():
        if time.time() > deadline:
            raise TimeoutError(f"timed out waiting for {what}")
        time.sleep(0.05)


def listening(address):
    host, port = address.split(":")
    try:
        socket.create_connection((host, int(port)), timeout=5).close()
        return True
    except OSError:
        return False


def answers(port, path):
    try:
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        connection.request("GET", path)
        return connection.getresponse().status == 200
    except OSError:
        return False


def stop(process):
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
        try:
            process.wait(20)
        except subprocess.TimeoutExpired:
            process.kill()


# ---- crawl ---------------------------------------------------------------------------------------
def crawl_once(args, workers, repetition):
    run = args.output / f"w{workers}-r{repetition}"
    run.mkdir()
    config = run / "sources.toml"
    config.write_text(kubernetes.sources_toml(args, "127.0.0.1"))
    run_id = "run-" + secrets.token_hex(32)
    log = run / "logs" / f"{run_id}.jsonl"
    env = {**os.environ, "SCOUT_DATABASE_URL": args.database_url}
    coordinator = subprocess.Popen(
        [args.binary, "coordinator", "--config", config, "--data-dir", run]
        + ["--bind", COORDINATOR, "--run-id", run_id],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=open(run / "coordinator.stderr", "w"),
    )
    started = []
    try:
        wait("the coordinator", lambda: listening(COORDINATOR))
        started = [
            subprocess.Popen(
                [args.binary, "worker", "--coordinator", f"http://{COORDINATOR}"]
                + ["--data-dir", run / f"worker-{number}", "--worker-id", f"worker-{number}"],
                stdout=subprocess.DEVNULL,
                stderr=open(run / f"worker-{number}.stderr", "w"),
            )
            for number in range(workers)
        ]
        cpu, begun = busy_cpu_seconds(), time.time()
        for worker in started:
            if worker.wait(args.max_run_seconds) != 0:
                raise RuntimeError(f"a worker failed, see {run}")
        cpu, elapsed = busy_cpu_seconds() - cpu, time.time() - begun
    finally:
        for process in [*started, coordinator]:
            stop(process)
    rows = kubernetes.measurement.json_lines(log)
    window = kubernetes.crawl_window(rows, workers)
    if window["pages_accepted"] < args.pages or window["workers_that_claimed"] != workers:
        raise RuntimeError(f"incomplete run, see {run}")
    return {
        "workers": workers,
        "repetition": repetition,
        "machine_cpu_cores": cpu / elapsed,
        "failed_tasks": len(kubernetes.events_named(rows, "fetch.failed")),
        **{
            key: window[key]
            for key in ("pages_per_second", "pages_in_window", "window_seconds", "pages_accepted")
        },
    }


def crawl(args):
    origins = subprocess.Popen(
        ["python3", ROOT / "deploy/helm/scout/files/origins.py"],
        env={
            **os.environ,
            "ORIGINS": str(args.origins),
            "BASE_PORT": str(kubernetes.FIRST_PORT),
            "PAGES": str(args.pages_per_origin),
            "LATENCY_MS": str(args.latency_ms),
        },
        stdout=subprocess.DEVNULL,
    )
    runs = []
    try:
        wait("the origins", lambda: answers(kubernetes.FIRST_PORT, "/robots.txt"))
        for repetition in range(1, args.repetitions + 1):
            # Up, then down: a warming machine or a growing database favours no worker count.
            for workers in args.workers if repetition % 2 else reversed(args.workers):
                runs.append(crawl_once(args, workers, repetition))
                print(json.dumps(runs[-1]), flush=True)
    finally:
        origins.terminate()
    return {
        "postgres": command("psql", args.database_url, "-XAtc", "SHOW server_version"),
        "settings": {
            key: getattr(args, key)
            for key in ("pages", "origins", "pages_per_origin", "latency_ms", "repetitions")
        },
        "runs": runs,
    }


# ---- search --------------------------------------------------------------------------------------
class Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


class DocsServer(http.server.ThreadingHTTPServer):
    # The default of 5 drops connections of a parallel crawl, which then wait a second to retry.
    request_queue_size = 128

    def handle_error(self, *_):
        pass  # the crawler hangs up on pages over its size limit


def scout(args, *arguments):
    """Run one scout command; return its output and how long it took."""
    begun = time.perf_counter()
    with open(args.output / "scout.stderr", "a") as log:
        out = subprocess.run(
            [args.binary, *arguments], stdout=subprocess.PIPE, stderr=log, text=True, check=True
        )
    return out.stdout, time.perf_counter() - begun


def field(name, output):
    return re.search(rf"{name}=([^ \n]+)", output).group(1)


def search(args):
    data = args.output / "data"
    (data / "config").mkdir(parents=True)
    origin = f"http://127.0.0.1:{DOCS_PORT}"
    seeds = [f"{origin}/{part}/index.html" for part in DOCS_PARTS]
    config = args.output / "sources.toml"
    config.write_text(f"""schema_version = "scout.sources.v1"
contact_url = "https://github.com/lifrocszh/scout"
user_agent = "ScoutBenchmark/0.1 (+https://github.com/lifrocszh/scout)"
page_target = {args.pages}
max_frontier = 100000
max_total_attempts = 200000
max_duration_seconds = 3000
global_concurrency = 16
origin_concurrency = 16
min_start_spacing_ms = 0

[[sources]]
source_id = "rust-docs"
seeds = {json.dumps(seeds)}
allowed_origins = ["{origin}"]
path_prefixes = {json.dumps([f"/{part}/" for part in DOCS_PARTS])}
""")
    server = DocsServer(("127.0.0.1", DOCS_PORT), functools.partial(Quiet, directory=args.docs))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    common = ["--data-dir", data]
    out, crawl_seconds = scout(args, "crawl", "--config", config, *common)
    server.shutdown()
    snapshot = field("snapshot_id", out)
    profile = (ROOT / "data/eval/index-profile.toml").read_text()
    (data / "config/index.toml").write_text(profile.replace("@SNAPSHOT_ID@", snapshot))
    out, build_seconds = scout(
        args, "index", "build", "--corpus", snapshot, *common, "--mode", "keyword-only"
    )
    generation = field("generation_id", out)
    scout(args, "index", "activate", "--generation", generation, *common)
    files = [path for path in (data / "generations" / generation).rglob("*") if path.is_file()]
    records = {
        name: sum(1 for _ in open(next(data.rglob(f"{name}.jsonl"))))
        for name in ("pages", "passages")
    }
    serve = subprocess.Popen(
        [args.binary, "serve", *common, "--bind", f"127.0.0.1:{SERVE_PORT}"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    runs = []
    try:
        wait("the search API", lambda: answers(SERVE_PORT, "/v1/readyz"))
        for repetition in range(args.repetitions + 1):
            milliseconds, empty = [], 0
            for query in QUERIES * args.rounds:
                body = json.dumps({"query": query, "mode": "keyword", "limit": 10})
                begun = time.perf_counter()
                connection = http.client.HTTPConnection("127.0.0.1", SERVE_PORT, timeout=30)
                connection.request("POST", "/v1/search", body)
                response = connection.getresponse()
                answer = json.loads(response.read())
                milliseconds.append((time.perf_counter() - begun) * 1000)
                if response.status != 200:
                    raise RuntimeError(f"{query!r}: {answer}")
                empty += not answer["results"]
            if repetition == 0:
                continue  # warm-up
            cuts = statistics.quantiles(milliseconds, n=100, method="inclusive")
            runs.append(
                {
                    "repetition": repetition,
                    "requests": len(milliseconds),
                    "queries_without_results": empty // args.rounds,
                    "p50_ms": cuts[49],
                    "p95_ms": cuts[94],
                    "p99_ms": cuts[98],
                    "max_ms": max(milliseconds),
                    "requests_per_second": len(milliseconds) / sum(milliseconds) * 1000,
                }
            )
            print(json.dumps(runs[-1]), flush=True)
        status = pathlib.Path(f"/proc/{serve.pid}/status").read_text()
    finally:
        stop(serve)
    return {
        "settings": {"queries": len(QUERIES), "rounds": args.rounds, "limit": 10},
        "corpus": {
            **records,
            "crawl_seconds": crawl_seconds,
            "index_build_seconds": build_seconds,
            "generation_mib": sum(path.stat().st_size for path in files) / 2**20,
            "serve_resident_mib": int(re.search(r"VmRSS:\s*(\d+)", status).group(1)) / 1024,
        },
        "runs": runs,
    }


# ---- report --------------------------------------------------------------------------------------
def report(results):
    env = results["environment"]
    print(
        f"{env['date']}, commit `{env['commit'][:7]}`, {env['cpus']} x {env['cpu']}, "
        f"{env['memory_gib']} GiB, Linux {env['kernel']}, {env['rustc'].split(' (')[0]}"
        + (f", PostgreSQL {results['postgres'].split(' ')[0]}" if "postgres" in results else "")
        + "\n"
    )
    runs = results["runs"]
    if results["benchmark"] == "crawl":
        print("| workers | pages/s (mean) | min-max | speedup | efficiency | machine CPU (cores) |")
        print("| ---: | ---: | ---: | ---: | ---: | ---: |")
        base = None
        for workers in sorted({run["workers"] for run in runs}):
            rates = [run["pages_per_second"] for run in runs if run["workers"] == workers]
            cores = [run["machine_cpu_cores"] for run in runs if run["workers"] == workers]
            mean = statistics.fmean(rates)
            base = base or mean / workers
            print(
                f"| {workers} | {mean:.1f} | {min(rates):.1f}-{max(rates):.1f} "
                f"| {mean / base:.2f}x | {mean / base / workers:.0%} "
                f"| {statistics.fmean(cores):.2f} |"
            )
        return
    print("| " + " | ".join(results["corpus"]) + " |")
    print("| " + " | ".join("---:" for _ in results["corpus"]) + " |")
    print("| " + " | ".join(f"{value:,.0f}" for value in results["corpus"].values()) + " |\n")
    print("| run | requests | p50 | p95 | p99 | max | requests/s |")
    print("| ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for run in runs:
        times = " | ".join(f"{run[key]:.1f} ms" for key in ("p50_ms", "p95_ms", "p99_ms", "max_ms"))
        print(
            f"| {run['repetition']} | {run['requests']:,} | {times} "
            f"| {run['requests_per_second']:.0f} |"
        )


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("benchmark", nargs="?", choices=("crawl", "search"))
    parser.add_argument("--report", type=pathlib.Path, help="print the tables of a results.json")
    parser.add_argument("--output", type=pathlib.Path, help="new directory for the evidence")
    parser.add_argument("--binary", type=pathlib.Path, default=ROOT / "target/release/scout")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--pages", type=int, help="default: 1500 (crawl), 10000 (search)")
    crawling = parser.add_argument_group("crawl")
    crawling.add_argument("--database-url")
    crawling.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8, 16])
    crawling.add_argument("--origins", type=int, default=32)
    crawling.add_argument("--pages-per-origin", type=int, default=125)
    crawling.add_argument("--latency-ms", type=int, default=100)
    crawling.add_argument("--max-run-seconds", type=int, default=900)
    searching = parser.add_argument_group("search")
    searching.add_argument("--docs", type=pathlib.Path)
    searching.add_argument("--rounds", type=int, default=25)
    args = parser.parse_args()
    if args.report:
        return report(json.loads(args.report.read_text()))
    needed = {"crawl": args.database_url, "search": args.docs}.get(args.benchmark)
    if not (args.output and needed):
        parser.error("name a benchmark, --output, and --database-url (crawl) or --docs (search)")
    args.pages = args.pages or {"crawl": 1500, "search": 10000}[args.benchmark]
    args.output, args.binary = args.output.resolve(), args.binary.resolve()
    args.output.mkdir(parents=True)
    env = environment()
    measured = {"crawl": crawl, "search": search}[args.benchmark](args)
    results = {"benchmark": args.benchmark, "environment": env, **measured}
    (args.output / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    report(results)


if __name__ == "__main__":
    main()
