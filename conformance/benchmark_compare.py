import argparse
import asyncio
import json
import math
import socket as socket_module
import statistics
import subprocess
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path

from java_interop import JAVA_BENCHMARK_MAIN, JAVA_COMMIT, JavaRunner
from swift_benchmark import SWIFT_COMMIT, measure_swift

RESPONSE_SAMPLES_PER_MESSAGE = 5957

SCENARIOS = (
    "small_sequential",
    "large",
    "nested_large",
    "mixed",
    "reads_sequential",
    "reads_pipelined",
)


def set_nodelay(connection):
    sock = connection._writer.get_extra_info("socket")
    if sock is not None:
        sock.setsockopt(socket_module.IPPROTO_TCP, socket_module.TCP_NODELAY, 1)


@asynccontextmanager
async def connected():
    from soil.adapters import HostedStorage, RemoteStorage
    from soil.encoding.binary import BinaryEncoding
    from soil.framing import SyncByteLengthFraming
    from soil.interfaces.tcp import TcpSocketClient, TcpSocketServer
    from soil.storage import InMemoryStorage

    storage = InMemoryStorage()
    server = TcpSocketServer(host="127.0.0.1", port=0)
    connections = []

    async def handle(stream):
        set_nodelay(stream)
        connection = await (
            await stream.apply(SyncByteLengthFraming())
        ).apply(BinaryEncoding())
        hosted = await HostedStorage.create(
            storage, connection, samplesPerMessage=RESPONSE_SAMPLES_PER_MESSAGE
        )
        connections.append((stream, connection, hosted))

    server.onConnection(handle)
    if not await server.start():
        raise AssertionError("Python benchmark server did not start")
    port = await server.waitForPort()
    socket = await TcpSocketClient("127.0.0.1", port).connect()
    set_nodelay(socket)
    connection = await (
        await socket.apply(SyncByteLengthFraming())
    ).apply(BinaryEncoding())
    remote = await RemoteStorage.create(connection, requestTimeout=30)
    try:
        yield remote
    finally:
        await remote.close()
        await connection.close()
        await socket.close()
        await server.stop()
        for stream, connection, hosted in connections:
            await hosted.shutdown()
            await connection.close()
            await stream.close()
        await storage.shutdown()


def device_path(index):
    from soil.data import Path

    return Path.of("devices", f"device-{index}")


def large_path():
    from soil.data import Path

    return Path.of("large")


def nested_path():
    from soil.data import Path

    return Path.of("nested")


def nested_child_path(index):
    from soil.data import Path

    return Path.of("nested", f"child-{index}")


def nested_layout(total):
    children = min(40, total)
    base, remainder = divmod(total, children)
    return [
        (
            index,
            index * base + min(index, remainder),
            base + (1 if index < remainder else 0),
        )
        for index in range(children)
    ]


def large_chunk(start, end):
    from soil.data import Sample, SampleTree, Timestamp, Value

    return SampleTree(
        [
            Sample(
                Value(index),
                Timestamp.fromTimeIntervalSince1970(1_700_000_000 + index),
            )
            for index in range(start, end)
        ]
    )


async def write_small(remote, index):
    from soil.data import SampleTree, Timestamp, Value

    await remote.accept(
        SampleTree.ofValue(
            Value(index),
            Timestamp.fromTimeIntervalSince1970(1_800_000_000 + index),
        ),
        device_path(index),
    ).wait()


async def read_small(remote, index):
    tree = await remote.tree(device_path(index))
    assert len(tree.samples) == 1
    assert tree.samples[0].value.value == index


async def small_device(remote, index):
    await write_small(remote, index)
    await read_small(remote, index)


async def write_large_chunk(remote, path, start, end):
    await remote.accept(large_chunk(start, end), path).wait()


async def write_large(remote, path, total, chunk):
    for start in range(0, total, chunk):
        await write_large_chunk(remote, path, start, min(start + chunk, total))


async def read_large(remote, path, expected):
    tree = await remote.tree(path)
    assert tree.totalNumberOfSamples == expected


async def small_sequential(config):
    async with connected() as remote:
        for index in range(config.small_devices):
            await small_device(remote, index)


async def large(config):
    async with connected() as remote:
        path = large_path()
        await write_large(remote, path, config.large_samples, 128)
        await read_large(remote, path, config.large_samples)


async def nested_large(config):
    async with connected() as remote:
        layout = nested_layout(config.large_samples)
        for child, start, count in layout:
            path = nested_child_path(child)
            for offset in range(0, count, 128):
                chunk_start = start + offset
                await write_large_chunk(
                    remote, path, chunk_start, min(chunk_start + 128, start + count)
                )
        tree = await remote.tree(nested_path())
        assert tree.totalNumberOfSamples == config.large_samples
        assert len(tree.children) == len(layout)
        for child, _, count in layout:
            assert tree.children[f"child-{child}"].totalNumberOfSamples == count


async def mixed(config):
    async with connected() as remote:
        path = large_path()
        mixed_small = min(config.small_devices, 48)
        small_index = 0
        for start in range(0, config.large_samples, 256):
            end = min(start + 256, config.large_samples)
            await write_large_chunk(remote, path, start, end)
            for _ in range(2):
                if small_index < mixed_small:
                    await small_device(remote, small_index)
                    small_index += 1
        while small_index < mixed_small:
            await small_device(remote, small_index)
            small_index += 1
        await read_large(remote, path, config.large_samples)


async def reads(config, pipelined):
    async with connected() as remote:
        for index in range(config.small_devices):
            await write_small(remote, index)
        if pipelined:
            await asyncio.gather(
                *(read_small(remote, index) for index in range(config.small_devices))
            )
        else:
            for index in range(config.small_devices):
                await read_small(remote, index)


async def run_scenario(config, scenario):
    if scenario == "small_sequential":
        await small_sequential(config)
    elif scenario == "large":
        await large(config)
    elif scenario == "nested_large":
        await nested_large(config)
    elif scenario == "mixed":
        await mixed(config)
    elif scenario == "reads_sequential":
        await reads(config, False)
    elif scenario == "reads_pipelined":
        await reads(config, True)
    else:
        raise AssertionError(f"unknown scenario {scenario}")


def enabled(config, scenario):
    return config.scenario == "all" or config.scenario == scenario


async def measure(config, scenario):
    for _ in range(config.warmup):
        await run_scenario(config, scenario)
    durations = []
    for _ in range(config.iterations):
        started = time.perf_counter()
        await run_scenario(config, scenario)
        durations.append((time.perf_counter() - started) * 1_000_000.0)
    return durations


async def measure_python(config):
    measurements = {}
    for scenario in SCENARIOS:
        if enabled(config, scenario):
            measurements[scenario] = await measure(config, scenario)
    return measurements


def benchmark_arguments(config):
    return [
        "--iterations",
        str(config.iterations),
        "--warmup",
        str(config.warmup),
        "--small-devices",
        str(config.small_devices),
        "--large-samples",
        str(config.large_samples),
        "--scenario",
        config.scenario,
    ]


def run_rust(config):
    result = subprocess.run(
        [str(config.rust_binary), *benchmark_arguments(config)],
        check=False,
        capture_output=True,
        text=True,
        timeout=300,
    )
    if result.returncode != 0:
        raise AssertionError(f"Rust benchmark failed: {result.stderr}")
    return json.loads(result.stdout)


def run_java(config):
    runner = JavaRunner(config.java_core)
    try:
        runner.build()
        self_test = runner.run_as(JAVA_BENCHMARK_MAIN, "self-test", timeout=60)
        if self_test.stdout.strip() != "ok Java benchmark response splitter":
            raise AssertionError(f"Java benchmark self-test failed: {self_test.stdout}")
        result = runner.run_as(
            JAVA_BENCHMARK_MAIN, *benchmark_arguments(config), timeout=300
        )
        return json.loads(result.stdout)
    finally:
        runner.close()


def run_swift(config):
    configuration = "debug" if config.swift_debug else "release"
    return measure_swift(config.swift_core, benchmark_arguments(config), configuration)


def percentile(values, percent):
    ordered = sorted(values)
    rank = max(1, math.ceil(percent / 100.0 * len(ordered)))
    return ordered[rank - 1]


def summarize(values):
    return {
        "mean": statistics.fmean(values),
        "p50": percentile(values, 50),
        "p95": percentile(values, 95),
        "p99": percentile(values, 99),
    }


def print_report(config, measurements):
    print(
        f"iterations={config.iterations} warmup={config.warmup} "
        f"small_devices={config.small_devices} large_samples={config.large_samples}"
    )
    print("Durations include connection setup and teardown; values are milliseconds.")
    statistics_by_implementation = {}
    for scenario in SCENARIOS:
        if not enabled(config, scenario):
            continue
        statistics_by_implementation[scenario] = {}
        for implementation, implementation_measurements in measurements.items():
            summary = summarize(implementation_measurements[scenario])
            statistics_by_implementation[scenario][implementation] = summary
            print(
                f"{scenario:20} {implementation:7} "
                f"mean={summary['mean'] / 1000.0:.3f} "
                f"p50={summary['p50'] / 1000.0:.3f} "
                f"p95={summary['p95'] / 1000.0:.3f} "
                f"p99={summary['p99'] / 1000.0:.3f}"
            )
        factor_pairs = (
            ("python", "rust"),
            ("java", "rust"),
            ("swift", "rust"),
            ("python", "java"),
            ("python", "swift"),
            ("java", "swift"),
        )
        for left, right in factor_pairs:
            if left not in measurements or right not in measurements:
                continue
            left_summary = statistics_by_implementation[scenario][left]
            right_summary = statistics_by_implementation[scenario][right]
            mean_factor = left_summary["mean"] / right_summary["mean"]
            p50_factor = left_summary["p50"] / right_summary["p50"]
            print(
                f"{scenario:20} {left}/{right} factor: "
                f"mean={mean_factor:.2f}x p50={p50_factor:.2f}x"
            )
    return statistics_by_implementation


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--java-core", type=Path)
    parser.add_argument("--swift-core", type=Path)
    parser.add_argument("--swift-debug", action="store_true")
    parser.add_argument("--rust-binary", type=Path, required=True)
    parser.add_argument("--iterations", type=int, default=7)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--small-devices", type=int, default=100)
    parser.add_argument("--large-samples", type=int, default=6000)
    parser.add_argument("--scenario", choices=("all", *SCENARIOS), default="all")
    parser.add_argument("--json-out", type=Path)
    args = parser.parse_args()
    if args.iterations <= 0:
        parser.error("iterations must be greater than zero")
    if args.warmup < 0:
        parser.error("warmup must not be negative")
    if args.small_devices <= 0 or args.large_samples <= 0:
        parser.error("workload sizes must be greater than zero")
    return args


async def main():
    config = parse_args()
    if config.python_core:
        sys.path.insert(0, str(config.python_core / "src"))
    rust = await asyncio.to_thread(run_rust, config)
    python = await measure_python(config)
    java = None
    swift = None
    if config.java_core:
        java = await asyncio.to_thread(run_java, config)
    if config.swift_core:
        swift = await asyncio.to_thread(run_swift, config)
    measurements = {"python": python}
    if java is not None:
        measurements["java"] = java
    if swift is not None:
        measurements["swift"] = swift
    measurements["rust"] = rust
    statistics_by_implementation = print_report(config, measurements)
    if config.json_out:
        payload = {
            "config": {
                "iterations": config.iterations,
                "warmup": config.warmup,
                "small_devices": config.small_devices,
                "large_samples": config.large_samples,
                "scenario": config.scenario,
            },
            "measurements_microseconds": measurements,
            "statistics_microseconds": statistics_by_implementation,
        }
        if config.java_core:
            payload["java_commit"] = JAVA_COMMIT
        if config.swift_core:
            payload["swift_commit"] = SWIFT_COMMIT
        config.json_out.write_text(json.dumps(payload, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
