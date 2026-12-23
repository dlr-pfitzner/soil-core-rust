import argparse
import asyncio
import json
import subprocess
import sys
from pathlib import Path

LARGE_SAMPLES = 6000
LARGE_CHUNK = 128
PIPELINE_SMALL = 32


def scenario_tree():
    from soil.data import Sample, SampleTree, Timestamp, Value

    def time(seconds):
        return Timestamp.fromTimeIntervalSince1970(seconds)

    return SampleTree(
        [Sample(Value(10), time(1)), Sample(Value(20), time(2))],
        {"child": SampleTree.ofValue(Value(30), time(3))},
    )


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


def tree_data(tree):
    return {
        "samples": [
            {
                "value": sample.value.value,
                "time": None
                if sample.timestamp is None
                else sample.timestamp.timeIntervalSince1970,
            }
            for sample in tree.samples
        ],
        "children": {
            name: tree_data(child) for name, child in tree.children.items()
        },
    }


def large_summary(tree):
    return {
        "count": tree.totalNumberOfSamples,
        "values": [sample.value.value for sample in tree.samples],
    }


def expected_result():
    return (
        {
            "samples": [
                {"value": 20, "time": 2.0},
                {"value": 10, "time": 1.0},
            ],
            "children": {
                "child": {
                    "samples": [{"value": 30, "time": 3.0}],
                    "children": {},
                }
            },
        },
        0,
    )


async def connect(port, timeout=2):
    from soil.adapters import RemoteStorage
    from soil.encoding.binary import BinaryEncoding
    from soil.framing import SyncByteLengthFraming
    from soil.interfaces.tcp import TcpSocketClient

    socket = await TcpSocketClient("127.0.0.1", port).connect()
    connection = await (
        await socket.apply(SyncByteLengthFraming())
    ).apply(BinaryEncoding())
    remote = await RemoteStorage.create(connection, requestTimeout=timeout)
    return socket, connection, remote


async def run_python_client(port):
    from soil.data import Path

    socket, connection, remote = await connect(port)
    try:
        path = Path.of("interop")
        await remote.accept(scenario_tree(), path).wait()
        first = await remote.tree(path)
        await remote.delete(path).wait()
        second = await remote.tree(path)
        return tree_data(first), second.totalNumberOfSamples
    finally:
        await remote.close()
        await connection.close()
        await socket.close()


async def run_python_large_client(port):
    from soil.data import Path

    socket, connection, remote = await connect(port, timeout=5)
    try:
        path = Path.of("interop-large")
        for start in range(0, LARGE_SAMPLES, LARGE_CHUNK):
            await remote.accept(
                large_chunk(start, min(start + LARGE_CHUNK, LARGE_SAMPLES)), path
            ).wait()
        first = await remote.tree(path)
        await remote.delete(path).wait()
        second = await remote.tree(path)
        return large_summary(first), second.totalNumberOfSamples
    finally:
        await remote.close()
        await connection.close()
        await socket.close()


async def run_python_pipeline_client(port):
    from soil.data import Path, SampleTree, Timestamp, Value

    socket, connection, remote = await connect(port, timeout=5)
    try:
        large_path = Path.of("pipeline-large")
        for start in range(0, LARGE_SAMPLES, LARGE_CHUNK):
            await remote.accept(
                large_chunk(start, min(start + LARGE_CHUNK, LARGE_SAMPLES)), large_path
            ).wait()
        small_paths = []
        for index in range(PIPELINE_SMALL):
            path = Path.of(f"pipeline-{index}")
            await remote.accept(
                SampleTree.ofValue(
                    Value(index),
                    Timestamp.fromTimeIntervalSince1970(1_800_000_000 + index),
                ),
                path,
            ).wait()
            small_paths.append(path)

        large_task = asyncio.create_task(remote.tree(large_path))
        small_tasks = [
            asyncio.create_task(remote.tree(path)) for path in small_paths
        ]
        large = await large_task
        small = await asyncio.gather(*small_tasks)
        return {
            "large": large.totalNumberOfSamples,
            "small": [tree.samples[0].value.value for tree in small],
        }
    finally:
        await remote.close()
        await connection.close()
        await socket.close()


def run_rust_client(binary, port, command="client"):
    return subprocess.run(
        [str(binary), command, f"127.0.0.1:{port}"],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )


def parse_rust_result(result):
    if result.returncode != 0:
        raise AssertionError(f"Rust client failed: {result.stderr}")
    lines = result.stdout.strip().splitlines()
    if len(lines) != 2:
        raise AssertionError(f"unexpected Rust output: {result.stdout}")
    return json.loads(lines[0]), json.loads(lines[1])


def parse_rust_pipeline_result(result):
    if result.returncode != 0:
        raise AssertionError(f"Rust pipeline client failed: {result.stderr}")
    lines = result.stdout.strip().splitlines()
    if len(lines) != 1:
        raise AssertionError(f"unexpected Rust pipeline output: {result.stdout}")
    return json.loads(lines[0])


def check_result(actual):
    expected = expected_result()
    if actual != expected:
        raise AssertionError(f"result mismatch\nactual: {actual}\nexpected: {expected}")


def check_large_result(actual):
    summary, deleted = actual
    values = summary["values"]
    if (
        summary["count"] != LARGE_SAMPLES
        or sorted(values) != list(range(LARGE_SAMPLES))
        or deleted != 0
    ):
        raise AssertionError(
            f"large result mismatch: count={summary['count']}, "
            f"values={len(values)}, deleted={deleted}"
        )


def check_pipeline_result(actual):
    if actual["large"] != LARGE_SAMPLES or actual["small"] != list(range(PIPELINE_SMALL)):
        raise AssertionError(f"pipeline result mismatch: {actual}")


async def rust_server(binary, large=False, pipeline=False):
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "serve",
        "127.0.0.1:0",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        address = (await process.stdout.readline()).decode().strip()
        if not address:
            error = await process.stderr.read()
            raise AssertionError(f"Rust server did not start: {error.decode()}")
        port = int(address.rsplit(":", 1)[1])
        if pipeline:
            result = await run_python_pipeline_client(port)
            check_pipeline_result(result)
        elif large:
            result = await run_python_large_client(port)
            check_large_result(result)
        else:
            result = await run_python_client(port)
            check_result(result)
        await process.wait()
        if process.returncode != 0:
            error = await process.stderr.read()
            raise AssertionError(f"Rust server failed: {error.decode()}")
        if pipeline:
            suffix = " (pipelined requests)"
        elif large:
            suffix = " (large split response)"
        else:
            suffix = ""
        print(f"ok Rust HostedStorage / Python RemoteStorage{suffix}")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()


async def python_server(binary):
    from soil.adapters import HostedStorage
    from soil.encoding.binary import BinaryEncoding
    from soil.framing import SyncByteLengthFraming
    from soil.interfaces.tcp import TcpSocketServer
    from soil.storage import InMemoryStorage

    storage = InMemoryStorage()
    server = TcpSocketServer(host="127.0.0.1", port=0)
    connections = []

    async def handle(stream):
        connection = await (
            await stream.apply(SyncByteLengthFraming())
        ).apply(BinaryEncoding())
        hosted = await HostedStorage.create(storage, connection, samplesPerMessage=64)
        connections.append((stream, connection, hosted))

    server.onConnection(handle)
    if not await server.start():
        raise AssertionError("Python server did not start")
    port = await server.waitForPort()
    try:
        result = await asyncio.to_thread(run_rust_client, binary, port)
        check_result(parse_rust_result(result))
        print("ok Python HostedStorage / Rust RemoteStorage")

        result = await asyncio.to_thread(
            run_rust_client, binary, port, "large-client"
        )
        check_large_result(parse_rust_result(result))
        print("ok Python HostedStorage / Rust RemoteStorage (large split response)")

        result = await asyncio.to_thread(
            run_rust_client, binary, port, "pipeline-client"
        )
        check_pipeline_result(parse_rust_pipeline_result(result))
        print("ok Python HostedStorage / Rust RemoteStorage (pipelined requests)")
    finally:
        await server.stop()
        for stream, connection, hosted in connections:
            await hosted.shutdown()
            await connection.close()
            await stream.close()
        await storage.shutdown()


async def start_reconnect_server(port, storage):
    from soil.adapters import HostedStorage
    from soil.encoding.binary import BinaryEncoding
    from soil.framing import SyncByteLengthFraming
    from soil.interfaces.tcp import TcpSocketServer

    server = TcpSocketServer(host="127.0.0.1", port=port)
    connections = []

    async def handle(stream):
        connection = await (
            await stream.apply(SyncByteLengthFraming())
        ).apply(BinaryEncoding())
        hosted = await HostedStorage.create(storage, connection, samplesPerMessage=64)
        connections.append((stream, connection, hosted))

    server.onConnection(handle)
    if not await server.start():
        raise AssertionError("Python reconnect server did not start")
    return server, connections, await server.waitForPort()


async def stop_reconnect_server(server, connections):
    await server.stop()
    for stream, connection, hosted in connections:
        await hosted.shutdown()
        await connection.close()
        await stream.close()


async def python_reconnect_server(binary, pipelined=False):
    from soil.storage import InMemoryStorage

    command = "reconnect-pipeline-client" if pipelined else "reconnect-client"
    storage = InMemoryStorage()
    server, connections, port = await start_reconnect_server(0, storage)
    process = await asyncio.create_subprocess_exec(
        str(binary),
        command,
        f"127.0.0.1:{port}",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        initial_line = await asyncio.wait_for(process.stdout.readline(), timeout=15)
        if not initial_line:
            error = await process.stderr.read()
            raise AssertionError(f"Rust reconnect client did not start: {error.decode()}")
        initial = json.loads(initial_line)
        if initial != {"count": 1, "values": [1]}:
            raise AssertionError(f"unexpected initial reconnect result: {initial}")

        await stop_reconnect_server(server, connections)
        await asyncio.sleep(0.1)
        server, connections, restarted_port = await start_reconnect_server(port, storage)
        if restarted_port != port:
            raise AssertionError("Python reconnect server changed its port")

        process.stdin.write(b"next\n")
        await process.stdin.drain()
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
        if process.returncode != 0:
            raise AssertionError(f"Rust reconnect client failed: {stderr.decode()}")
        lines = stdout.strip().splitlines()
        if len(lines) != 1:
            raise AssertionError(f"unexpected Rust reconnect output: {stdout.decode()}")
        result = json.loads(lines[0])
        if result != {"count": 2, "values": [2, 1]}:
            raise AssertionError(f"unexpected reconnected result: {result}")
        suffix = " (pipelined requests)" if pipelined else ""
        print(f"ok Python HostedStorage / Rust ReconnectingConnection{suffix}")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()
        await stop_reconnect_server(server, connections)
        await storage.shutdown()


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--rust-binary", type=Path, required=True)
    parser.add_argument(
        "--mode",
        choices=["all", "rust-server", "python-server", "reconnect"],
        default="all",
    )
    args = parser.parse_args()
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    if args.mode in ("all", "rust-server"):
        await rust_server(args.rust_binary)
        await rust_server(args.rust_binary, large=True)
        await rust_server(args.rust_binary, pipeline=True)
    if args.mode in ("all", "python-server"):
        await python_server(args.rust_binary)
    if args.mode in ("all", "python-server", "reconnect"):
        await python_reconnect_server(args.rust_binary)
        await python_reconnect_server(args.rust_binary, pipelined=True)


if __name__ == "__main__":
    asyncio.run(main())
