import argparse
import asyncio
import json
import subprocess
import sys
from pathlib import Path


def scenario_tree():
    from soil.data import Sample, SampleTree, Timestamp, Value

    def time(seconds):
        return Timestamp.fromTimeIntervalSince1970(seconds)

    return SampleTree(
        [Sample(Value(10), time(1)), Sample(Value(20), time(2))],
        {"child": SampleTree.ofValue(Value(30), time(3))},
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


async def connect(port):
    from soil.adapters import RemoteStorage
    from soil.encoding.binary import BinaryEncoding
    from soil.framing import SyncByteLengthFraming
    from soil.interfaces.tcp import TcpSocketClient

    socket = await TcpSocketClient("127.0.0.1", port).connect()
    connection = await (
        await socket.apply(SyncByteLengthFraming())
    ).apply(BinaryEncoding())
    remote = await RemoteStorage.create(connection, requestTimeout=2)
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


def run_rust_client(binary, port):
    return subprocess.run(
        [str(binary), "client", f"127.0.0.1:{port}"],
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
    )


def parse_rust_result(result):
    if result.returncode != 0:
        raise AssertionError(f"Rust client failed: {result.stderr}")
    lines = result.stdout.strip().splitlines()
    if len(lines) != 2:
        raise AssertionError(f"unexpected Rust output: {result.stdout}")
    return json.loads(lines[0]), json.loads(lines[1])


def check_result(actual):
    expected = expected_result()
    if actual != expected:
        raise AssertionError(f"result mismatch\nactual: {actual}\nexpected: {expected}")


async def rust_server(binary):
    process = subprocess.Popen(
        [str(binary), "serve", "127.0.0.1:0"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        address = process.stdout.readline().strip()
        if not address:
            raise AssertionError(f"Rust server did not start: {process.stderr.read()}")
        port = int(address.rsplit(":", 1)[1])
        result = await run_python_client(port)
        check_result(result)
        process.wait(timeout=5)
        if process.returncode != 0:
            raise AssertionError(f"Rust server failed: {process.stderr.read()}")
        print("ok Rust HostedStorage / Python RemoteStorage")
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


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
        hosted = await HostedStorage.create(storage, connection)
        connections.append((stream, connection, hosted))

    server.onConnection(handle)
    if not await server.start():
        raise AssertionError("Python server did not start")
    port = await server.waitForPort()
    try:
        result = await asyncio.to_thread(run_rust_client, binary, port)
        check_result(parse_rust_result(result))
        print("ok Python HostedStorage / Rust RemoteStorage")
    finally:
        await server.stop()
        for stream, connection, hosted in connections:
            await hosted.shutdown()
            await connection.close()
            await stream.close()
        await storage.shutdown()


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--rust-binary", type=Path, required=True)
    parser.add_argument("--mode", choices=["all", "rust-server", "python-server"], default="all")
    args = parser.parse_args()
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    if args.mode in ("all", "rust-server"):
        await rust_server(args.rust_binary)
    if args.mode in ("all", "python-server"):
        await python_server(args.rust_binary)


if __name__ == "__main__":
    asyncio.run(main())
