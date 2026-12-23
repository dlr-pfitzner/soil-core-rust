import argparse
import asyncio
import json
import sys
from pathlib import Path

EXPECTED = {
    "updates": [
        {"path": ["a", "x"], "values": [1]},
        {"path": ["a", "x", "deep"], "values": [3]},
    ],
    "response": [1, 0],
    "stored": [5],
}


async def settle():
    await asyncio.sleep(0.05)


def value_tree(value):
    from soil.data import SampleTree, Timestamp, Value

    return SampleTree.ofValue(
        Value(value), Timestamp.fromTimeIntervalSince1970(value / 1_000_000)
    )


def values(tree):
    return [sample.value.value for sample in tree.samples]


def result_data(updates, response, stored):
    return {
        "updates": [
            {"path": list(path), "values": values(tree)} for path, tree in updates
        ],
        "response": values(response),
        "stored": values(stored),
    }


def check_result(actual):
    if actual != EXPECTED:
        raise AssertionError(f"result mismatch\nactual: {actual}\nexpected: {EXPECTED}")


async def connect(port):
    from soil.adapters import RemoteObservableStorage
    from soil.encoding.binary import BinaryEncoding
    from soil.framing import SyncByteLengthFraming
    from soil.interfaces.tcp import TcpSocketClient

    socket = await TcpSocketClient("127.0.0.1", port).connect()
    connection = await (
        await socket.apply(SyncByteLengthFraming())
    ).apply(BinaryEncoding())
    remote = await RemoteObservableStorage.create(connection)
    return socket, connection, remote


def make_collector():
    from soil.components import Receiver
    from soil.data import Path
    from soil.requests import CompletedRequest

    class Collector(Receiver):
        def __init__(self):
            self.updates = []

        def accept(self, tree, path=None):
            self.updates.append((Path() if path is None else path, tree))
            return CompletedRequest()

    return Collector()


async def run_python_client(port):
    from soil.data import Path

    socket, connection, remote = await connect(port)
    collector = make_collector()
    await remote.setReceiver(collector)
    try:
        included = Path.of("a")
        excluded = Path.of("a", "x")
        await remote.accept(value_tree(0), excluded).wait()
        await settle()
        await remote.include(included, None).wait()
        await settle()
        await remote.accept(value_tree(1), excluded).wait()
        await settle()
        await remote.accept(value_tree(2), Path.of("outside")).wait()
        await settle()
        await remote.accept(value_tree(3), Path.of("a", "x", "deep")).wait()
        await settle()
        response = await remote.tree(excluded)
        await remote.delete(excluded).wait()
        await settle()
        await remote.exclude(excluded, None).wait()
        await settle()
        await remote.accept(value_tree(4), excluded).wait()
        await settle()
        await remote.deleteRules(included, None).wait()
        await settle()
        await remote.accept(value_tree(5), Path.of("a", "y")).wait()
        await settle()
        stored = await remote.tree(Path.of("a", "y"))
        return result_data(collector.updates, response, stored)
    finally:
        await remote.close()
        await connection.close()
        await socket.close()


async def run_python_multi_client(port):
    from soil.data import Path

    first_socket, first_connection, first = await connect(port)
    second_socket, second_connection, second = await connect(port)
    first_collector = make_collector()
    second_collector = make_collector()
    await first.setReceiver(first_collector)
    await second.setReceiver(second_collector)
    await settle()
    try:
        x = Path.of("x")
        y = Path.of("y")
        await first.include(x, None).wait()
        await second.include(y, None).wait()
        await settle()
        await first.accept(value_tree(1), x).wait()
        await second.accept(value_tree(2), y).wait()
        await settle()
        await first.deleteRules(x, None).wait()
        await second.include(x, None).wait()
        await settle()
        await second.accept(value_tree(3), x).wait()
        await settle()
        actual = {
            "first": [
                {"path": list(path), "values": values(tree)}
                for path, tree in first_collector.updates
            ],
            "second": [
                {"path": list(path), "values": values(tree)}
                for path, tree in second_collector.updates
            ],
        }
        expected = {
            "first": [{"path": ["x"], "values": [1]}],
            "second": [
                {"path": ["y"], "values": [2]},
                {"path": ["x"], "values": [3]},
            ],
        }
        if actual != expected:
            raise AssertionError(
                f"multi-client mismatch\nactual: {actual}\nexpected: {expected}"
            )
    finally:
        await first.close()
        await second.close()
        await first_connection.close()
        await second_connection.close()
        await first_socket.close()
        await second_socket.close()


async def rust_server(binary):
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
        check_result(await run_python_client(port))
        await process.wait()
        if process.returncode != 0:
            error = await process.stderr.read()
            raise AssertionError(f"Rust server failed: {error.decode()}")
        print("ok Rust HostedObservableStorage / Python RemoteObservableStorage")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()


async def rust_multi_server(binary):
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "serve-multi",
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
        await run_python_multi_client(port)
        await process.wait()
        if process.returncode != 0:
            error = await process.stderr.read()
            raise AssertionError(f"Rust server failed: {error.decode()}")
        print("ok Rust HostedObservableStorage / two Python subscribers")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()


async def run_rust_client(binary, port):
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "client",
        f"127.0.0.1:{port}",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
    except TimeoutError:
        process.terminate()
        await process.wait()
        raise
    if process.returncode != 0:
        raise AssertionError(f"Rust client failed: {stderr.decode()}")
    return json.loads(stdout)


async def python_server(binary):
    from soil.adapters import HostedObservableStorage
    from soil.encoding.binary import BinaryEncoding
    from soil.framing import SyncByteLengthFraming
    from soil.interfaces.tcp import TcpSocketServer
    from soil.storage import InMemoryStorage, ObservingStorage

    storage = InMemoryStorage()
    server = TcpSocketServer(host="127.0.0.1", port=0)
    connections = []

    async def handle(stream):
        connection = await (
            await stream.apply(SyncByteLengthFraming())
        ).apply(BinaryEncoding())
        observable = ObservingStorage(storage)
        hosted = await HostedObservableStorage.create(observable, connection)
        connections.append((stream, connection, hosted, observable))

    server.onConnection(handle)
    if not await server.start():
        raise AssertionError("Python server did not start")
    port = await server.waitForPort()
    try:
        check_result(await run_rust_client(binary, port))
        print("ok Python HostedObservableStorage / Rust RemoteObservableStorage")
    finally:
        await server.stop()
        for stream, connection, hosted, observable in connections:
            await hosted.shutdown()
            await observable.shutdown()
            await connection.close()
            await stream.close()
        await storage.shutdown()


async def start_subscription_reconnect_server(port, storage):
    from soil.adapters import HostedObservableStorage
    from soil.encoding.binary import BinaryEncoding
    from soil.framing import SyncByteLengthFraming
    from soil.interfaces.tcp import TcpSocketServer
    from soil.storage import ObservingStorage

    server = TcpSocketServer(host="127.0.0.1", port=port)
    connections = []

    async def handle(stream):
        connection = await (
            await stream.apply(SyncByteLengthFraming())
        ).apply(BinaryEncoding())
        observable = ObservingStorage(storage)
        hosted = await HostedObservableStorage.create(observable, connection)
        connections.append((stream, connection, hosted, observable))

    server.onConnection(handle)
    if not await server.start():
        raise AssertionError("Python subscription reconnect server did not start")
    return server, connections, await server.waitForPort()


async def stop_subscription_reconnect_server(server, connections):
    await server.stop()
    for stream, connection, hosted, observable in connections:
        await hosted.shutdown()
        await observable.shutdown()
        await connection.close()
        await stream.close()


async def python_subscription_reconnect_server(binary):
    from soil.storage import InMemoryStorage

    storage = InMemoryStorage()
    server, connections, port = await start_subscription_reconnect_server(0, storage)
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "reconnect-client",
        f"127.0.0.1:{port}",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        initial_line = await asyncio.wait_for(process.stdout.readline(), timeout=15)
        if not initial_line:
            error = await process.stderr.read()
            raise AssertionError(f"Rust subscription reconnect client did not start: {error.decode()}")
        initial = json.loads(initial_line)
        expected_initial = {
            "updates": [{"path": ["a", "x"], "values": [1]}],
        }
        if initial != expected_initial:
            raise AssertionError(f"unexpected initial subscription result: {initial}")

        await stop_subscription_reconnect_server(server, connections)
        await asyncio.sleep(0.1)
        server, connections, restarted_port = await start_subscription_reconnect_server(
            port, storage
        )
        if restarted_port != port:
            raise AssertionError("Python subscription reconnect server changed its port")

        process.stdin.write(b"next\n")
        await process.stdin.drain()
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
        if process.returncode != 0:
            raise AssertionError(f"Rust subscription reconnect client failed: {stderr.decode()}")
        lines = stdout.strip().splitlines()
        if len(lines) != 1:
            raise AssertionError(f"unexpected Rust subscription output: {stdout.decode()}")
        result = json.loads(lines[0])
        expected = {
            "updates": [
                {"path": ["a", "x"], "values": [1]},
                {"path": ["a", "x"], "values": [2]},
            ],
            "stored": [2, 1],
        }
        if result != expected:
            raise AssertionError(
                f"subscription reconnect mismatch\nactual: {result}\nexpected: {expected}"
            )
        print("ok Python HostedObservableStorage / Rust ReconnectingConnection")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()
        await stop_subscription_reconnect_server(server, connections)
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
        await rust_multi_server(args.rust_binary)
    if args.mode in ("all", "python-server"):
        await python_server(args.rust_binary)
    if args.mode in ("all", "python-server", "reconnect"):
        await python_subscription_reconnect_server(args.rust_binary)


if __name__ == "__main__":
    asyncio.run(main())
