import argparse
import asyncio
import sys
from datetime import UTC, timedelta
from pathlib import Path

EPOCH = None
HANDLER_ERRORS = (AssertionError, LookupError, OSError, RuntimeError, TypeError, ValueError)


def time(value):
    from soil.data import Timestamp

    global EPOCH
    if EPOCH is None:
        EPOCH = Timestamp(1970, 1, 1, tzinfo=UTC)
    return EPOCH + timedelta(microseconds=value)


def value_tree(value):
    from soil.data import SampleTree, Value

    return SampleTree.ofValue(Value(value), time(value))


def values(tree):
    return [sample.value.value for sample in tree.samples]


def make_collector():
    from soil.components import Receiver
    from soil.data import Path as SoilPath
    from soil.requests import CompletedRequest

    class Collector(Receiver):
        def __init__(self):
            self.updates = asyncio.Queue()

        def accept(self, tree, path=None):
            self.updates.put_nowait((SoilPath() if path is None else path, tree))
            return CompletedRequest()

    return Collector()


async def next_update(collector):
    return await asyncio.wait_for(collector.updates.get(), timeout=5)


async def json_connection(socket):
    from soil.encoding.json import JsonEncoding
    from soil.framing import SyncByteLengthFraming

    frames = await socket.apply(SyncByteLengthFraming())
    connection = await frames.apply(JsonEncoding())
    return frames, connection


async def close_python(socket, frames, connection, remote):
    await remote.close()
    await connection.close()
    await frames.close()
    await socket.close()


async def run_python_observable_client(port):
    from soil.adapters import RemoteObservable
    from soil.data import Path as SoilPath
    from soil.interfaces.tcp import TcpSocketClient

    socket = await TcpSocketClient("127.0.0.1", port).connect()
    frames, connection = await json_connection(socket)
    remote = await RemoteObservable.create(connection)
    collector = make_collector()
    await remote.setReceiver(collector).wait()
    try:
        await remote.include(SoilPath.of("a"), None).wait()
        for expected in (42, 44):
            path, tree = await next_update(collector)
            assert list(path) == ["a", "b"], list(path)
            assert values(tree) == [expected], values(tree)
    finally:
        await close_python(socket, frames, connection, remote)


async def rust_observable_server(binary):
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "observable-server",
        "127.0.0.1:0",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        line = await asyncio.wait_for(process.stdout.readline(), timeout=10)
        address = line.decode().strip()
        if not address:
            error = await process.stderr.read()
            raise AssertionError(f"Rust observable server failed: {error.decode()}")
        port = int(address.rsplit(":", 1)[1])
        await run_python_observable_client(port)
        _, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Rust observable server failed: {stderr.decode()}")
        print("ok Rust HostedObservable / Python RemoteObservable over JSON TCP")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()


async def wait_until(condition, timeout=5):
    deadline = asyncio.get_running_loop().time() + timeout
    while not await condition():
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError("condition did not become ready")
        await asyncio.sleep(0)


async def python_observable_server(binary):
    from soil.adapters import HostedObservable
    from soil.data import Path as SoilPath
    from soil.interfaces.tcp import TcpSocketServer
    from soil.storage import InMemoryStorage, ObservingStorage

    storage = InMemoryStorage()
    observable = ObservingStorage(storage)
    server = TcpSocketServer(host="127.0.0.1", port=0)
    connections = []
    connected = asyncio.Event()
    done = asyncio.Event()
    errors = []

    async def handle(socket):
        try:
            frames, connection = await json_connection(socket)
            hosted = await HostedObservable.create(observable, connection)
            connections.append((socket, frames, connection, hosted))
            connected.set()
            await done.wait()
        except HANDLER_ERRORS as error:
            errors.append(error)
            connected.set()
            done.set()

    server.onConnection(handle)
    if not await server.start():
        raise AssertionError("Python observable server did not start")
    port = await server.waitForPort()
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "observable-client",
        f"127.0.0.1:{port}",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        await asyncio.wait_for(connected.wait(), timeout=10)
        if errors:
            raise errors[0]
        included = SoilPath.of("a", "b")
        await wait_until(lambda: observable.isSubscribed(included))
        await observable.accept(value_tree(1), SoilPath.of("outside"))
        await observable.accept(value_tree(42), included)
        await observable.accept(value_tree(99), SoilPath.of("outside"))
        await observable.accept(value_tree(44), included)
        _, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Rust observable client failed: {stderr.decode()}")
        done.set()
        await asyncio.sleep(0)
        if errors:
            raise errors[0]
        print("ok Python HostedObservable / Rust RemoteObservable over JSON TCP")
    finally:
        done.set()
        if process.returncode is None:
            process.terminate()
            await process.wait()
        await server.stop()
        for socket, frames, connection, hosted in connections:
            await hosted.close()
            await connection.close()
            await frames.close()
            await socket.close()
        await observable.shutdown()
        await storage.shutdown()


def batch_messages():
    from soil.data import Path as SoilPath
    from soil.messaging import Message

    return [
        Message.tree(
            value_tree(10),
            SoilPath.of("batch"),
            request=42,
            totalMessages=2,
        ),
        Message.tree(
            value_tree(11),
            SoilPath.of("batch", "child"),
            request=42,
            totalMessages=2,
        ),
    ]


def check_batch(path, tree):
    from soil.data import Path as SoilPath

    assert path == SoilPath.of("batch"), list(path)
    assert tree.totalNumberOfSamples == 2, tree
    assert values(tree) == [10], values(tree)
    assert values(tree.children["child"]) == [11], values(tree.children["child"])


async def run_python_data(socket, frames, connection, own_role, own_value, other_role, other_value):
    from soil.adapters import RemoteDataConnection
    from soil.data import Path as SoilPath

    collector = make_collector()
    remote = await RemoteDataConnection.create(
        connection,
        receiver=collector,
        batchTimeout=1,
    )
    try:
        await remote.accept(
            value_tree(own_value), SoilPath.of("hello", own_role)
        ).wait()
        while True:
            path, tree = await next_update(collector)
            if path == SoilPath.of("hello", other_role):
                assert values(tree) == [other_value], values(tree)
                for message in batch_messages():
                    await remote.connection.send(message).wait()
            elif path == SoilPath.of("batch"):
                check_batch(path, tree)
                return
            else:
                raise AssertionError(f"unexpected data update at {list(path)}")
    finally:
        await close_python(socket, frames, connection, remote)


async def run_python_data_client(port):
    from soil.interfaces.tcp import TcpSocketClient

    socket = await TcpSocketClient("127.0.0.1", port).connect()
    frames, connection = await json_connection(socket)
    await run_python_data(socket, frames, connection, "python", 2, "rust", 1)


async def rust_data_server(binary):
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "data-server",
        "127.0.0.1:0",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        line = await asyncio.wait_for(process.stdout.readline(), timeout=10)
        address = line.decode().strip()
        if not address:
            error = await process.stderr.read()
            raise AssertionError(f"Rust data server failed: {error.decode()}")
        port = int(address.rsplit(":", 1)[1])
        await run_python_data_client(port)
        _, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Rust data server failed: {stderr.decode()}")
        print("ok Rust RemoteDataConnection / Python RemoteDataConnection")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()


async def python_data_server(binary):
    from soil.interfaces.tcp import TcpSocketServer

    server = TcpSocketServer(host="127.0.0.1", port=0)
    done = asyncio.Event()
    errors = []

    async def handle(socket):
        try:
            frames, connection = await json_connection(socket)
            await run_python_data(socket, frames, connection, "python", 2, "rust", 1)
        except HANDLER_ERRORS as error:
            errors.append(error)
        finally:
            done.set()

    server.onConnection(handle)
    if not await server.start():
        raise AssertionError("Python data server did not start")
    port = await server.waitForPort()
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "data-client",
        f"127.0.0.1:{port}",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Rust data client failed: {stderr.decode()}")
        await asyncio.wait_for(done.wait(), timeout=5)
        if errors:
            raise errors[0]
        print("ok Python RemoteDataConnection / Rust RemoteDataConnection")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()
        await server.stop()


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--rust-binary", type=Path, required=True)
    args = parser.parse_args()
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    await rust_observable_server(args.rust_binary)
    await python_observable_server(args.rust_binary)
    await rust_data_server(args.rust_binary)
    await python_data_server(args.rust_binary)


if __name__ == "__main__":
    asyncio.run(main())
