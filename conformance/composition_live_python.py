import argparse
import asyncio
import json
import sys
from pathlib import Path

EXPECTED = {
    "updates": [
        {"path": ["root", "device", "ready"], "values": [0]},
        {"path": ["root", "device", "resp"], "values": [1]},
        {"path": ["root", "device", "askResp"], "values": [7]},
        {"path": ["root", "device", "seen"], "values": [9]},
        {"path": ["root", "storage", "x"], "values": [2]},
    ],
    "stored": [2],
    "deleted": [],
    "seenCount": 1,
}


def value_tree(value):
    from soil.data import SampleTree, Timestamp, Value

    return SampleTree.ofValue(
        Value(value), Timestamp.fromTimeIntervalSince1970(value / 1_000_000)
    )


def values(tree):
    return [sample.value.value for sample in tree.samples]


def check_values(tree, expected):
    actual = values(tree)
    if actual != expected:
        raise AssertionError(f"value mismatch: actual {actual}, expected {expected}")


def check_result(actual):
    if actual != EXPECTED:
        raise AssertionError(f"result mismatch\nactual: {actual}\nexpected: {EXPECTED}")


def make_device():
    from soil.components import Distributor, Receiver, Requester, Subscriber

    class Device(Distributor, Receiver, Requester, Subscriber):
        def __init__(self):
            self.observable = None
            self.provider = None
            self.receiver = None

        def setObservable(self, observable):
            from soil.requests import CompletedRequest

            self.observable = observable
            if observable is not None:
                return observable.setReceiver(self)
            return CompletedRequest()

        async def getObservable(self):
            return self.observable

        def setProvider(self, provider):
            from soil.requests import CompletedRequest

            self.provider = provider
            return CompletedRequest()

        async def getProvider(self):
            return self.provider

        def setReceiver(self, receiver):
            from soil.requests import CompletedRequest

            self.receiver = receiver
            return CompletedRequest()

        async def getReceiver(self):
            return self.receiver

        def accept(self, tree, path=None):
            from soil.data import Path
            from soil.requests import AsyncRequest

            return AsyncRequest(self._accept(tree, Path() if path is None else path))

        async def _accept(self, tree, path):
            from soil.data import Path, SampleTree

            if len(path) != 1:
                return
            match path[0]:
                case "start":
                    await self.observable.include(Path.of("temp"), None).wait()
                    await self.distribute(value_tree(0), Path.of("ready")).wait()
                case "cmd":
                    await self.distribute(value_tree(1), Path.of("resp")).wait()
                case "ask":
                    result = await self.provider.tree(Path.of("x"))
                    await self.distribute(result, Path.of("askResp")).wait()
                case "temp":
                    sample = tree.samples[0]
                    await self.distribute(
                        SampleTree.ofValue(sample.value, sample.timestamp),
                        Path.of("seen"),
                    ).wait()

    return Device()


def make_collector():
    from soil.components import Receiver

    class Collector(Receiver):
        def __init__(self):
            self.updates = []
            self.condition = asyncio.Condition()

        def accept(self, tree, path=None):
            from soil.data import Path
            from soil.requests import AsyncRequest

            return AsyncRequest(self._accept(tree, Path() if path is None else path))

        async def _accept(self, tree, path):
            async with self.condition:
                self.updates.append((path, tree))
                self.condition.notify_all()

        async def wait_for(self, path):
            async with self.condition:
                try:
                    await asyncio.wait_for(
                        self.condition.wait_for(
                            lambda: any(
                                update_path == path for update_path, _ in self.updates
                            )
                        ),
                        timeout=5,
                    )
                except TimeoutError as error:
                    raise AssertionError(
                        f"missing update for {list(path)}; received {self.summary()}"
                    ) from error
                return next(
                    tree for update_path, tree in self.updates if update_path == path
                )

        def count(self, path):
            return sum(update_path == path for update_path, _ in self.updates)

        def summary(self):
            return [
                {"path": list(path), "values": values(tree)}
                for path, tree in self.updates
            ]

    return Collector()


async def connect(port):
    from soil.encoding.binary import BinaryEncoding
    from soil.framing import SyncByteLengthFraming
    from soil.interfaces.tcp import TcpSocketClient

    socket = await TcpSocketClient("127.0.0.1", port).connect()
    connection = await (
        await socket.apply(SyncByteLengthFraming())
    ).apply(BinaryEncoding())
    return socket, connection


async def run_controller(local, remote, collector):
    from soil.data import Path

    for path in [
        Path.of("root", "device", "ready"),
        Path.of("root", "device", "resp"),
        Path.of("root", "device", "askResp"),
        Path.of("root", "device", "seen"),
        Path.of("root", "storage"),
    ]:
        await remote.include(path, None).wait()
    await remote.tree(Path())
    await local.accept(value_tree(7), Path.of("root", "device", "x")).wait()

    await remote.accept(value_tree(0), Path.of("root", "device", "start")).wait()
    check_values(await collector.wait_for(Path.of("root", "device", "ready")), [0])

    await remote.accept(value_tree(0), Path.of("root", "device", "cmd")).wait()
    check_values(await collector.wait_for(Path.of("root", "device", "resp")), [1])

    await remote.accept(value_tree(0), Path.of("root", "device", "ask")).wait()
    check_values(await collector.wait_for(Path.of("root", "device", "askResp")), [7])

    await local.accept(value_tree(9), Path.of("root", "device", "temp")).wait()
    seen_path = Path.of("root", "device", "seen")
    check_values(await collector.wait_for(seen_path), [9])

    storage_path = Path.of("root", "storage", "x")
    await remote.accept(value_tree(2), storage_path).wait()
    check_values(await collector.wait_for(storage_path), [2])
    stored = await remote.tree(storage_path)
    await remote.delete(storage_path).wait()
    deleted = await remote.tree(storage_path)
    seen_count = collector.count(seen_path)
    if seen_count != 1:
        raise AssertionError(f"expected one seen update, got {seen_count}")
    return {
        "updates": collector.summary(),
        "stored": values(stored),
        "deleted": values(deleted),
        "seenCount": seen_count,
    }


async def run_python_controller(port):
    from soil.adapters import StoragePeer
    from soil.storage import InMemoryStorage, ObservingStorage

    socket, connection = await connect(port)
    backing = InMemoryStorage()
    local = ObservingStorage(backing)
    peer = await StoragePeer.create(local, connection)
    collector = make_collector()
    await peer.remote.setReceiver(collector)
    try:
        return await run_controller(local, peer.remote, collector)
    finally:
        await peer.shutdown()
        await local.shutdown()
        await backing.shutdown()
        await connection.close()
        await socket.close()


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
            raise AssertionError(f"Rust composition server did not start: {error.decode()}")
        port = int(address.rsplit(":", 1)[1])
        check_result(await run_python_controller(port))
        await asyncio.wait_for(process.wait(), timeout=15)
        if process.returncode != 0:
            error = await process.stderr.read()
            raise AssertionError(f"Rust composition server failed: {error.decode()}")
        print("ok Rust CompositeComponent / Python StoragePeer")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()
        error = await process.stderr.read()
        if error:
            print(error.decode(), file=sys.stderr)


async def run_rust_client(binary, port):
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "client",
        f"127.0.0.1:{port}",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
    except TimeoutError:
        process.terminate()
        await process.wait()
        raise
    if process.returncode != 0:
        raise AssertionError(f"Rust composition client failed: {stderr.decode()}")
    return json.loads(stdout)


async def python_server(binary):
    from soil.adapters import StoragePeer
    from soil.composition import CompositeComponent
    from soil.data import Path
    from soil.interfaces.tcp import TcpSocketServer
    from soil.storage import InMemoryStorage, ObservingStorage

    server = TcpSocketServer(host="127.0.0.1", port=0)
    contexts = []

    async def handle(stream):
        from soil.encoding.binary import BinaryEncoding
        from soil.framing import SyncByteLengthFraming

        connection = await (
            await stream.apply(SyncByteLengthFraming())
        ).apply(BinaryEncoding())
        composite = CompositeComponent()
        device = make_device()
        backing = InMemoryStorage()
        storage = ObservingStorage(backing)
        await composite.mount(Path.of("root", "storage"), storage)
        await composite.mount(Path.of("root", "device"), device, filtered=False)
        peer = await StoragePeer.create(composite, connection)
        await composite.setObservable(peer.remote)
        await composite.setProvider(peer.remote)
        contexts.append((stream, connection, peer, storage, backing))

    server.onConnection(handle)
    if not await server.start():
        raise AssertionError("Python composition server did not start")
    port = await server.waitForPort()
    try:
        check_result(await run_rust_client(binary, port))
        print("ok Python CompositeComponent / Rust StoragePeer")
    finally:
        await server.stop()
        for stream, connection, peer, storage, backing in contexts:
            await peer.shutdown()
            await storage.shutdown()
            await backing.shutdown()
            await connection.close()
            await stream.close()


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--rust-binary", type=Path, required=True)
    parser.add_argument(
        "--mode",
        choices=["all", "rust-server", "python-server"],
        default="all",
    )
    args = parser.parse_args()
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    if args.mode in ("all", "rust-server"):
        await rust_server(args.rust_binary)
    if args.mode in ("all", "python-server"):
        await python_server(args.rust_binary)


if __name__ == "__main__":
    asyncio.run(main())
