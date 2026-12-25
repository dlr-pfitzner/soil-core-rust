import argparse
import asyncio
import sys
from pathlib import Path

from storage_live_python import (
    check_result,
    parse_rust_result,
    run_rust_client,
    scenario_tree,
    tree_data,
)


async def read_python_until(remote, path, expected):
    deadline = asyncio.get_running_loop().time() + 15
    while True:
        tree = await remote.tree(path)
        actual = tree.totalNumberOfSamples
        if actual == expected:
            return tree
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(
                f"timed out waiting for {expected} samples, got {actual}"
            )
        await asyncio.sleep(0)


async def run_python_client(port):
    from soil.adapters import RemoteStorage
    from soil.data import Path
    from soil.encoding.json import JsonEncoding
    from soil.interfaces.websocket import WebSocketClient

    client = WebSocketClient(host="127.0.0.1", port=port)
    frame_connection = await client.connect()
    connection = await frame_connection.apply(JsonEncoding())
    remote = await RemoteStorage.create(connection, requestTimeout=2)
    try:
        path = Path.of("interop")
        await remote.accept(scenario_tree(), path).wait()
        first = await read_python_until(remote, path, 3)
        await remote.delete(path).wait()
        second = await read_python_until(remote, path, 0)
        return tree_data(first), second.totalNumberOfSamples
    finally:
        await remote.close()
        await connection.close()
        await frame_connection.close()


async def rust_server_python(binary):
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "websocket-serve",
        "127.0.0.1:0",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        line = await asyncio.wait_for(process.stdout.readline(), timeout=10)
        address = line.decode().strip()
        if not address:
            error = await process.stderr.read()
            raise AssertionError(
                f"Rust WebSocket server did not start: {error.decode()}"
            )
        port = int(address.rsplit(":", 1)[1])
        check_result(await asyncio.wait_for(run_python_client(port), timeout=30))
        await asyncio.wait_for(process.wait(), timeout=10)
        if process.returncode != 0:
            error = await process.stderr.read()
            raise AssertionError(f"Rust WebSocket server failed: {error.decode()}")
        print("ok Rust HostedStorage / Python RemoteStorage over WebSocket")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()


async def python_server(binary):
    from soil.adapters import HostedStorage
    from soil.encoding.json import JsonEncoding
    from soil.interfaces.websocket import WebSocketServer
    from soil.storage import InMemoryStorage

    storage = InMemoryStorage()
    server = WebSocketServer(host="127.0.0.1", port=0)
    connections = []

    async def handle(frame_connection):
        connection = await frame_connection.apply(JsonEncoding())
        hosted = await HostedStorage.create(
            storage, connection, samplesPerMessage=64
        )
        connections.append((frame_connection, connection, hosted))

    server.onConnection(handle)
    if not await server.serve():
        raise AssertionError("Python WebSocket server did not start")
    try:
        result = await asyncio.wait_for(
            asyncio.to_thread(run_rust_client, binary, server.port, "websocket-client"),
            timeout=40,
        )
        check_result(parse_rust_result(result))
        print("ok Python HostedStorage / Rust RemoteStorage over WebSocket")
    finally:
        for frame_connection, connection, hosted in connections:
            await hosted.shutdown()
            await connection.close()
            await frame_connection.close()
        await server.close()
        await storage.shutdown()


async def run_python_mode(binary):
    await rust_server_python(binary)
    await python_server(binary)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rust-binary", type=Path, required=True)
    parser.add_argument("--python-core", type=Path)
    args = parser.parse_args()
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    asyncio.run(run_python_mode(args.rust_binary))


if __name__ == "__main__":
    main()
