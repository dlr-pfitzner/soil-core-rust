import argparse
import asyncio
import subprocess
import sys
from pathlib import Path

from java_interop import (
    JAVA_MAIN,
    JavaRunner,
    parse_client_result,
    read_line,
    stop_process,
)
from storage_live_python import (
    check_result,
    parse_rust_result,
    run_rust_client,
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
    from soil.encoding.binary import BinaryEncoding
    from soil.interfaces.udp import UdpSocket

    socket = UdpSocket(0, localHost="127.0.0.1")
    await socket.ready()
    frame_connection = socket.connect("127.0.0.1", port)
    connection = await frame_connection.apply(BinaryEncoding())
    remote = await RemoteStorage.create(connection, requestTimeout=2)
    try:
        path = Path.of("interop")
        from storage_live_python import scenario_tree

        await remote.accept(scenario_tree(), path).wait()
        first = await read_python_until(remote, path, 3)
        await remote.delete(path).wait()
        second = await read_python_until(remote, path, 0)
        return tree_data(first), second.totalNumberOfSamples
    finally:
        await remote.close()
        await connection.close()
        await frame_connection.close()
        socket.close()


async def rust_server_python(binary):
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "udp-serve",
        "127.0.0.1:0",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        line = await asyncio.wait_for(process.stdout.readline(), timeout=10)
        address = line.decode().strip()
        if not address:
            error = await process.stderr.read()
            raise AssertionError(f"Rust UDP server did not start: {error.decode()}")
        port = int(address.rsplit(":", 1)[1])
        check_result(await run_python_client(port))
        print("ok Rust HostedStorage / Python RemoteStorage over UDP")
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()


async def python_server(binary):
    from soil.adapters import HostedStorage
    from soil.encoding.binary import BinaryEncoding
    from soil.interfaces.udp import UdpSocket
    from soil.storage import InMemoryStorage

    storage = InMemoryStorage()
    socket = UdpSocket(0, localHost="127.0.0.1")
    await socket.ready()
    connections = []

    async def handle(frame_connection):
        connection = await frame_connection.apply(BinaryEncoding())
        hosted = await HostedStorage.create(
            storage, connection, samplesPerMessage=64
        )
        connections.append((frame_connection, connection, hosted))

    socket.onConnection(handle)
    port = socket._transport.get_extra_info("sockname")[1]
    try:
        result = await asyncio.to_thread(
            run_rust_client, binary, port, "udp-client"
        )
        check_result(parse_rust_result(result))
        print("ok Python HostedStorage / Rust RemoteStorage over UDP")
    finally:
        for frame_connection, connection, hosted in connections:
            await hosted.shutdown()
            await connection.close()
            await frame_connection.close()
        socket.close()
        await storage.shutdown()


async def run_python_mode(binary):
    await rust_server_python(binary)
    await python_server(binary)


def rust_server_java(binary, runner):
    process = subprocess.Popen(
        [str(binary), "udp-serve", "127.0.0.1:0"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        address = read_line(process)
        port = int(address.rsplit(":", 1)[1])
        result = runner.run("udp-client", str(port), timeout=60)
        parse_client_result(result)
        print("ok Rust HostedStorage / Java RemoteStorage over UDP")
    finally:
        stop_process(process)


def java_server_rust(binary, runner):
    process = subprocess.Popen(
        runner.command_as(JAVA_MAIN, "udp-server"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        port = int(read_line(process))
        result = run_rust_client(binary, port, "udp-client")
        check_result(parse_rust_result(result))
        print("ok Java HostedStorage / Rust RemoteStorage over UDP")
    finally:
        stop_process(process)


def run_java_mode(binary, java_core):
    runner = JavaRunner(java_core)
    try:
        runner.build()
        rust_server_java(binary, runner)
        java_server_rust(binary, runner)
    finally:
        runner.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rust-binary", type=Path, required=True)
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--java-core", type=Path)
    parser.add_argument("--mode", choices=("all", "python", "java"), default="all")
    args = parser.parse_args()
    if args.mode in ("all", "java") and args.java_core is None:
        parser.error("--java-core is required for Java and all modes")
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    if args.mode in ("all", "python"):
        asyncio.run(run_python_mode(args.rust_binary))
    if args.mode in ("all", "java"):
        run_java_mode(args.rust_binary, args.java_core)


if __name__ == "__main__":
    main()
