import argparse
import asyncio
import sys
import tempfile
from pathlib import Path

from storage_live_python import check_result, connect, scenario_tree, tree_data


async def write(port):
    from soil.data import Path

    socket, connection, remote = await connect(port)
    try:
        await remote.accept(scenario_tree(), Path.of("interop")).wait()
    finally:
        await remote.close()
        await connection.close()
        await socket.close()


async def read_and_delete(port):
    from soil.data import Path

    socket, connection, remote = await connect(port)
    try:
        path = Path.of("interop")
        first = await remote.tree(path)
        await remote.delete(path).wait()
        second = await remote.tree(path)
        check_result((tree_data(first), second.totalNumberOfSamples))
    finally:
        await remote.close()
        await connection.close()
        await socket.close()


async def start_server(binary, directory):
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "serve-persistent",
        "127.0.0.1:0",
        str(directory),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    address = (await process.stdout.readline()).decode().strip()
    if not address:
        error = await process.stderr.read()
        raise AssertionError(f"Rust persistent server did not start: {error.decode()}")
    return process, int(address.rsplit(":", 1)[1])


async def stop_server(process):
    try:
        await asyncio.wait_for(process.wait(), timeout=5)
    except TimeoutError:
        process.terminate()
        await process.wait()
        raise
    if process.returncode != 0:
        error = await process.stderr.read()
        raise AssertionError(f"Rust persistent server failed: {error.decode()}")


async def run_phase(binary, directory, operation):
    process, port = await start_server(binary, directory)
    try:
        await operation(port)
        await stop_server(process)
    except BaseException:
        if process.returncode is None:
            process.terminate()
            await process.wait()
        raise


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--rust-binary", type=Path, required=True)
    args = parser.parse_args()
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    with tempfile.TemporaryDirectory() as directory:
        await run_phase(args.rust_binary, directory, write)
        await run_phase(args.rust_binary, directory, read_and_delete)
    print("ok persistent Rust HostedStorage / Python RemoteStorage across restart")


if __name__ == "__main__":
    asyncio.run(main())
