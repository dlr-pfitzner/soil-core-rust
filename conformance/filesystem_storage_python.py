import argparse
import asyncio
import json
import subprocess
import sys
import tempfile
from datetime import UTC, timedelta
from pathlib import Path

BASE = 1_700_000_000_000_000
EPOCH = None


def time(offset):
    from soil.data import Timestamp

    global EPOCH
    if EPOCH is None:
        EPOCH = Timestamp(1970, 1, 1, tzinfo=UTC)
    return EPOCH + timedelta(microseconds=BASE + offset)


def storage_for(directory, escaped):
    from soil.storage.file import (
        EscapedDirectoryNaming,
        FileSystemStorage,
        PlainDirectoryNaming,
    )

    naming = (
        EscapedDirectoryNaming(preserveExtension=True)
        if escaped
        else PlainDirectoryNaming()
    )
    return FileSystemStorage(directory, naming=naming)


async def put(storage, path, value, offset):
    from soil.data import Path as SoilPath
    from soil.data import SampleTree, Value

    await storage.accept(
        SampleTree.ofValue(Value(value), time(offset)), SoilPath(path)
    ).wait()


def write_existing(directory, name, content, offset):
    path = directory / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    modified = (BASE + offset) * 1_000
    import os

    os.utime(path, ns=(modified, modified))


async def apply_operations(storage, directory, escaped):
    from soil.data import Path as SoilPath

    if escaped:
        values = [
            ("Config.json", "x"),
            ("a.tar.gz", b"x"),
            ("Photo.PNG", b"x"),
            ("v1.2", 1),
            ("Name", "n"),
            (".hidden", 1),
            ("a.", 2),
            ("", 3),
        ]
        for index, (component, value) in enumerate(values):
            await put(storage, ["d.x", component], value, 1_000_000 + index)
        return

    await put(storage, ["room", "temperature"], 21.5, 1)
    await put(storage, ["room", "name"], "Living room", 2)
    await put(storage, ["room", "light"], 1, 3)
    await put(storage, ["room", "nothing"], None, 4)
    await put(storage, ["room", "photo"], b"\x00\xff", 5)
    await put(storage, ["room", "config.json"], '{"a":1}', 6)
    await put(storage, ["room", "README"], b"readme", 7)
    await put(storage, ["mutable"], 1, 8)
    await put(storage, ["mutable"], "new", 9)
    await put(storage, ["obsolete"], 9, 10)
    await put(storage, ["room", "temperature"], 20.0, 0)
    await put(storage, ["room", "temperature"], 23.5, 11)
    await storage.delete(SoilPath.of("obsolete")).wait()
    write_existing(directory, "existing/count.int", b" 7\n", 12)
    write_existing(directory, "existing/config.json", b'{"a":1}', 13)
    write_existing(directory, "existing/photo.png", b"\x89PNG", 14)
    write_existing(directory, ".hidden", b"ignored", 15)


def timestamp_micros(timestamp):
    from soil.data import Timestamp

    global EPOCH
    if EPOCH is None:
        EPOCH = Timestamp(1970, 1, 1, tzinfo=UTC)
    delta = timestamp - EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def value_data(value):
    raw = value.value
    if raw is None:
        return "null", None
    if isinstance(raw, int):
        return "integer", raw
    if isinstance(raw, float):
        return "double", raw
    if isinstance(raw, str):
        return "string", raw
    if isinstance(raw, bytes):
        return "data", raw.hex()
    raise AssertionError(f"unsupported value {raw!r}")


async def python_dump(directory, escaped):
    storage = storage_for(directory, escaped)
    tree = await storage.tree()
    entries = []

    def flatten(current, prefix):
        for sample in current.samples:
            kind, value = value_data(sample.value)
            entries.append(
                {
                    "path": prefix,
                    "type": kind,
                    "value": value,
                    "timestamp": timestamp_micros(sample.timestamp),
                }
            )
        for name, child in current.children.items():
            flatten(child, [*prefix, name])

    flatten(tree, [])
    entries.sort(key=lambda entry: entry["path"])
    return entries


def run_rust(rust_cli, command, directory, escaped):
    result = subprocess.run(
        [
            str(rust_cli),
            command,
            str(directory),
            "escaped" if escaped else "plain",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"Rust {command} failed: {result.stderr}\n{result.stdout}"
        )
    if command == "dump":
        return json.loads(result.stdout)
    return None


def file_state(directory):
    return {
        path.relative_to(directory).as_posix(): (
            path.read_bytes(),
            path.stat().st_mtime_ns,
        )
        for path in directory.rglob("*")
        if path.is_file()
    }


async def verify_mode(root, rust_cli, escaped):
    label = "escaped" if escaped else "plain"
    python_directory = root / f"python-{label}"
    rust_directory = root / f"rust-{label}"
    python_storage = storage_for(python_directory, escaped)
    await apply_operations(python_storage, python_directory, escaped)
    run_rust(rust_cli, "write", rust_directory, escaped)

    expected_python = await python_dump(python_directory, escaped)
    rust_reads_python = run_rust(rust_cli, "dump", python_directory, escaped)
    expected_rust = run_rust(rust_cli, "dump", rust_directory, escaped)
    python_reads_rust = await python_dump(rust_directory, escaped)
    assert rust_reads_python == expected_python, (
        rust_reads_python,
        expected_python,
    )
    assert python_reads_rust == expected_rust, (
        python_reads_rust,
        expected_rust,
    )
    assert expected_rust == expected_python, (expected_rust, expected_python)
    python_files = file_state(python_directory)
    rust_files = file_state(rust_directory)
    assert rust_files == python_files, (rust_files, python_files)
    print(
        f"ok {label} FileSystemStorage trees and {len(python_files)} files "
        "match in both directions"
    )


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--rust-cli", type=Path, required=True)
    args = parser.parse_args()
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        await verify_mode(root, args.rust_cli, False)
        await verify_mode(root, args.rust_cli, True)


if __name__ == "__main__":
    asyncio.run(main())
