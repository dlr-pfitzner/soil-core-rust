import argparse
import asyncio
import subprocess
import sys
import tempfile
from pathlib import Path


def time(seconds):
    from soil.data import Timestamp

    return Timestamp.fromTimeIntervalSince1970(seconds)


def scenario():
    from soil.data import Sample, SampleTree, Value

    samples = [
        Sample(Value(None), time(1000)),
        Sample(Value(-5), time(1001)),
        Sample(Value(1.5), time(1002)),
        Sample(Value("two\nlines 🌱"), time(1003)),
        Sample(Value(b"\x00\xff"), time(1004)),
        Sample(Value.path("a", "b"), time(1005)),
        Sample(Value([Value(1), Value("x")]), time(1006)),
        Sample(Value({"b": Value(2), "a": Value([])}), time(1007)),
    ]
    children = {
        "A": SampleTree.ofValue(Value(100), time(1001)),
        "Grüße 🌱": SampleTree.ofValue(Value("child"), time(1002)),
        "": SampleTree.ofValue(Value(102), time(1003)),
        "samples.bin": SampleTree.ofValue(Value(103), time(1004)),
        "nested": SampleTree(
            children={
                "a/b": SampleTree.ofValue(Value.path("x", "y"), time(1005)),
            }
        ),
    }
    return SampleTree(samples, children)


async def apply_operations(storage):
    from soil.data import Path, SampleTree, Value

    root = Path.of("root")
    await storage.accept(scenario(), root).wait()
    await storage.accept(
        SampleTree.ofValue(Value("newest"), time(2000)), root
    ).wait()
    await storage.accept(
        SampleTree.ofValue(Value("backfill"), time(1002.5)), root
    ).wait()
    await storage.accept(
        SampleTree.ofValue(Value(999), time(1002)), root
    ).wait()
    await storage.accept(
        SampleTree.ofValue(Value(101), time(2001)), Path.of("root", "A")
    ).wait()
    await storage.delete(
        root,
        start=time(1001),
        end=time(1004),
        depth=0,
        count=1,
    ).wait()
    await storage.delete(Path.of("root", "samples.bin")).wait()


def queries():
    from soil.data import Path

    root = Path.of("root")
    return [
        (root, None, None, None, None),
        (root, time(1001), time(1005), 0, 2),
        (root, time(2002), time(1001), 1, 1),
        (root, None, None, 1, 0),
    ]


def pruned(tree):
    from soil.data import SampleTree

    children = {
        name: pruned(child) for name, child in tree.children.items()
    }
    return SampleTree(
        tree.samples,
        {
            name: child
            for name, child in children.items()
            if child.samples or child.children
        },
    )


async def verify_queries(storage, reference):
    for index, (path, start, end, depth, count) in enumerate(queries()):
        actual = await storage.tree(path, start, end, depth, count)
        expected = await reference.tree(path, start, end, depth, count)
        if pruned(actual) != pruned(expected):
            raise AssertionError(f"query {index} differs: {actual} != {expected}")


async def python_write(directory):
    from soil.storage.file import FileStorage

    storage = FileStorage(directory, maximumFileSize=None)
    await apply_operations(storage)


async def verify_python(directory):
    from soil.storage import InMemoryStorage
    from soil.storage.file import FileStorage

    reference = InMemoryStorage()
    try:
        await apply_operations(reference)
        storage = FileStorage(directory, maximumFileSize=None)
        await verify_queries(storage, reference)
    finally:
        await reference.shutdown()


def run_rust(rust_cli, command, directory):
    result = subprocess.run(
        [str(rust_cli), command, str(directory)],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"Rust {command} failed: {result.stderr}\n{result.stdout}"
        )
    print(result.stdout.strip())


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--rust-cli", type=Path, required=True)
    args = parser.parse_args()
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        python_directory = root / "python-write"
        await python_write(python_directory)
        run_rust(args.rust_cli, "verify", python_directory)
        print("ok Python FileStorage / Rust FileStorage")

        rust_directory = root / "rust-write"
        run_rust(args.rust_cli, "write", rust_directory)
        await verify_python(rust_directory)
        print("ok Rust FileStorage / Python FileStorage")


if __name__ == "__main__":
    asyncio.run(main())
