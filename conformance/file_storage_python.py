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


def sample_format(format_file_name, format_kind):
    from soil.encoding.json import CompactJsonEncoding, JsonEncoding
    from soil.storage.file import BinarySampleFileFormat, TextSampleFileFormat

    if format_kind == "binary":
        return (
            BinarySampleFileFormat(fileName=format_file_name)
            if format_file_name is not None
            else None
        )
    if format_kind == "binary-json":
        return BinarySampleFileFormat(
            valueEncoding=JsonEncoding(),
            fileName=format_file_name or "samples.bin",
        )
    if format_kind == "binary-compact-json":
        return BinarySampleFileFormat(
            valueEncoding=CompactJsonEncoding(),
            fileName=format_file_name or "samples.bin",
        )
    if format_kind == "text":
        return TextSampleFileFormat(
            valueEncoding=JsonEncoding(),
            fileName=format_file_name or "samples.txt",
        )
    if format_kind == "compact-text":
        return TextSampleFileFormat(
            valueEncoding=CompactJsonEncoding(),
            fileName=format_file_name or "samples.txt",
        )
    raise ValueError(f"unknown sample format {format_kind}")


async def python_write(
    directory, maximum_file_size=None, format_file_name=None, format_kind="binary"
):
    from soil.storage.file import FileStorage

    storage = FileStorage(
        directory,
        format=sample_format(format_file_name, format_kind),
        maximumFileSize=maximum_file_size,
    )
    await apply_operations(storage)


async def verify_python(
    directory, maximum_file_size=None, format_file_name=None, format_kind="binary"
):
    from soil.storage import InMemoryStorage
    from soil.storage.file import FileStorage

    reference = InMemoryStorage()
    try:
        await apply_operations(reference)
        storage = FileStorage(
            directory,
            format=sample_format(format_file_name, format_kind),
            maximumFileSize=maximum_file_size,
        )
        await verify_queries(storage, reference)
    finally:
        await reference.shutdown()


def run_rust(
    rust_cli,
    command,
    directory,
    maximum_file_size=None,
    format_file_name=None,
    format_kind=None,
):
    command_line = [str(rust_cli), command, str(directory)]
    if maximum_file_size is not None:
        command_line.append(str(maximum_file_size))
    if format_file_name is not None:
        assert maximum_file_size is not None
        command_line.append(format_file_name)
    if format_kind is not None:
        assert format_file_name is not None
        command_line.append(format_kind)
    result = subprocess.run(
        command_line,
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


def file_names(directory):
    return sorted(
        path.relative_to(directory).as_posix()
        for path in directory.rglob("*")
        if path.is_file()
    )


async def verify_format_exchange(
    root, rust_cli, label, format_file_name, format_kind
):
    python_directory = root / f"python-{label}"
    await python_write(
        python_directory,
        maximum_file_size=60,
        format_file_name=format_file_name,
        format_kind=format_kind,
    )
    run_rust(
        rust_cli,
        "verify",
        python_directory,
        maximum_file_size=60,
        format_file_name=format_file_name,
        format_kind=format_kind,
    )
    print(f"ok {format_kind} Python FileStorage / Rust FileStorage")

    rust_directory = root / f"rust-{label}"
    run_rust(
        rust_cli,
        "write",
        rust_directory,
        maximum_file_size=60,
        format_file_name=format_file_name,
        format_kind=format_kind,
    )
    await verify_python(
        rust_directory,
        maximum_file_size=60,
        format_file_name=format_file_name,
        format_kind=format_kind,
    )
    print(f"ok {format_kind} Rust FileStorage / Python FileStorage")

    python_files = file_names(python_directory)
    rust_files = file_names(rust_directory)
    assert rust_files == python_files, (rust_files, python_files)
    print(f"ok identical {format_kind} segmented files: {len(python_files)} files")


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

        python_segmented = root / "python-segmented"
        await python_write(python_segmented, maximum_file_size=60)
        run_rust(args.rust_cli, "verify", python_segmented, maximum_file_size=60)
        print("ok segmented Python FileStorage / Rust FileStorage")

        rust_segmented = root / "rust-segmented"
        run_rust(args.rust_cli, "write", rust_segmented, maximum_file_size=60)
        await verify_python(rust_segmented, maximum_file_size=60)
        print("ok segmented Rust FileStorage / Python FileStorage")

        python_files = file_names(python_segmented)
        rust_files = file_names(rust_segmented)
        assert any(
            Path(name).name.startswith("samples-") for name in python_files
        ), python_files
        assert rust_files == python_files, (rust_files, python_files)
        print(f"ok identical segmented files: {len(python_files)} files")

        python_custom = root / "python-custom-format"
        await python_write(
            python_custom,
            maximum_file_size=60,
            format_file_name="values.data.bin",
        )
        run_rust(
            args.rust_cli,
            "verify",
            python_custom,
            maximum_file_size=60,
            format_file_name="values.data.bin",
        )
        print("ok custom-format Python FileStorage / Rust FileStorage")

        rust_custom = root / "rust-custom-format"
        run_rust(
            args.rust_cli,
            "write",
            rust_custom,
            maximum_file_size=60,
            format_file_name="values.data.bin",
        )
        await verify_python(
            rust_custom,
            maximum_file_size=60,
            format_file_name="values.data.bin",
        )
        print("ok custom-format Rust FileStorage / Python FileStorage")

        python_custom_files = file_names(python_custom)
        rust_custom_files = file_names(rust_custom)
        assert any(
            Path(name).name.startswith("values.data-")
            for name in python_custom_files
        ), python_custom_files
        assert rust_custom_files == python_custom_files, (
            rust_custom_files,
            python_custom_files,
        )
        print(
            f"ok identical custom-format segmented files: {len(python_custom_files)} files"
        )

        await verify_format_exchange(
            root,
            args.rust_cli,
            "binary-json",
            "samples.bin",
            "binary-json",
        )
        await verify_format_exchange(
            root,
            args.rust_cli,
            "text",
            "samples.txt",
            "text",
        )
        await verify_format_exchange(
            root,
            args.rust_cli,
            "binary-compact-json",
            "samples.bin",
            "binary-compact-json",
        )
        await verify_format_exchange(
            root,
            args.rust_cli,
            "compact-text",
            "samples.txt",
            "compact-text",
        )


if __name__ == "__main__":
    asyncio.run(main())
