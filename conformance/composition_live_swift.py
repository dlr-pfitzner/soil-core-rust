import argparse
import json
import subprocess
from pathlib import Path

from java_interop import process_error, read_line, stop_process
from swift_benchmark import SwiftRunner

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


def check_result(result):
    lines = result.stdout.strip().splitlines()
    if len(lines) != 1:
        raise AssertionError(f"unexpected Swift output: {result.stdout}")
    actual = json.loads(lines[0])
    if actual != EXPECTED:
        raise AssertionError(f"result mismatch\nactual: {actual}\nexpected: {EXPECTED}")


def rust_server(rust_binary, runner):
    process = subprocess.Popen(
        [str(rust_binary), "serve", "127.0.0.1:0"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        address = read_line(process)
        port = int(address.rsplit(":", 1)[1])
        result = runner.run(str(port), timeout=60)
        check_result(result)
        process.wait(timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Rust composition server failed: {process_error(process)}")
        print("ok Rust CompositeComponent / Swift conformance peer")
    finally:
        stop_process(process)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--swift-core", type=Path, required=True)
    parser.add_argument("--rust-binary", type=Path, required=True)
    parser.add_argument("--configuration", choices=("debug", "release"), default="debug")
    args = parser.parse_args()
    runner = SwiftRunner(
        args.swift_core,
        configuration=args.configuration,
        executable_name="SoilSwiftComposition",
    )
    try:
        runner.build()
        rust_server(args.rust_binary, runner)
    finally:
        runner.close()


if __name__ == "__main__":
    main()
