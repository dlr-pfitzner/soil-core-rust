import argparse
import json
import subprocess
from pathlib import Path

from java_interop import JavaRunner, process_error, read_line, stop_process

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
    if result.returncode != 0:
        raise AssertionError(f"Java composition client failed: {result.stderr}")
    lines = result.stdout.strip().splitlines()
    if len(lines) != 1:
        raise AssertionError(f"unexpected Java output: {result.stdout}")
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
        result = runner.run("composition-client", str(port), timeout=60)
        check_result(result)
        process.wait(timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Rust composition server failed: {process_error(process)}")
        print("ok Rust CompositeComponent / Java conformance peer")
    finally:
        stop_process(process)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--java-core", type=Path, required=True)
    parser.add_argument("--rust-binary", type=Path, required=True)
    args = parser.parse_args()
    runner = JavaRunner(args.java_core)
    try:
        runner.build()
        rust_server(args.rust_binary, runner)
    finally:
        runner.close()


if __name__ == "__main__":
    main()
