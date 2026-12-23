import argparse
import json
import subprocess
from pathlib import Path

from java_interop import JavaRunner, process_error, read_line, stop_process

EXPECTED = {
    "updates": [
        {"path": ["a", "x"], "values": [1]},
        {"path": ["a", "x", "deep"], "values": [3]},
        {"path": ["sentinel"], "values": [6]},
    ],
    "response": [1, 0],
    "stored": [5],
}
MULTI_EXPECTED = {
    "first": [
        {"path": ["x"], "values": [1]},
        {"path": ["z"], "values": [4]},
    ],
    "second": [
        {"path": ["y"], "values": [2]},
        {"path": ["x"], "values": [3]},
    ],
}


def check_result(actual, expected=EXPECTED):
    if actual != expected:
        raise AssertionError(f"result mismatch\nactual: {actual}\nexpected: {expected}")


def check_process_result(result, expected=EXPECTED):
    if result.returncode != 0:
        raise AssertionError(f"Rust client failed: {result.stderr}")
    lines = result.stdout.strip().splitlines()
    if len(lines) != 1:
        raise AssertionError(f"unexpected Rust output: {result.stdout}")
    check_result(json.loads(lines[0]), expected)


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
        result = runner.run("subscription-client", str(port), timeout=60)
        lines = result.stdout.strip().splitlines()
        if len(lines) != 1:
            raise AssertionError(f"unexpected Java output: {result.stdout}")
        check_result(json.loads(lines[0]))
        process.wait(timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Rust server failed: {process_error(process)}")
        print("ok Rust HostedObservableStorage / Java RemoteObservableStorage")
    finally:
        stop_process(process)


def java_server(rust_binary, runner):
    process = subprocess.Popen(
        runner.command("subscription-server", "0"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        port = int(read_line(process))
        result = subprocess.run(
            [str(rust_binary), "java-client", f"127.0.0.1:{port}"],
            check=False,
            capture_output=True,
            text=True,
            timeout=60,
        )
        check_process_result(result)
        process.wait(timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Java server failed: {process_error(process)}")
        print("ok Java HostedObservableStorage / Rust RemoteObservableStorage")
    finally:
        stop_process(process)


def rust_multi_server(rust_binary, runner):
    process = subprocess.Popen(
        [str(rust_binary), "serve-multi", "127.0.0.1:0"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        address = read_line(process)
        port = int(address.rsplit(":", 1)[1])
        result = runner.run("subscription-multi-client", str(port), timeout=60)
        lines = result.stdout.strip().splitlines()
        if len(lines) != 1:
            raise AssertionError(f"unexpected Java output: {result.stdout}")
        check_result(json.loads(lines[0]), MULTI_EXPECTED)
        process.wait(timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Rust server failed: {process_error(process)}")
        print("ok Rust HostedObservableStorage / two Java subscribers")
    finally:
        stop_process(process)


def java_multi_server(rust_binary, runner):
    process = subprocess.Popen(
        runner.command("subscription-multi-server", "0"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        port = int(read_line(process))
        result = subprocess.run(
            [str(rust_binary), "java-multi-client", f"127.0.0.1:{port}"],
            check=False,
            capture_output=True,
            text=True,
            timeout=60,
        )
        check_process_result(result, MULTI_EXPECTED)
        process.wait(timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Java server failed: {process_error(process)}")
        print("ok Java HostedObservableStorage / two Rust subscribers")
    finally:
        stop_process(process)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--java-core", type=Path, required=True)
    parser.add_argument("--rust-binary", type=Path, required=True)
    parser.add_argument(
        "--mode",
        choices=["all", "rust-server", "java-server"],
        default="all",
    )
    args = parser.parse_args()
    runner = JavaRunner(args.java_core)
    try:
        runner.build()
        if args.mode in ("all", "rust-server"):
            rust_server(args.rust_binary, runner)
            rust_multi_server(args.rust_binary, runner)
        if args.mode in ("all", "java-server"):
            java_server(args.rust_binary, runner)
            java_multi_server(args.rust_binary, runner)
    finally:
        runner.close()


if __name__ == "__main__":
    main()
