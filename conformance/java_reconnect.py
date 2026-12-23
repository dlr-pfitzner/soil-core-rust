import argparse
import json
import subprocess
from pathlib import Path

from java_interop import JavaRunner, read_line, stop_process


def start_process(command):
    return subprocess.Popen(
        [str(part) for part in command],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def send_next(process):
    if process.stdin is None:
        raise AssertionError("process stdin is not available")
    process.stdin.write("next\n")
    process.stdin.flush()


def read_json(process):
    return json.loads(read_line(process, timeout=30))


def finish_process(process, label, timeout=30):
    stdout, stderr = process.communicate(timeout=timeout)
    if process.returncode != 0:
        raise AssertionError(f"{label} failed: {stderr}")
    return stdout


def read_final_json(process, label):
    stdout = finish_process(process, label)
    lines = stdout.strip().splitlines()
    if len(lines) != 1:
        raise AssertionError(f"unexpected {label} output: {stdout}")
    return json.loads(lines[0])


def restart_java_host(process):
    send_next(process)
    ready = read_line(process, timeout=30)
    if ready != "ready":
        raise AssertionError(f"Java host did not restart: {ready}")


def storage_reconnect(storage_binary, runner, pipelined=False):
    java = start_process(runner.command("reconnect-storage-server", "0"))
    rust = None
    try:
        port = int(read_line(java, timeout=30))
        command = "reconnect-pipeline-client" if pipelined else "reconnect-client"
        rust = start_process([storage_binary, command, f"127.0.0.1:{port}"])
        initial = read_json(rust)
        if initial != {"count": 1, "values": [1]}:
            raise AssertionError(f"unexpected initial reconnect result: {initial}")
        restart_java_host(java)
        send_next(rust)
        result = read_final_json(rust, "Rust reconnect client")
        if result != {"count": 2, "values": [2, 1]}:
            raise AssertionError(f"unexpected reconnected result: {result}")
        finish_process(java, "Java reconnect host", timeout=15)
        suffix = " (pipelined requests)" if pipelined else ""
        print(f"ok Java HostedStorage / Rust ReconnectingConnection{suffix}")
    finally:
        if rust is not None:
            stop_process(rust)
        stop_process(java)


def subscription_reconnect(subscription_binary, runner):
    java = start_process(runner.command("reconnect-subscription-server", "0"))
    rust = None
    try:
        port = int(read_line(java, timeout=30))
        rust = start_process(
            [subscription_binary, "reconnect-client", f"127.0.0.1:{port}"]
        )
        initial = read_json(rust)
        expected_initial = {"updates": [{"path": ["a", "x"], "values": [1]}]}
        if initial != expected_initial:
            raise AssertionError(f"unexpected initial subscription result: {initial}")
        restart_java_host(java)
        send_next(rust)
        result = read_final_json(rust, "Rust subscription reconnect client")
        expected = {
            "updates": [
                {"path": ["a", "x"], "values": [1]},
                {"path": ["a", "x"], "values": [2]},
            ],
            "stored": [2, 1],
        }
        if result != expected:
            raise AssertionError(
                f"subscription reconnect mismatch\nactual: {result}\nexpected: {expected}"
            )
        finish_process(java, "Java subscription reconnect host", timeout=15)
        print("ok Java HostedObservableStorage / Rust ReconnectingConnection")
    finally:
        if rust is not None:
            stop_process(rust)
        stop_process(java)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--java-core", type=Path, required=True)
    parser.add_argument("--storage-binary", type=Path, required=True)
    parser.add_argument("--subscription-binary", type=Path, required=True)
    parser.add_argument(
        "--mode",
        choices=["all", "storage", "subscription"],
        default="all",
    )
    args = parser.parse_args()
    runner = JavaRunner(args.java_core)
    try:
        runner.build()
        if args.mode in ("all", "storage"):
            storage_reconnect(args.storage_binary, runner)
            storage_reconnect(args.storage_binary, runner, pipelined=True)
        if args.mode in ("all", "subscription"):
            subscription_reconnect(args.subscription_binary, runner)
    finally:
        runner.close()


if __name__ == "__main__":
    main()
