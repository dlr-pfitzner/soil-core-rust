import argparse
import json
import os
import selectors
import shutil
import subprocess
import tempfile
from pathlib import Path

from storage_live_python import check_large_result, check_result

JAVA_COMMIT = "6f9a8c58af368121e0b4f2bdd3a96d84b579ffd9"
JAVA_MAIN = "de.dlr.soil.interfaces.tcp.SoilJavaInterop"
JAVA_BENCHMARK_MAIN = "de.dlr.soil.interfaces.tcp.SoilJavaBenchmark"
JAVA_SOURCES = sorted((Path(__file__).parent / "java").rglob("*.java"))


def run_command(command, **kwargs):
    timeout = kwargs.pop("timeout", 120)
    result = subprocess.run(
        [str(part) for part in command],
        check=False,
        capture_output=True,
        text=True,
        timeout=timeout,
        **kwargs,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"command failed: {command}\nstdout: {result.stdout}\nstderr: {result.stderr}"
        )
    return result


def read_line(process, timeout=20):
    if process.stdout is None:
        raise AssertionError("process stdout is not available")
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        if not selector.select(timeout):
            raise AssertionError("timed out waiting for server address")
    line = process.stdout.readline()
    if not line:
        error = process.stderr.read() if process.stderr is not None else ""
        raise AssertionError(f"server did not start: {error}")
    return line.strip()


def stop_process(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def process_error(process):
    if process.stderr is None:
        return ""
    return process.stderr.read()


class JavaRunner:
    def __init__(self, java_core):
        self.java_core = java_core.resolve()
        self.temporary_directory = tempfile.TemporaryDirectory(
            prefix="soil-java-interop-"
        )
        self.temp = Path(self.temporary_directory.name)
        self.classpath = None

    def close(self):
        self.temporary_directory.cleanup()

    def build(self):
        for executable in ("java", "javac", "mvn"):
            if shutil.which(executable) is None:
                raise AssertionError(
                    f"{executable} is required; use Java 21+ and Maven"
                )
        actual_commit = run_command(
            ["git", "-C", self.java_core, "rev-parse", "HEAD"], timeout=20
        ).stdout.strip()
        if actual_commit != JAVA_COMMIT:
            raise AssertionError(
                f"Java reference commit mismatch: expected {JAVA_COMMIT}, "
                f"got {actual_commit}"
            )
        classpath_file = self.temp / "classpath.txt"
        run_command(
            [
                "mvn",
                "-q",
                "-f",
                self.java_core / "pom.xml",
                "-Dmaven.test.skip=true",
                "package",
                "dependency:build-classpath",
                f"-Dmdep.outputFile={classpath_file}",
            ],
            timeout=300,
        )
        classes = self.temp / "classes"
        classes.mkdir()
        reference_classpath = ":".join(
            [str(self.java_core / "target/classes"), classpath_file.read_text().strip()]
        )
        run_command(
            [
                "javac",
                "-cp",
                reference_classpath,
                "-d",
                classes,
                *JAVA_SOURCES,
            ],
            timeout=60,
        )
        self.classpath = os.pathsep.join([str(classes), reference_classpath])

    def command_as(self, main, *args):
        if self.classpath is None:
            raise AssertionError("Java runner is not built")
        return ["java", "-cp", self.classpath, main, *args]

    def command(self, *args):
        return self.command_as(JAVA_MAIN, *args)

    def run_as(self, main, *args, input_text=None, timeout=120):
        return run_command(
            self.command_as(main, *args), input=input_text, timeout=timeout
        )

    def run(self, *args, input_text=None, timeout=120):
        return self.run_as(JAVA_MAIN, *args, input_text=input_text, timeout=timeout)

    def start_server(self):
        if self.classpath is None:
            raise AssertionError("Java runner is not built")
        return subprocess.Popen(
            self.command("serve", "0"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )


def verify_codec(runner, vectors_path, rust_cli):
    document = json.loads(vectors_path.read_text())
    input_text = "".join(
        f"{case['name']}\t{case['binary']}\n" for case in document["cases"]
    )
    result = runner.run("codec", input_text=input_text, timeout=60)
    actual = dict(line.split("\t", 1) for line in result.stdout.splitlines())
    for case in document["cases"]:
        name = case["name"]
        expected = case["binary"]
        if actual.get(name) != expected:
            raise AssertionError(
                f"{name}: Java decode/re-encode differs\n"
                f"{actual.get(name)}\n{expected}"
            )
        rust = run_command([rust_cli, "decode", expected], timeout=20)
        if rust.stdout.strip() != expected:
            raise AssertionError(f"{name}: Rust decode/re-encode differs")
        print(f"ok {name}")
    print(f"verified {len(document['cases'])} vectors with Java and Rust")


def parse_client_result(result, large=False):
    if result.returncode != 0:
        raise AssertionError(f"client failed: {result.stderr}")
    lines = result.stdout.strip().splitlines()
    if len(lines) != 2:
        raise AssertionError(f"unexpected client output: {result.stdout}")
    parsed = (json.loads(lines[0]), json.loads(lines[1]))
    if large:
        check_large_result(parsed)
    else:
        check_result(parsed)


def rust_server(rust_binary, runner, large=False):
    process = subprocess.Popen(
        [str(rust_binary), "serve", "127.0.0.1:0"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        address = read_line(process)
        port = int(address.rsplit(":", 1)[1])
        command = "large-client" if large else "client"
        result = runner.run(command, str(port), timeout=120)
        parse_client_result(result, large)
        process.wait(timeout=15)
        if process.returncode != 0:
            raise AssertionError(f"Rust server failed: {process_error(process)}")
        suffix = " (large split response)" if large else ""
        print(f"ok Rust HostedStorage / Java RemoteStorage{suffix}")
    finally:
        stop_process(process)


def java_server(rust_binary, runner, large=False):
    process = runner.start_server()
    try:
        port = int(read_line(process))
        command = "large-client" if large else "client"
        result = subprocess.run(
            [str(rust_binary), command, f"127.0.0.1:{port}"],
            check=False,
            capture_output=True,
            text=True,
            timeout=120,
        )
        parse_client_result(result, large)
        process.wait(timeout=20)
        if process.returncode != 0:
            raise AssertionError(f"Java server failed: {process_error(process)}")
        suffix = " (large split response)" if large else ""
        print(f"ok Java HostedStorage / Rust RemoteStorage{suffix}")
    finally:
        stop_process(process)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--java-core", type=Path, required=True)
    parser.add_argument("--vectors", type=Path)
    parser.add_argument("--rust-cli", type=Path)
    parser.add_argument("--rust-binary", type=Path)
    parser.add_argument(
        "--mode",
        choices=["all", "codec", "rust-server", "java-server"],
        default="all",
    )
    args = parser.parse_args()
    if args.mode in ("all", "codec") and (
        args.vectors is None or args.rust_cli is None
    ):
        parser.error("--vectors and --rust-cli are required for codec mode")
    if args.mode in ("all", "rust-server", "java-server") and args.rust_binary is None:
        parser.error("--rust-binary is required for TCP modes")

    runner = JavaRunner(args.java_core)
    try:
        runner.build()
        if args.mode in ("all", "codec"):
            verify_codec(runner, args.vectors, args.rust_cli)
        if args.mode in ("all", "rust-server"):
            rust_server(args.rust_binary, runner)
            rust_server(args.rust_binary, runner, large=True)
        if args.mode in ("all", "java-server"):
            java_server(args.rust_binary, runner)
            java_server(args.rust_binary, runner, large=True)
    finally:
        runner.close()


if __name__ == "__main__":
    main()
