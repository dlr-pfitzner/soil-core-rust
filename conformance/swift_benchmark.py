import argparse
import json
import os
import shutil
import tempfile
from pathlib import Path

from java_interop import run_command

SWIFT_COMMIT = "cf9d6bb829a82833543585f516d1a74b57c6890b"
PACKAGE_DIRECTORY = Path(__file__).parent / "swift"
SCENARIOS = (
    "small_sequential",
    "large",
    "nested_large",
    "mixed",
    "reads_sequential",
    "reads_pipelined",
)


class SwiftRunner:
    def __init__(
        self, swift_core, configuration="release", executable_name="SoilSwiftBenchmark"
    ):
        self.swift_core = swift_core.resolve()
        self.configuration = configuration
        self.executable_name = executable_name
        self.temporary_directory = tempfile.TemporaryDirectory(
            prefix="soil-swift-benchmark-"
        )
        self.temp = Path(self.temporary_directory.name)
        self.executable = None

    def close(self):
        self.temporary_directory.cleanup()

    def build(self):
        if shutil.which("swift") is None:
            raise AssertionError("swift is required; use Swift 6.2 or newer")
        actual_commit = run_command(
            ["git", "-C", self.swift_core, "rev-parse", "HEAD"], timeout=20
        ).stdout.strip()
        if actual_commit != SWIFT_COMMIT:
            raise AssertionError(
                f"Swift reference commit mismatch: expected {SWIFT_COMMIT}, "
                f"got {actual_commit}"
            )
        core_link = self.temp / "soil-core-swift"
        core_link.symlink_to(self.swift_core, target_is_directory=True)
        environment = os.environ.copy()
        environment["SOIL_SWIFT_CORE"] = str(core_link)
        build_directory = self.temp / "build"
        command = [
            "swift",
            "build",
            "--package-path",
            str(PACKAGE_DIRECTORY),
            "--scratch-path",
            str(build_directory),
            "-c",
            self.configuration,
        ]
        run_command(command, env=environment, timeout=300)
        binary_directory = run_command(
            [*command, "--show-bin-path"], env=environment, timeout=60
        ).stdout.strip()
        executable_name = self.executable_name
        if os.name == "nt":
            executable_name += ".exe"
        self.executable = Path(binary_directory) / executable_name

    def run(self, *args, timeout=300):
        if self.executable is None:
            raise AssertionError("Swift runner is not built")
        return run_command([self.executable, *args], timeout=timeout)


def measure_swift(swift_core, arguments, configuration="release"):
    runner = SwiftRunner(swift_core, configuration)
    try:
        runner.build()
        self_test = runner.run("self-test", timeout=60)
        if self_test.stdout.strip() != "ok Swift benchmark response splitter":
            raise AssertionError(f"Swift benchmark self-test failed: {self_test.stdout}")
        result = runner.run(*arguments, timeout=300)
        return json.loads(result.stdout)
    finally:
        runner.close()


def benchmark_arguments(config):
    return [
        "--iterations",
        str(config.iterations),
        "--warmup",
        str(config.warmup),
        "--small-devices",
        str(config.small_devices),
        "--large-samples",
        str(config.large_samples),
        "--scenario",
        config.scenario,
    ]


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--swift-core", type=Path, required=True)
    parser.add_argument("--iterations", type=int, default=7)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--small-devices", type=int, default=100)
    parser.add_argument("--large-samples", type=int, default=6000)
    parser.add_argument("--scenario", choices=("all", *SCENARIOS), default="all")
    parser.add_argument("--configuration", choices=("debug", "release"), default="release")
    args = parser.parse_args()
    if args.iterations <= 0:
        parser.error("iterations must be greater than zero")
    if args.warmup < 0:
        parser.error("warmup must not be negative")
    if args.small_devices <= 0 or args.large_samples <= 0:
        parser.error("workload sizes must be greater than zero")
    return args


def main():
    config = parse_args()
    measurements = measure_swift(
        config.swift_core, benchmark_arguments(config), config.configuration
    )
    print(json.dumps(measurements))


if __name__ == "__main__":
    main()
