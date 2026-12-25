import argparse
import json
from pathlib import Path

from java_interop import JAVA_COMMIT, JavaRunner, run_command

SPECIFICATION_COMMIT = "81da5b845f754fe65ecea184920d5e6de50c5f12"


def convert(runner, cases, input_format, inputs):
    input_text = "".join(
        f"{case['name']}\t{input_format}\t{value}\n"
        for case, value in zip(cases, inputs, strict=True)
    )
    result = runner.run("protobuf-codec", input_text=input_text, timeout=60)
    actual = dict(line.split("\t", 1) for line in result.stdout.splitlines())
    return [actual[case["name"]] for case in cases]


def generate(runner, binary_document, vectors_path):
    cases = binary_document["cases"]
    encoded = convert(
        runner, cases, "binary", [case["binary"] for case in cases]
    )
    document = {
        "format": "soil-conformance-vectors/1",
        "specification_commit": SPECIFICATION_COMMIT,
        "java_reference_commit": JAVA_COMMIT,
        "encoding": "protobuf",
        "source": "binary vectors decoded with the Java reference",
        "cases": [
            {"name": case["name"], "protobuf": value}
            for case, value in zip(cases, encoded, strict=True)
        ],
    }
    vectors_path.write_text(json.dumps(document, indent=2) + "\n")
    print(f"wrote {len(cases)} Protobuf vectors to {vectors_path}")


def verify(runner, binary_document, document, rust_cli):
    cases = document["cases"]
    binary_cases = binary_document["cases"]
    if [case["name"] for case in cases] != [
        case["name"] for case in binary_cases
    ]:
        raise AssertionError("Protobuf and binary vector names differ")
    expected = [case["protobuf"] for case in cases]
    java_encoded = convert(
        runner,
        binary_cases,
        "binary",
        [case["binary"] for case in binary_cases],
    )
    if java_encoded != expected:
        raise AssertionError("Java Protobuf encoding differs from the vectors")

    rust_encoded = []
    for case, value in zip(cases, expected, strict=True):
        result = run_command(
            [rust_cli, "decode", value, "protobuf"], timeout=20
        )
        rust_value = result.stdout.strip()
        if rust_value != value:
            raise AssertionError(
                f"{case['name']}: Rust decode/re-encode differs\n"
                f"{rust_value}\n{value}"
            )
        rust_encoded.append(rust_value)
        print(f"ok {case['name']}")

    java_roundtrip = convert(runner, cases, "protobuf", rust_encoded)
    if java_roundtrip != rust_encoded:
        raise AssertionError("Java Protobuf decode/re-encode differs")
    print(f"verified {len(cases)} Protobuf vectors with Java and Rust")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--java-core", type=Path, required=True)
    parser.add_argument("--vectors", type=Path, required=True)
    parser.add_argument("--binary-vectors", type=Path)
    parser.add_argument("--rust-cli", type=Path)
    parser.add_argument("--generate", action="store_true")
    args = parser.parse_args()
    binary_vectors = args.binary_vectors or (
        Path(__file__).parent / "vectors" / "binary.json"
    )
    binary_document = json.loads(binary_vectors.read_text())
    if not args.generate and args.rust_cli is None:
        parser.error("--rust-cli is required unless --generate is used")

    runner = JavaRunner(args.java_core)
    try:
        runner.build()
        if args.generate:
            generate(runner, binary_document, args.vectors)
        else:
            document = json.loads(args.vectors.read_text())
            verify(runner, binary_document, document, args.rust_cli)
    finally:
        runner.close()


if __name__ == "__main__":
    main()
