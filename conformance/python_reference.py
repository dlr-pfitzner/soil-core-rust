import argparse
import json
import subprocess
import sys
from pathlib import Path

SPECIFICATION_COMMIT = "81da5b845f754fe65ecea184920d5e6de50c5f12"
PYTHON_COMMIT = "3280d33ad2a07d6b7b029e5cdb93ddae01ed0d0d"


def build_cases():
    from soil.data import Path, Sample, SampleTree, Timestamp, Value
    from soil.messaging import Message, MessageType

    def time(seconds):
        return Timestamp.fromTimeIntervalSince1970(seconds)

    def data(path, tree, **fields):
        return Message(type=MessageType.DATA, path=path, data=tree, **fields)

    def typed(message_type, path, **fields):
        return Message(type=message_type, path=path, data=SampleTree(), **fields)

    extended_samples = [Sample(Value(i), time(1000 + i)) for i in range(15)]
    extended_children = {
        f"child{i:02}": SampleTree.ofValue(Value(i), time(2000 + i))
        for i in range(15)
    }
    nested_tree = SampleTree(
        samples=[Sample(Value(1), time(10))],
        children={
            "child": SampleTree(
                samples=[Sample(Value("x"), None)],
                children={
                    "nested": SampleTree.ofValue(Value([Value(1), Value("a")]), time(20))
                },
            )
        },
    )
    return {
        "data_null_root": data(Path(), SampleTree.ofValue(Value(None))),
        "data_integer_42_root": data(Path(), SampleTree.ofValue(Value(42))),
        "data_double_timestamp": data(
            Path.of("a"), SampleTree.ofValue(Value(1.5), time(1700000000.125))
        ),
        "data_string_unicode": data(
            Path.of("telemetry", "text"), SampleTree.ofValue(Value("héllo ✓"))
        ),
        "data_bytes": data(
            Path.of("blob"), SampleTree.ofValue(Value(b"\x00\x01\x02\xfe"))
        ),
        "data_path_value": data(
            Path.of("config"), SampleTree.ofValue(Value.path("uplink", "bitrate"))
        ),
        "data_list_value": data(
            Path.of("list"),
            SampleTree.ofValue(Value([Value(1), Value("two"), Value(b"\x00")])),
        ),
        "data_map_value": data(
            Path.of("map"),
            SampleTree.ofValue(Value({"alpha": Value(7), "beta": Value(2.5)})),
        ),
        "data_nested_tree": data(Path.of("root"), nested_tree),
        "data_extended_counts": data(
            Path.of("extended"), SampleTree(extended_samples, extended_children)
        ),
        "data_untimed_and_timed_samples": data(
            Path.of("history"),
            SampleTree(
                [
                    Sample(Value("late"), time(20)),
                    Sample(Value("untimed"), None),
                    Sample(Value("early"), time(10)),
                ]
            ),
        ),
        "data_all_header_fields": data(
            Path.of("a"),
            SampleTree(),
            id=5,
            count=1,
            depth=2,
            time=time(3),
            end=time(4),
        ),
        "request_all_fields": typed(
            MessageType.REQUEST,
            Path.of("sensor", "temperature"),
            id=-7,
            count=123,
            depth=2,
            time=time(1000.5),
            end=time(2000.25),
        ),
        "request_negative_id": typed(MessageType.REQUEST, Path(), id=-1),
        "deletion": typed(
            MessageType.DELETION,
            Path.of("old"),
            count=0,
            depth=0,
            time=time(10),
            end=time(20),
        ),
        "subscription_inclusion": typed(MessageType.SUBSCRIPTION_INCLUSION, Path.of("tm")),
        "subscription_exclusion": typed(
            MessageType.SUBSCRIPTION_EXCLUSION, Path.of("tm", "demo"), depth=2
        ),
        "subscription_deletion": typed(
            MessageType.SUBSCRIPTION_DELETION, Path.of("tm"), depth=0
        ),
    }


def make_encoding(name):
    if name == "binary":
        from soil.encoding.binary import BinaryEncoding

        return BinaryEncoding()
    if name == "json":
        from soil.encoding.json import JsonEncoding

        return JsonEncoding()
    if name == "compact-json":
        from soil.encoding.json import CompactJsonEncoding

        return CompactJsonEncoding()
    raise ValueError(f"unknown encoding {name}")


def assert_same_json(actual, expected, label):
    if json.loads(actual) != json.loads(expected):
        raise AssertionError(f"{label}\n{actual}\n{expected}")


def generate(vectors_path, encoding_name):
    encoding = make_encoding(encoding_name)
    cases = []
    for name, message in build_cases().items():
        encoded = encoding.encode(message)
        if encoding_name == "binary":
            cases.append({"name": name, "binary": encoded.hex()})
        else:
            roundtrip = encoding.encode(encoding.decode(encoded))
            cases.append(
                {
                    "name": name,
                    "json": encoded.decode("utf-8"),
                    "json_roundtrip": roundtrip.decode("utf-8"),
                }
            )
    document = {
        "format": "soil-conformance-vectors/1",
        "specification_commit": SPECIFICATION_COMMIT,
        "python_reference_commit": PYTHON_COMMIT,
        "cases": cases,
    }
    if encoding_name != "binary":
        document["encoding"] = encoding_name
    vectors_path.write_text(json.dumps(document, indent=2, ensure_ascii=False) + "\n")
    print(f"wrote {len(cases)} vectors to {vectors_path}")


def verify(vectors_path, rust_cli):
    document = json.loads(vectors_path.read_text())
    encoding_name = document.get("encoding", "binary")
    messages = build_cases()
    encoding = make_encoding(encoding_name)
    for case in document["cases"]:
        name = case["name"]
        if encoding_name == "binary":
            expected = case["binary"]
            python_encoded = encoding.encode(messages[name]).hex()
            if python_encoded != expected:
                raise AssertionError(
                    f"{name}: Python encoding differs\n{python_encoded}\n{expected}"
                )
            python_decoded = encoding.decode(bytes.fromhex(expected))
            if encoding.encode(python_decoded).hex() != expected:
                raise AssertionError(f"{name}: Python decode/re-encode differs")
            command = [str(rust_cli), "decode", python_encoded]
        else:
            expected = case["json"]
            python_encoded = encoding.encode(messages[name]).decode("utf-8")
            assert_same_json(python_encoded, expected, f"{name}: Python encoding differs")
            python_decoded = encoding.decode(expected.encode("utf-8"))
            python_roundtrip = encoding.encode(python_decoded).decode("utf-8")
            assert_same_json(
                python_roundtrip,
                case["json_roundtrip"],
                f"{name}: Python decode/re-encode differs",
            )
            command = [
                str(rust_cli),
                "decode",
                expected.encode("utf-8").hex(),
                encoding_name,
            ]
        result = subprocess.run(
            command,
            check=False,
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            raise AssertionError(f"{name}: Rust failed: {result.stderr}")
        rust_encoded = result.stdout.strip()
        if encoding_name == "binary":
            if rust_encoded != expected:
                raise AssertionError(
                    f"{name}: Rust decode/re-encode differs\n{rust_encoded}\n{expected}"
                )
        else:
            assert_same_json(
                bytes.fromhex(rust_encoded).decode("utf-8"),
                python_roundtrip,
                f"{name}: Rust decode/re-encode differs",
            )
        print(f"ok {name}")
    print(
        f"verified {len(document['cases'])} {encoding_name} vectors in both directions"
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--vectors", type=Path, required=True)
    parser.add_argument("--rust-cli", type=Path)
    parser.add_argument("--generate", action="store_true")
    parser.add_argument(
        "--encoding", choices=("binary", "json", "compact-json"), default="binary"
    )
    args = parser.parse_args()
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    if args.generate:
        generate(args.vectors, args.encoding)
    else:
        if not args.rust_cli:
            parser.error("--rust-cli is required unless --generate is used")
        verify(args.vectors, args.rust_cli)


if __name__ == "__main__":
    main()
