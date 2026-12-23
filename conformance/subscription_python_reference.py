import argparse
import json
import sys
from pathlib import Path

SPECIFICATION_COMMIT = "81da5b845f754fe65ecea184920d5e6de50c5f12"
PYTHON_COMMIT = "3280d33ad2a07d6b7b029e5cdb93ddae01ed0d0d"


def sample(value):
    return {"value": value, "time": None}


def node(samples=None, children=None):
    return {"samples": samples or [], "children": children or {}}


def rule(kind, path, depth=None):
    return {"kind": kind, "path": path, "depth": depth}


def query(path):
    return {"path": path}


def reduction(path, tree):
    return {"path": path, "tree": tree}


def sample_tree():
    return node(
        [sample(1)],
        {
            "b": node([sample(2)], {"c": node([sample(3)])}),
            "x": node([sample(4)]),
        },
    )


def build_cases():
    tree = sample_tree()
    return [
        {
            "name": "depth_boundaries",
            "rules": [rule("include", ["a"], 1)],
            "queries": [query(["a"]), query(["a", "b"]), query(["a", "b", "c"]), query(["outside"])],
            "reductions": [reduction(["a"], tree)],
        },
        {
            "name": "scoped_exclusion",
            "rules": [rule("include", ["a"]), rule("exclude", ["a", "b"])],
            "queries": [query(["a"]), query(["a", "b"]), query(["a", "b", "c"]), query(["a", "x"])],
            "reductions": [reduction(["a"], tree)],
        },
        {
            "name": "depth_override",
            "rules": [rule("include", ["a"], 2), rule("exclude", ["a"], 1)],
            "queries": [query(["a"]), query(["a", "b"]), query(["a", "b", "c"]), query(["a", "b", "c", "d"])],
            "reductions": [reduction(["a"], tree)],
        },
        {
            "name": "lower_rule_overrides_parent",
            "rules": [
                rule("include", ["a"]),
                rule("exclude", ["a", "b"]),
                rule("include", ["a", "b"], 0),
            ],
            "queries": [query(["a"]), query(["a", "b"]), query(["a", "b", "c"]), query(["a", "x"])],
            "reductions": [reduction(["a"], tree)],
        },
        {
            "name": "same_path_replacement",
            "rules": [rule("include", ["a"]), rule("exclude", ["a"]), rule("include", ["a"], 2)],
            "queries": [query(["a"]), query(["a", "b"]), query(["a", "b", "c"])],
            "reductions": [reduction(["a"], tree)],
        },
        {
            "name": "clear_exact_path_keeps_children",
            "rules": [
                rule("include", ["a"]),
                rule("include", ["a", "b"]),
                rule("exclude", ["a", "b", "c"], 0),
                rule("clear", ["a"], 0),
            ],
            "queries": [query(["a"]), query(["a", "b"]), query(["a", "b", "c"])],
            "reductions": [reduction(["a"], tree)],
        },
        {
            "name": "clear_whole_subtree",
            "rules": [
                rule("include", []),
                rule("include", ["a", "b"]),
                rule("clear", ["a"]),
            ],
            "queries": [query([]), query(["a"]), query(["a", "b"]), query(["other"])],
            "reductions": [reduction([], tree)],
        },
        {
            "name": "reduce_uses_update_base",
            "rules": [rule("include", ["a"], 1)],
            "queries": [query(["a", "b"]), query(["a", "b", "c"])],
            "reductions": [
                reduction(["a", "b"], node([sample(1)], {"c": node([sample(2)])})),
                reduction(["a", "b", "c"], node([sample(1)])),
            ],
        },
    ]


def data_to_tree(data):
    from soil.data import Sample, SampleTree, Timestamp, Value

    samples = [
        Sample(
            Value(item["value"]),
            None
            if item["time"] is None
            else Timestamp.fromTimeIntervalSince1970(item["time"]),
        )
        for item in data["samples"]
    ]
    children = {
        name: data_to_tree(child) for name, child in data["children"].items()
    }
    return SampleTree(samples, children)


def tree_to_data(tree):
    return {
        "samples": [
            {
                "value": item.value.value,
                "time": None
                if item.timestamp is None
                else item.timestamp.timeIntervalSince1970,
            }
            for item in tree.samples
        ],
        "children": {
            name: tree_to_data(child) for name, child in tree.children.items()
        },
    }


def evaluate(case):
    from soil.data import Path
    from soil.subscriptions import SubscriptionTree

    rules = SubscriptionTree()
    for item in case["rules"]:
        path = Path(item["path"])
        if item["kind"] == "include":
            rules.include(path, item["depth"])
        elif item["kind"] == "exclude":
            rules.exclude(path, item["depth"])
        elif item["kind"] == "clear":
            rules.deleteRules(path, item["depth"])
        else:
            raise ValueError(f"unknown rule kind: {item['kind']}")
    queries = [
        {**item, "expected": rules.isSubscribed(Path(item["path"]))}
        for item in case["queries"]
    ]
    reductions = []
    for item in case["reductions"]:
        reduced = rules.reduce(data_to_tree(item["tree"]), Path(item["path"]))
        reductions.append(
            {
                **item,
                "expected": None if reduced is None else tree_to_data(reduced),
            }
        )
    return {**case, "queries": queries, "reductions": reductions}


def document():
    return {
        "format": "soil-subscription-vectors/1",
        "specification_commit": SPECIFICATION_COMMIT,
        "python_reference_commit": PYTHON_COMMIT,
        "cases": [evaluate(case) for case in build_cases()],
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-core", type=Path)
    parser.add_argument("--vectors", type=Path, required=True)
    parser.add_argument("--generate", action="store_true")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    if args.python_core:
        sys.path.insert(0, str(args.python_core / "src"))
    expected = document()
    if args.generate:
        args.vectors.write_text(
            json.dumps(expected, indent=2, ensure_ascii=False) + "\n"
        )
        print(f"wrote {len(expected['cases'])} subscription cases to {args.vectors}")
    elif args.check:
        actual = json.loads(args.vectors.read_text())
        if actual != expected:
            raise AssertionError("subscription vectors differ from the Python reference")
        print(f"verified {len(expected['cases'])} subscription cases against Python")
    else:
        parser.error("specify --generate or --check")


if __name__ == "__main__":
    main()
