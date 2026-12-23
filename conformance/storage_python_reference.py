import argparse
import asyncio
import json
import sys
from pathlib import Path

SPECIFICATION_COMMIT = "81da5b845f754fe65ecea184920d5e6de50c5f12"
PYTHON_COMMIT = "3280d33ad2a07d6b7b029e5cdb93ddae01ed0d0d"


def sample(value, time):
    return {"value": value, "time": time}


def node(samples=None, children=None):
    return {"samples": samples or [], "children": children or {}}


def query(name, start=None, end=None, depth=0, count=None):
    return {
        "name": name,
        "start": start,
        "end": end,
        "depth": depth,
        "count": count,
    }


def build_cases():
    history = node(
        [
            sample(1, 1.0),
            sample(2, 2.0),
            sample(3, 3.0),
        ]
    )
    structured = node(
        [sample(1, 1.0)],
        {
            "child": node(
                [sample(2, 2.0)],
                {"grandchild": node([sample(3, 3.0)])},
            )
        },
    )
    return [
        {
            "name": "history_selection_orders",
            "path": ["a"],
            "tree": history,
            "queries": [
                query("all"),
                query("start_only", start=1.0),
                query("end_only", end=2.0),
                query("forward", start=1.0, end=3.0),
                query("reverse", start=3.0, end=1.0),
                query("equal", start=2.0, end=2.0),
                query("limited_all", count=2),
                query("zero", count=0),
            ],
        },
        {
            "name": "history_depth_and_structure",
            "path": [],
            "tree": structured,
            "queries": [
                query("depth_zero", depth=0),
                query("depth_one", depth=1),
                query("depth_two", depth=2),
                query("structure_only", depth=None, count=0),
                query("limited_per_node", depth=None, count=1),
            ],
        },
        {
            "name": "history_duplicate_timestamps",
            "path": ["duplicates"],
            "tree": node(
                [
                    sample(1, 1.0),
                    sample(2, 2.0),
                    sample(20, 2.0),
                    sample(3, 3.0),
                ]
            ),
            "queries": [query("all")],
        },
        {
            "name": "history_delete_newest",
            "path": ["a"],
            "tree": history,
            "queries": [query("before")],
            "delete": query("delete", count=1),
        },
        {
            "name": "history_delete_forward_limited",
            "path": ["a"],
            "tree": history,
            "queries": [query("before")],
            "delete": query("delete", start=1.0, end=3.0, count=1),
        },
        {
            "name": "history_delete_reverse",
            "path": ["a"],
            "tree": history,
            "queries": [query("before")],
            "delete": query("delete", start=3.0, end=1.0),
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


async def evaluate(case):
    from soil.data import Path, Timestamp
    from soil.storage import InMemoryStorage

    def query_time(value):
        return None if value is None else Timestamp.fromTimeIntervalSince1970(value)

    storage = InMemoryStorage()
    path = Path(case["path"])
    await storage.accept(data_to_tree(case["tree"]), path).wait()
    queries = []
    for item in case["queries"]:
        result = await storage.tree(
            path,
            query_time(item["start"]),
            query_time(item["end"]),
            item["depth"],
            item["count"],
        )
        queries.append({**item, "expected": tree_to_data(result)})
    expected_after_delete = None
    if "delete" in case:
        item = case["delete"]
        await storage.delete(
            path,
            query_time(item["start"]),
            query_time(item["end"]),
            item["depth"],
            item["count"],
        ).wait()
        result = await storage.tree(path)
        expected_after_delete = tree_to_data(result)
    await storage.shutdown()
    return {
        "name": case["name"],
        "path": case["path"],
        "tree": case["tree"],
        "queries": queries,
        "delete": case.get("delete"),
        "expected_after_delete": expected_after_delete,
    }


async def document():
    cases = []
    for case in build_cases():
        cases.append(await evaluate(case))
    return {
        "format": "soil-storage-vectors/1",
        "specification_commit": SPECIFICATION_COMMIT,
        "python_reference_commit": PYTHON_COMMIT,
        "cases": cases,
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
    expected = asyncio.run(document())
    if args.generate:
        args.vectors.write_text(
            json.dumps(expected, indent=2, ensure_ascii=False) + "\n"
        )
        print(f"wrote {len(expected['cases'])} storage cases to {args.vectors}")
    elif args.check:
        actual = json.loads(args.vectors.read_text())
        if actual != expected:
            raise AssertionError("storage vectors differ from the Python reference")
        print(f"verified {len(expected['cases'])} storage cases against Python")
    else:
        parser.error("specify --generate or --check")


if __name__ == "__main__":
    main()
