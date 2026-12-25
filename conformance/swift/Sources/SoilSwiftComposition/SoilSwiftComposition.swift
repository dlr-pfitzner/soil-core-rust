import Foundation
import Soil
import SoilSocket

private enum CompositionError: Error, CustomStringConvertible {
    case invalidArgument(String)
    case connectionFailed
    case timeout(String)
    case unexpected(String)

    var description: String {
        switch self {
        case .invalidArgument(let message):
            message
        case .connectionFailed:
            "Swift composition connection failed"
        case .timeout(let path):
            "timed out waiting for \(path)"
        case .unexpected(let message):
            message
        }
    }
}

private struct Update: Sendable {
    let path: Path
    let tree: SampleTree
}

private final class CompositionCollector: Receiver, @unchecked Sendable {
    private let condition = NSCondition()
    private var pending: [Update] = []
    private var recorded: [Update] = []

    func accept(_ tree: SampleTree, for path: Path) -> any Request {
        let update = Update(path: path, tree: tree)
        condition.lock()
        recorded.append(update)
        pending.append(update)
        condition.signal()
        condition.unlock()
        return CompletedRequest()
    }

    func expect(_ path: Path, _ value: Int) throws {
        let deadline = Date().addingTimeInterval(15)
        condition.lock()
        defer { condition.unlock() }
        while pending.isEmpty {
            guard condition.wait(until: deadline) else {
                throw CompositionError.timeout(path.description)
            }
        }
        let update = pending.removeFirst()
        guard update.path == path else {
            throw CompositionError.unexpected("expected update for \(path), got \(update.path)")
        }
        let actual = try values(update.tree)
        guard actual == [value] else {
            throw CompositionError.unexpected("expected \(value) at \(path), got \(actual)")
        }
    }

    func snapshot() -> [Update] {
        condition.lock()
        defer { condition.unlock() }
        return recorded
    }

    func count(_ path: Path) -> Int {
        condition.lock()
        defer { condition.unlock() }
        return recorded.filter { $0.path == path }.count
    }
}

private func values(_ tree: SampleTree) throws -> [Int] {
    try tree.samples.map { sample in
        guard let value = sample.value.integerValue else {
            throw CompositionError.unexpected("expected an integer value, got \(sample.value)")
        }
        return value
    }
}

private func valueTree(_ value: Int) -> SampleTree {
    SampleTree(
        value: .integer(value),
        timestamp: Timestamp(timeIntervalSince1970: Double(value) / 1_000_000)
    )
}

private func runScenario(
    _ remote: RemoteObservableStorage,
    _ collector: CompositionCollector
) async throws -> [String: Any] {
    let ready: Path = ["root", "device", "ready"]
    let response: Path = ["root", "device", "resp"]
    let seen: Path = ["root", "device", "seen"]
    let storageRoot: Path = ["root", "storage"]
    let storagePath: Path = ["root", "storage", "x"]
    for path in [ready, response, seen, storageRoot] {
        await remote.include(path, depth: nil).wait()
    }
    _ = await remote.tree(for: ["root"], from: nil, to: nil, depth: nil, limitPerNode: nil)

    await remote.accept(valueTree(0), for: ["root", "device", "start"]).wait()
    try collector.expect(ready, 0)
    await remote.accept(valueTree(0), for: ["root", "device", "cmd"]).wait()
    try collector.expect(response, 1)
    await remote.accept(valueTree(9), for: ["root", "device", "temp"]).wait()
    try collector.expect(seen, 9)

    await remote.accept(valueTree(2), for: storagePath).wait()
    try collector.expect(storagePath, 2)
    let stored = await remote.tree(
        for: storagePath,
        from: nil,
        to: nil,
        depth: nil,
        limitPerNode: nil
    )
    await remote.delete(
        path: storagePath,
        from: nil,
        to: nil,
        depth: nil,
        limitPerNode: nil
    ).wait()
    let deleted = await remote.tree(
        for: storagePath,
        from: nil,
        to: nil,
        depth: nil,
        limitPerNode: nil
    )
    let updates: [[String: Any]] = try collector.snapshot().map { update in
        ["path": update.path.components, "values": try values(update.tree)]
    }
    return [
        "updates": updates,
        "stored": try values(stored),
        "deleted": try values(deleted),
        "seenCount": collector.count(seen)
    ]
}

private func run(port: UInt16) async throws {
    guard let client = await TcpClient(host: "127.0.0.1", port: port).connect() else {
        throw CompositionError.connectionFailed
    }
    let connection = await client.apply(
        framing: SyncByteLengthFraming(),
        encoding: BinaryMessageEncoding()
    )
    let remote = await RemoteObservableStorage(
        connection: connection,
        requestTimeout: 15,
        idleTimeout: 1
    )
    let collector = CompositionCollector()
    do {
        await remote.setReceiver(collector).wait()
        let result = try await runScenario(remote, collector)
        let data = try JSONSerialization.data(withJSONObject: result, options: [.sortedKeys])
        print(String(decoding: data, as: UTF8.self))
        await client.close().wait()
    } catch {
        await client.close().wait()
        throw error
    }
}

@main
struct SoilSwiftComposition {
    static func main() async throws {
        let arguments = Array(CommandLine.arguments.dropFirst())
        guard arguments.count == 1, let port = UInt16(arguments[0]) else {
            throw CompositionError.invalidArgument("usage: SoilSwiftComposition <port>")
        }
        try await run(port: port)
    }
}
