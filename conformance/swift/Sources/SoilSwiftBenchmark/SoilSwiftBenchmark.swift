import Foundation
import Soil
import SoilSocket

private let responseSamplesPerMessage = 5957

private enum BenchmarkError: Error, CustomStringConvertible {
    case invalidArgument(String)
    case connectionFailed
    case unexpectedSmall(Int, String)
    case unexpectedLarge(Int, Int)
    case unexpectedNested(String)

    var description: String {
        switch self {
        case .invalidArgument(let message):
            message
        case .connectionFailed:
            "Swift benchmark connection failed"
        case .unexpectedSmall(let index, let values):
            "unexpected small result at device \(index): \(values)"
        case .unexpectedLarge(let expected, let actual):
            "expected \(expected) samples, got \(actual)"
        case .unexpectedNested(let message):
            message
        }
    }
}

private final class AcceptedConnection: Sendable {
    private let stream: AsyncStream<TcpConnection>
    private let continuation: AsyncStream<TcpConnection>.Continuation

    init() {
        (stream, continuation) = AsyncStream.makeStream(of: TcpConnection.self)
    }

    func add(_ connection: TcpConnection) {
        continuation.yield(connection)
    }

    func next() async -> TcpConnection? {
        var iterator = stream.makeAsyncIterator()
        return await iterator.next()
    }
}

private final class SerialReceiver: MessageReceiver, @unchecked Sendable {
    private let receiver: any MessageReceiver
    private let lock = NSLock()
    private var tail: any Request = CompletedRequest()

    init(receiver: any MessageReceiver) {
        self.receiver = receiver
    }

    func accept(message: Message) -> any Request {
        lock.withLock {
            let previous = tail
            let receiver = receiver
            let next = AsyncRequest {
                await previous.wait()
                await receiver.accept(message: message).wait()
            }
            tail = next
            return next
        }
    }
}

private final class BenchmarkResponseSplitter: MessageConnection, @unchecked Sendable {
    private let connection: any MessageConnection

    init(wrapping connection: any MessageConnection) {
        self.connection = connection
    }

    func send(message: Message) -> any Request {
        let connection = connection
        return AsyncRequest {
            for part in Self.split(message) {
                await connection.send(message: part).wait()
            }
        }
    }

    func setReceiver(_ receiver: (any MessageReceiver)?) -> any Request {
        connection.setReceiver(receiver)
    }

    func getReceiver() async -> (any MessageReceiver)? {
        await connection.getReceiver()
    }

    func isOpen() async -> Bool {
        await connection.isOpen()
    }

    func close() -> any Request {
        connection.close()
    }

    func onClose(perform block: @escaping @Sendable () -> Void) async {
        await connection.onClose(perform: block)
    }

    static func split(_ message: Message) -> [Message] {
        guard message.type == .data,
              message.id != nil,
              message.data.samples.count > responseSamplesPerMessage else {
            return [message]
        }
        precondition(message.data.children.isEmpty, "benchmark splitter requires a flat response")
        let samples = message.data.samples
        let totalMessages = (samples.count + responseSamplesPerMessage - 1) / responseSamplesPerMessage
        var result: [Message] = []
        result.reserveCapacity(totalMessages)
        var start = 0
        while start < samples.count {
            let end = min(start + responseSamplesPerMessage, samples.count)
            result.append(Message.samples(
                Array(samples[start..<end]),
                for: message.path,
                inResponseTo: message.id,
                totalMessages: totalMessages
            ))
            start = end
        }
        return result
    }
}

private final class BenchmarkConnection {
    let remote: RemoteStorage
    private let client: any StreamConnection
    private let server: TcpServer
    private let serverStream: TcpConnection
    private let storage: InMemorySynchronousStorage
    private let splitter: BenchmarkResponseSplitter
    private let hosted: HostedStorage
    private let serial: SerialReceiver

    init(
        remote: RemoteStorage,
        client: any StreamConnection,
        server: TcpServer,
        serverStream: TcpConnection,
        storage: InMemorySynchronousStorage,
        splitter: BenchmarkResponseSplitter,
        hosted: HostedStorage,
        serial: SerialReceiver
    ) {
        self.remote = remote
        self.client = client
        self.server = server
        self.serverStream = serverStream
        self.storage = storage
        self.splitter = splitter
        self.hosted = hosted
        self.serial = serial
    }

    static func connect() async throws -> BenchmarkConnection {
        let server = TcpServer(port: 0, host: "127.0.0.1")
        let accepted = AcceptedConnection()
        await server.onNewConnection { accepted.add($0) }
        guard await server.start(), let port = await server.boundPort else {
            throw BenchmarkError.connectionFailed
        }
        guard let client = await TcpClient(host: "127.0.0.1", port: port).connect() else {
            throw BenchmarkError.connectionFailed
        }
        guard let serverStream = await accepted.next() else {
            throw BenchmarkError.connectionFailed
        }
        let hostConnection = await serverStream.apply(
            framing: SyncByteLengthFraming(),
            encoding: BinaryMessageEncoding()
        )
        let splitter = BenchmarkResponseSplitter(wrapping: hostConnection)
        let storage = InMemorySynchronousStorage()
        let hosted = await HostedStorage(hosting: storage, through: splitter)
        let serial = SerialReceiver(receiver: hosted)
        await splitter.setReceiver(serial).wait()
        let clientConnection = await client.apply(
            framing: SyncByteLengthFraming(),
            encoding: BinaryMessageEncoding()
        )
        let remote = await RemoteStorage(connection: clientConnection, requestTimeout: 30)
        return BenchmarkConnection(
            remote: remote,
            client: client,
            server: server,
            serverStream: serverStream,
            storage: storage,
            splitter: splitter,
            hosted: hosted,
            serial: serial
        )
    }

    func close() async {
        await client.close().wait()
        await server.stop()
    }
}

private struct Config {
    static let scenarios = [
        "small_sequential",
        "large",
        "nested_large",
        "mixed",
        "reads_sequential",
        "reads_pipelined"
    ]

    var iterations = 7
    var warmup = 2
    var smallDevices = 100
    var largeSamples = 6000
    var scenario = "all"

    static func parse(_ arguments: [String]) throws -> Config {
        var config = Config()
        var index = 0
        while index < arguments.count {
            guard index + 1 < arguments.count else {
                throw BenchmarkError.invalidArgument("missing value for \(arguments[index])")
            }
            let argument = arguments[index]
            let value = arguments[index + 1]
            switch argument {
            case "--iterations":
                guard let parsed = Int(value) else {
                    throw BenchmarkError.invalidArgument("invalid iterations \(value)")
                }
                config.iterations = parsed
            case "--warmup":
                guard let parsed = Int(value) else {
                    throw BenchmarkError.invalidArgument("invalid warmup \(value)")
                }
                config.warmup = parsed
            case "--small-devices":
                guard let parsed = Int(value) else {
                    throw BenchmarkError.invalidArgument("invalid small devices \(value)")
                }
                config.smallDevices = parsed
            case "--large-samples":
                guard let parsed = Int(value) else {
                    throw BenchmarkError.invalidArgument("invalid large samples \(value)")
                }
                config.largeSamples = parsed
            case "--scenario":
                config.scenario = value
            default:
                throw BenchmarkError.invalidArgument("unknown argument \(argument)")
            }
            index += 2
        }
        guard config.iterations > 0 else {
            throw BenchmarkError.invalidArgument("iterations must be greater than zero")
        }
        guard config.warmup >= 0 else {
            throw BenchmarkError.invalidArgument("warmup must not be negative")
        }
        guard config.smallDevices > 0, config.largeSamples > 0 else {
            throw BenchmarkError.invalidArgument("workload sizes must be greater than zero")
        }
        guard config.scenario == "all" || Self.scenarios.contains(config.scenario) else {
            throw BenchmarkError.invalidArgument("unknown scenario \(config.scenario)")
        }
        return config
    }

    func enabled(_ scenario: String) -> Bool {
        self.scenario == "all" || self.scenario == scenario
    }
}

private func devicePath(_ index: Int) -> Path {
    ["devices", "device-\(index)"]
}

private func largePath() -> Path {
    ["large"]
}

private func nestedPath() -> Path {
    ["nested"]
}

private func nestedChildPath(_ index: Int) -> Path {
    ["nested", "child-\(index)"]
}

private func nestedLayout(_ total: Int) -> [(child: Int, start: Int, count: Int)] {
    let children = min(40, total)
    let base = total / children
    let remainder = total % children
    return (0..<children).map { index in
        (
            child: index,
            start: index * base + min(index, remainder),
            count: base + (index < remainder ? 1 : 0)
        )
    }
}

private func largeSamples(_ start: Int, _ end: Int) -> [Sample] {
    (start..<end).map {
        Sample(
            value: .integer($0),
            timeIntervalSince1970: 1_700_000_000 + Double($0)
        )
    }
}

private func writeSmall(_ remote: RemoteStorage, _ index: Int) async {
    await remote.accept(
        SampleTree(
            value: .integer(index),
            timestamp: Timestamp(timeIntervalSince1970: 1_800_000_000 + Double(index))
        ),
        for: devicePath(index)
    ).wait()
}

private func assertSmall(_ tree: SampleTree, _ index: Int) throws {
    let values = tree.samples.map(\.value)
    guard values.count == 1, values[0] == .integer(index) else {
        throw BenchmarkError.unexpectedSmall(index, String(describing: values))
    }
}

private func readSmall(_ remote: RemoteStorage, _ index: Int) async throws {
    let tree = await remote.tree(
        for: devicePath(index),
        from: nil,
        to: nil,
        depth: nil,
        limitPerNode: nil
    )
    try assertSmall(tree, index)
}

private func smallDevice(_ remote: RemoteStorage, _ index: Int) async throws {
    await writeSmall(remote, index)
    try await readSmall(remote, index)
}

private func writeLargeChunk(
    _ remote: RemoteStorage,
    _ path: Path,
    _ start: Int,
    _ end: Int
) async {
    await remote.accept(SampleTree(samples: largeSamples(start, end)), for: path).wait()
}

private func writeLarge(
    _ remote: RemoteStorage,
    _ path: Path,
    _ total: Int,
    _ chunk: Int
) async {
    for start in stride(from: 0, to: total, by: chunk) {
        await writeLargeChunk(remote, path, start, min(start + chunk, total))
    }
}

private func readLarge(_ remote: RemoteStorage, _ path: Path, _ expected: Int) async throws {
    let tree = await remote.tree(for: path, from: nil, to: nil, depth: nil, limitPerNode: nil)
    guard tree.totalNumberOfSamples == expected else {
        throw BenchmarkError.unexpectedLarge(expected, tree.totalNumberOfSamples)
    }
}

private func withConnection(
    _ body: (BenchmarkConnection) async throws -> Void
) async throws {
    let connection = try await BenchmarkConnection.connect()
    do {
        try await body(connection)
        await connection.close()
    } catch {
        await connection.close()
        throw error
    }
}

private func smallSequential(_ config: Config) async throws {
    try await withConnection { connection in
        for index in 0..<config.smallDevices {
            try await smallDevice(connection.remote, index)
        }
    }
}

private func large(_ config: Config) async throws {
    try await withConnection { connection in
        let path = largePath()
        await writeLarge(connection.remote, path, config.largeSamples, 128)
        try await readLarge(connection.remote, path, config.largeSamples)
    }
}

private func nestedLarge(_ config: Config) async throws {
    try await withConnection { connection in
        let layout = nestedLayout(config.largeSamples)
        for item in layout {
            let path = nestedChildPath(item.child)
            for offset in stride(from: 0, to: item.count, by: 128) {
                let chunkStart = item.start + offset
                await writeLargeChunk(
                    connection.remote,
                    path,
                    chunkStart,
                    min(chunkStart + 128, item.start + item.count)
                )
            }
        }
        let tree = await connection.remote.tree(
            for: nestedPath(), from: nil, to: nil, depth: nil, limitPerNode: nil)
        guard tree.totalNumberOfSamples == config.largeSamples,
              tree.children.count == layout.count else {
            throw BenchmarkError.unexpectedNested("unexpected nested tree size")
        }
        for item in layout {
            guard let child = tree.children["child-\(item.child)"],
                  child.totalNumberOfSamples == item.count else {
                throw BenchmarkError.unexpectedNested("unexpected nested child \(item.child)")
            }
        }
    }
}

private func mixed(_ config: Config) async throws {
    try await withConnection { connection in
        let path = largePath()
        let mixedSmall = min(config.smallDevices, 48)
        var smallIndex = 0
        for start in stride(from: 0, to: config.largeSamples, by: 256) {
            let end = min(start + 256, config.largeSamples)
            await writeLargeChunk(connection.remote, path, start, end)
            for _ in 0..<2 where smallIndex < mixedSmall {
                try await smallDevice(connection.remote, smallIndex)
                smallIndex += 1
            }
        }
        while smallIndex < mixedSmall {
            try await smallDevice(connection.remote, smallIndex)
            smallIndex += 1
        }
        try await readLarge(connection.remote, path, config.largeSamples)
    }
}

private func reads(_ config: Config, pipelined: Bool) async throws {
    try await withConnection { connection in
        for index in 0..<config.smallDevices {
            await writeSmall(connection.remote, index)
        }
        if pipelined {
            try await withThrowingTaskGroup(of: Void.self) { group in
                for index in 0..<config.smallDevices {
                    let remote = connection.remote
                    group.addTask {
                        try await readSmall(remote, index)
                    }
                }
                for try await _ in group { }
            }
        } else {
            for index in 0..<config.smallDevices {
                try await readSmall(connection.remote, index)
            }
        }
    }
}

private func runScenario(_ config: Config, _ scenario: String) async throws {
    switch scenario {
    case "small_sequential":
        try await smallSequential(config)
    case "large":
        try await large(config)
    case "nested_large":
        try await nestedLarge(config)
    case "mixed":
        try await mixed(config)
    case "reads_sequential":
        try await reads(config, pipelined: false)
    case "reads_pipelined":
        try await reads(config, pipelined: true)
    default:
        throw BenchmarkError.invalidArgument("unknown scenario \(scenario)")
    }
}

private func measure(_ config: Config) async throws -> [String: [Double]] {
    var measurements: [String: [Double]] = [:]
    for scenario in Config.scenarios where config.enabled(scenario) {
        for _ in 0..<config.warmup {
            try await runScenario(config, scenario)
        }
        var durations: [Double] = []
        durations.reserveCapacity(config.iterations)
        for _ in 0..<config.iterations {
            let started = ContinuousClock.now
            try await runScenario(config, scenario)
            let elapsed = started.duration(to: ContinuousClock.now)
            durations.append(
                Double(elapsed.components.seconds) * 1_000_000
                    + Double(elapsed.components.attoseconds) / 1_000_000_000_000
            )
        }
        measurements[scenario] = durations
    }
    return measurements
}

private func selfTest() {
    let message = Message.samples(
        largeSamples(0, 6000),
        for: largePath(),
        inResponseTo: 7,
        totalMessages: 1
    )
    let parts = BenchmarkResponseSplitter.split(message)
    precondition(
        parts.count == 2
            && parts[0].data.samples.count == 5957
            && parts[1].data.samples.count == 43
            && parts[0].count == 2
            && parts[1].count == 2
            && parts[0].id == 7
            && parts[1].id == 7,
        "unexpected response split"
    )
    let independent = Message.samples(largeSamples(0, 6000), for: largePath())
    precondition(BenchmarkResponseSplitter.split(independent).count == 1, "independent data must not be split")
    print("ok Swift benchmark response splitter")
}

@main
struct SoilSwiftBenchmark {
    static func main() async throws {
        let arguments = Array(CommandLine.arguments.dropFirst())
        if arguments == ["self-test"] {
            selfTest()
            return
        }
        let config = try Config.parse(arguments)
        let measurements = try await measure(config)
        let data = try JSONSerialization.data(withJSONObject: measurements, options: [.sortedKeys])
        print(String(decoding: data, as: UTF8.self))
    }
}
