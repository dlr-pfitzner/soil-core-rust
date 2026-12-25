// swift-tools-version: 6.2
import Foundation
import PackageDescription

let corePath = ProcessInfo.processInfo.environment["SOIL_SWIFT_CORE"] ?? "../soil-core-swift"
let swiftSettings: [SwiftSetting] = [
    .enableUpcomingFeature("NonisolatedNonsendingByDefault"),
    .enableUpcomingFeature("InferIsolatedConformances")
]

let package = Package(
    name: "SoilSwiftBenchmark",
    dependencies: [
        .package(path: corePath)
    ],
    targets: [
        .executableTarget(
            name: "SoilSwiftBenchmark",
            dependencies: [
                .product(name: "Soil", package: "soil-core-swift"),
                .product(name: "SoilSocket", package: "soil-core-swift")
            ],
            swiftSettings: swiftSettings
        ),
        .executableTarget(
            name: "SoilSwiftComposition",
            dependencies: [
                .product(name: "Soil", package: "soil-core-swift"),
                .product(name: "SoilSocket", package: "soil-core-swift")
            ],
            swiftSettings: swiftSettings
        )
    ]
)
