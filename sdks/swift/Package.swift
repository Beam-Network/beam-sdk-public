// swift-tools-version:5.9
//
// Beam media SDK for iOS: calls, stages and LL-HLS playback
// on Beam's media network. libwebrtc comes from the WebRTC-SDK binary distribution (BSD-3-Clause
// WebRTC sources, MIT packaging), declared here and downloaded by SwiftPM, never vendored.
import PackageDescription

let package = Package(
    name: "BeamMedia",
    platforms: [
        .iOS(.v15),
        // macOS is supported for development builds and the vector checks.
        .macOS(.v12),
    ],
    products: [
        .library(name: "BeamMedia", targets: ["BeamMedia"]),
        .library(name: "BeamMediaCore", targets: ["BeamMediaCore"]),
    ],
    dependencies: [
        // Pinned exactly: BeamWebRTCCrypto implements libwebrtc's C++ frame encryptor and decryptor
        // interfaces, whose layout is checked against this release (see webrtc_abi.h).
        .package(url: "https://github.com/webrtc-sdk/Specs.git", exact: "150.7871.8"),
    ],
    targets: [
        // Contracts and protocol logic in pure Swift (Foundation, CryptoKit, Network): tokens,
        // beam-sframe-v1, key documents and providers, directory, events, WHIP/WHEP, manifests, beacons.
        .target(name: "BeamMediaCore"),
        // libwebrtc FrameEncryptorInterface / FrameDecryptorInterface implemented in Objective-C++,
        // forwarding every encoded frame to a Swift transformer.
        .target(
            name: "BeamWebRTCCrypto",
            dependencies: [.product(name: "WebRTC", package: "Specs")]
        ),
        .target(
            name: "BeamMedia",
            dependencies: [
                "BeamMediaCore",
                "BeamWebRTCCrypto",
                .product(name: "WebRTC", package: "Specs"),
            ]
        ),
        // Command-line example (macOS build of the SDK): joins a call, stage or broadcast from env vars.
        .executableTarget(name: "BeamMediaExample", dependencies: ["BeamMedia", "BeamMediaCore"]),
        .testTarget(
            name: "BeamMediaTests",
            dependencies: ["BeamMediaCore"],
            resources: [.copy("Resources/vectors")]
        ),
    ],
    cxxLanguageStandard: .cxx17
)
