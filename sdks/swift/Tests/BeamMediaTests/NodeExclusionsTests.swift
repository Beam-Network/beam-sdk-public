import Foundation
import XCTest

@testable import BeamMediaCore

/// Directory exclusions name failed placements (docs/media-delivery.md 8.6, S56).
final class NodeExclusionsTests: XCTestCase {
    func testExclusionLastsUntilANewerEpoch() {
        var exclusions = NodeExclusions()
        exclusions.add("sfu-1", epoch: 3)
        exclusions.add("sfu-1", epoch: 3) // a later retry of the same recovery
        XCTAssertEqual(exclusions.nodes, ["sfu-1"])
        XCTAssertEqual(exclusions.epoch, 3)
        exclusions.observe(3)
        XCTAssertTrue(exclusions.contains("sfu-1"))
        exclusions.observe(5) // a join answered after Core re-placed the node
        XCTAssertFalse(exclusions.contains("sfu-1"))
        XCTAssertNil(exclusions.epoch)
    }

    func testNewestEpochOnly() {
        var exclusions = NodeExclusions()
        exclusions.add("relay-a", epoch: 4)
        exclusions.add("relay-b", epoch: 3) // failed in an older view: that placement is gone already
        XCTAssertEqual(exclusions.nodes, ["relay-a"])
        exclusions.add("relay-c", epoch: 6)
        XCTAssertEqual(exclusions.nodes, ["relay-c"])
        XCTAssertEqual(exclusions.epoch, 6)
    }

    func testANodeStillConnectedIsNotExcluded() {
        var exclusions = NodeExclusions()
        exclusions.addFailed("sfu-1", epoch: 5, connected: true)
        XCTAssertEqual(exclusions.nodes, [])
        XCTAssertNil(exclusions.epoch)
        exclusions.addFailed("sfu-1", epoch: 5, connected: false)
        XCTAssertEqual(exclusions.nodes, ["sfu-1"])
        XCTAssertEqual(exclusions.epoch, 5)
    }

    func testJoinRequestCarriesExcludeEpochWithExclusionsOnly() throws {
        let encoder = JSONEncoder()
        let excluding = try JSONSerialization.jsonObject(with: encoder.encode(
            JoinRequest(transport: .rtc, rttHints: nil, excludeNodeIds: ["sfu-1"], excludeEpoch: 3))) as? [String: Any]
        XCTAssertEqual(excluding?["exclude_node_ids"] as? [String], ["sfu-1"])
        XCTAssertEqual(excluding?["exclude_epoch"] as? Int, 3)
        let plain = try JSONSerialization.jsonObject(with: encoder.encode(
            JoinRequest(transport: .rtc, rttHints: nil, excludeNodeIds: [], excludeEpoch: 3))) as? [String: Any]
        XCTAssertNil(plain?["exclude_epoch"])
    }
}
