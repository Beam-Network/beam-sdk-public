import XCTest
@testable import BeamMediaCore

/// S63 and S64 in the Swift token code and key ring (docs/media-delivery.md 5.2, 7.3).
final class MediaBotContractTests: XCTestCase {
    func testKindClaimIsWrittenAfterMeta() throws {
        let claims = MediaTokenClaims(kid: "test-k1", project: "mprj_test0000000000000000000000", session: "msn_test0000000000000000000000",
                                      role: .publish, identity: "bot-lobby-dj", tracks: [.music], meta: "m", kind: .bot,
                                      iat: 1_798_761_300, exp: 1_798_764_900, nonce: "n0nce-bot-music-0008")
        try claims.validate()
        let payload = String(decoding: claims.canonicalPayload(), as: UTF8.self)
        XCTAssertTrue(payload.contains("\"meta\":\"m\",\"kind\":\"bot\",\"iat\":"), payload)
        var human = claims
        human.kind = nil
        XCTAssertFalse(String(decoding: human.canonicalPayload(), as: UTF8.self).contains("kind"), "an absent kind is not written")
    }

    func testMusicTracksAreAllocatedLikeCustomTracks() {
        let ring = MediaKeyRing(sessionId: "msn_test0000000000000000000000", token: "t",
                                provider: CallbackKeyProvider { _, _, _ in throw MediaTokenError(.malformed) })
        let start = SFrame.instance(forTrack: 0)
        let offset = { (instance: UInt32?) -> UInt32 in (instance! &- start) & 0xffffff }
        XCTAssertEqual(offset(ring.allocateInstance(source: .microphone)), 1)
        XCTAssertEqual(offset(ring.allocateInstance(source: .music)), 4)
        XCTAssertEqual(offset(ring.allocateInstance(source: .custom)), 5)
        XCTAssertEqual(offset(ring.allocateInstance(source: .music)), 6)
    }
}
