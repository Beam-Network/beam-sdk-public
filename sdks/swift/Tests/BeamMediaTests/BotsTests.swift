import Foundation
import XCTest

@testable import BeamMediaCore

/// Media bots (docs/media-delivery.md S63–S65): participant kind and activities, the music source.
final class BotsTests: XCTestCase {
    private func envelope(_ json: String) throws -> ServerEnvelope {
        try JSONDecoder().decode(ServerEnvelope.self, from: Data(json.utf8))
    }

    func testParticipantCarriesKindAndActivities() throws {
        let event = try envelope("""
        {"type":"participant_updated","seq":1,"ts_ms":1,"participant":{"participant_id":"p_bot","identity":"notetaker","name":null,
        "role":"subscribe","meta":null,"joined_at_ms":1,"kind":"bot","activities":["recording","transcribing","dancing"]}}
        """).event
        guard case let .participantUpdated(participant) = event else { return XCTFail("\(event)") }
        XCTAssertEqual(participant.kind, .bot)
        XCTAssertEqual(participant.activities, [.recording, .transcribing]) // an unknown value is skipped
    }

    func testOlderNodeParticipantIsAHumanWithoutActivities() throws {
        let event = try envelope("""
        {"type":"participant_joined","seq":1,"ts_ms":1,"participant":{"participant_id":"p_1","identity":"alice","name":null,
        "role":"publish","meta":null,"joined_at_ms":1}}
        """).event
        guard case let .participantJoined(participant) = event else { return XCTFail("\(event)") }
        XCTAssertEqual(participant.kind, .human)
        XCTAssertEqual(participant.activities, [])
    }

    func testMusicTrack() throws {
        let event = try envelope("""
        {"type":"track_published","seq":1,"ts_ms":1,"track":{"track_id":"t_1","participant_id":"p_dj","kind":"audio","source":"music",
        "codec":"opus","muted":false,"layers":[]}}
        """).event
        guard case let .trackPublished(track) = event else { return XCTFail("\(event)") }
        XCTAssertEqual(track.source, .music)
    }

    func testSetActivitiesCommand() {
        XCTAssertEqual(ClientCommand.setActivities([.recording, .assisting]).json(id: "c1"),
                       "{\"type\":\"set_activities\",\"id\":\"c1\",\"activities\":[\"recording\",\"assisting\"]}")
        XCTAssertEqual(ClientCommand.setActivities([]).json(id: "c2"), "{\"type\":\"set_activities\",\"id\":\"c2\",\"activities\":[]}")
        XCTAssertEqual(ParticipantActivity.normalized([.assisting, .recording, .assisting]), [.recording, .assisting])
    }

    func testStereoReceive() {
        let sdp = ["v=0", "m=audio 9 UDP/TLS/RTP/SAVPF 111", "a=mid:0", "a=rtpmap:111 opus/48000/2", "a=fmtp:111 minptime=10;useinbandfec=1",
                   "m=audio 9 UDP/TLS/RTP/SAVPF 109", "a=mid:1", "a=rtpmap:109 opus/48000/2",
                   "m=video 9 UDP/TLS/RTP/SAVPF 96", "a=mid:2", "a=rtpmap:96 VP8/90000"].joined(separator: "\r\n") + "\r\n"
        let out = OpusSDP.stereoReceive(sdp)
        XCTAssertTrue(out.contains("a=fmtp:111 minptime=10;useinbandfec=1;stereo=1\r\n"))
        XCTAssertTrue(out.contains("a=rtpmap:109 opus/48000/2\r\na=fmtp:109 minptime=10;useinbandfec=1;stereo=1\r\n"))
        XCTAssertFalse(out.contains("a=fmtp:96"))
        XCTAssertEqual(OpusSDP.stereoReceive(out), out) // idempotent
    }
}
