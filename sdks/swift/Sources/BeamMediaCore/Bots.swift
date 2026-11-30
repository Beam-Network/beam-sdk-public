import Foundation

// Media bots (docs/media-delivery.md S63–S65): participant kind and activities, the `music` track
// source and stereo Opus.

/// What a participant does with the media (S65); show it for consent. `recording` and
/// `transcribing` are for bot participants only (the node answers `forbidden` otherwise).
public enum ParticipantActivity: String, Codable, CaseIterable, Sendable {
    case recording, transcribing, translating, assisting

    /// At most this many activities per participant.
    public static let maxCount = 4

    /// The set of a `set_activities` command: deduplicated, in canonical order; nil above `maxCount`.
    public static func normalized(_ activities: [ParticipantActivity]) -> [ParticipantActivity]? {
        let unique = Set(activities)
        guard unique.count <= maxCount else { return nil }
        return allCases.filter(unique.contains)
    }
}

/// Opus SDP parameters (S64).
public enum OpusSDP {
    /// The Opus fmtp of a WHEP audio receive slot (`OPUS_FMTP_WHEP_SLOT`): the receiver accepts stereo.
    public static let whepSlot = "minptime=10;useinbandfec=1;stereo=1"

    /// Offers `whepSlot` on every audio section: the receiver's decoder follows its own description,
    /// so `music` tracks play in stereo; mono tracks are unchanged.
    public static func stereoReceive(_ sdp: String) -> String {
        rewrite(sdp) { _ in true }
    }

    /// Writes `whepSlot` as the Opus fmtp of the audio sections `select` picks by position.
    static func rewrite(_ sdp: String, select: (Int) -> Bool) -> String {
        let lines = sdp.components(separatedBy: "\r\n").flatMap { $0.components(separatedBy: "\n") }.filter { !$0.isEmpty }
        var out: [String] = []
        var section: [String] = []
        var index = -1
        func flush() {
            if index >= 0, select(index) { out += withStereo(section) } else { out += section }
            section = []
        }
        for line in lines {
            if line.hasPrefix("m=") {
                flush()
                index += 1
            }
            section.append(line)
        }
        flush()
        return out.joined(separator: "\r\n") + "\r\n"
    }

    private static func withStereo(_ section: [String]) -> [String] {
        guard section.first?.hasPrefix("m=audio") == true,
              let rtpmap = section.first(where: { $0.hasPrefix("a=rtpmap:") && $0.lowercased().contains(" opus/") }),
              let pt = rtpmap.dropFirst("a=rtpmap:".count).split(separator: " ").first else { return section }
        let prefix = "a=fmtp:\(pt) "
        if section.contains(where: { $0.hasPrefix(prefix) }) {
            return section.map { $0.hasPrefix(prefix) ? prefix + whepSlot : $0 }
        }
        var out = section
        if let at = section.firstIndex(of: rtpmap) { out.insert(prefix + whepSlot, at: at + 1) }
        return out
    }
}
