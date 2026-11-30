import Foundation

/// The event channel `beam.events.v1` (docs/media-delivery.md section 8.4).
public enum MediaEvents {
    public static let channelLabel = "beam.events.v1"
    public static let maxMessageBytes = 262_144
}

public struct Participant: Codable, Equatable, Sendable, Identifiable {
    public var participantId: String
    public var identity: String
    public var name: String?
    public var role: MediaTokenRole
    public var meta: String?
    public var joinedAtMs: Int64
    /// `bot` for a server-side participant, else `human` (S63; absent from older nodes).
    public var kind: ParticipantKind = .human
    /// What the participant does with the media, for consent badges (S65; empty by default).
    public var activities: [ParticipantActivity] = []

    public var id: String { participantId }

    enum CodingKeys: String, CodingKey {
        case participantId = "participant_id"
        case identity, name, role, meta
        case joinedAtMs = "joined_at_ms"
        case kind, activities
    }

    public init(participantId: String, identity: String, name: String?, role: MediaTokenRole, meta: String?, joinedAtMs: Int64,
                kind: ParticipantKind = .human, activities: [ParticipantActivity] = []) {
        self.participantId = participantId
        self.identity = identity
        self.name = name
        self.role = role
        self.meta = meta
        self.joinedAtMs = joinedAtMs
        self.kind = kind
        self.activities = activities
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        participantId = try c.decode(String.self, forKey: .participantId)
        identity = try c.decode(String.self, forKey: .identity)
        name = try c.decodeIfPresent(String.self, forKey: .name)
        role = try c.decode(MediaTokenRole.self, forKey: .role)
        meta = try c.decodeIfPresent(String.self, forKey: .meta)
        joinedAtMs = try c.decode(Int64.self, forKey: .joinedAtMs)
        // Values this SDK version does not know read as human / are skipped.
        kind = (try c.decodeIfPresent(String.self, forKey: .kind)).flatMap(ParticipantKind.init(rawValue:)) ?? .human
        activities = (try c.decodeIfPresent([String].self, forKey: .activities) ?? []).compactMap(ParticipantActivity.init(rawValue:))
    }
}

public struct TrackLayer: Codable, Equatable, Sendable {
    public var rid: String
    public var spatial: Int
    public var width: Int
    public var height: Int
    public var maxBitrateBps: Int

    enum CodingKeys: String, CodingKey {
        case rid, spatial, width, height
        case maxBitrateBps = "max_bitrate_bps"
    }
}

public struct TrackInfo: Codable, Equatable, Sendable, Identifiable {
    public enum Kind: String, Codable, Sendable { case audio, video }
    public var trackId: String
    public var participantId: String
    public var kind: Kind
    public var source: TrackSource
    public var codec: String
    public var muted: Bool
    public var layers: [TrackLayer]

    public var id: String { trackId }

    enum CodingKeys: String, CodingKey {
        case trackId = "track_id"
        case participantId = "participant_id"
        case kind, source, codec, muted, layers
    }
}

public struct ActiveSpeaker: Codable, Equatable, Sendable {
    public var participantId: String
    public var trackId: String
    /// RFC 6464 level, 0 (loudest) to 127 (silence).
    public var levelDbov: Int

    enum CodingKeys: String, CodingKey {
        case participantId = "participant_id"
        case trackId = "track_id"
        case levelDbov = "level_dbov"
    }
}

public struct LayerSelection: Codable, Equatable, Sendable {
    public var spatial: Int
    public var temporal: Int
}

/// A server message of the event channel.
public enum ServerEvent: Equatable, Sendable {
    case welcome(participantId: String, identity: String, role: MediaTokenRole, sessionId: String, nodeId: String, topologyEpoch: Int,
                 participants: [Participant], tracks: [TrackInfo], listeners: Int, snapshotComplete: Bool)
    case snapshot(participants: [Participant], tracks: [TrackInfo], complete: Bool)
    case listenerCount(Int)
    case participantJoined(Participant)
    case participantLeft(participantId: String, reason: String)
    case participantUpdated(Participant)
    case trackPublished(TrackInfo)
    case trackUnpublished(trackId: String, participantId: String)
    case trackMuted(trackId: String, participantId: String, muted: Bool)
    case activeSpeakers(speakers: [ActiveSpeaker], dominantId: String?)
    case slotAssigned(mid: String, trackId: String, participantId: String)
    case slotReleased(mid: String)
    case layerChanged(trackId: String, participantId: String, layer: LayerSelection, reason: String)
    case migrate(reason: String, afterMs: Int)
    case kicked(reason: String)
    /// `connectionId` (S68): the connection that ends; nil: the event channel's own.
    case connectionClosed(reason: String, connectionId: String? = nil)
    case answer(id: String, sdp: String)
    case ack(id: String)
    case error(id: String?, code: String, detail: String?)
    /// A message type this SDK version does not know (kept for forward compatibility).
    case unknown(type: String)
}

struct ServerEnvelope: Decodable {
    let type: String
    let seq: Int
    let tsMs: Int64
    let event: ServerEvent

    private enum Keys: String, CodingKey {
        case type, seq
        case tsMs = "ts_ms"
        case participantId = "participant_id", identity, role, sessionId = "session_id", nodeId = "node_id"
        case topologyEpoch = "topology_epoch", participants, tracks, listeners, snapshotComplete = "snapshot_complete", complete
        case participant, reason, track, trackId = "track_id", muted, speakers, dominantId = "dominant_id", mid, layer
        case afterMs = "after_ms", id, sdp, code, detail, connectionId = "connection_id"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: Keys.self)
        type = try c.decode(String.self, forKey: .type)
        seq = try c.decode(Int.self, forKey: .seq)
        tsMs = try c.decode(Int64.self, forKey: .tsMs)
        func s(_ key: Keys) throws -> String { try c.decode(String.self, forKey: key) }
        switch type {
        case "welcome":
            event = .welcome(participantId: try s(.participantId), identity: try s(.identity), role: try c.decode(MediaTokenRole.self, forKey: .role),
                             sessionId: try s(.sessionId), nodeId: try s(.nodeId), topologyEpoch: try c.decode(Int.self, forKey: .topologyEpoch),
                             participants: try c.decode([Participant].self, forKey: .participants), tracks: try c.decode([TrackInfo].self, forKey: .tracks),
                             listeners: try c.decode(Int.self, forKey: .listeners), snapshotComplete: try c.decode(Bool.self, forKey: .snapshotComplete))
        case "snapshot":
            event = .snapshot(participants: try c.decode([Participant].self, forKey: .participants), tracks: try c.decode([TrackInfo].self, forKey: .tracks),
                              complete: try c.decode(Bool.self, forKey: .complete))
        case "listener_count": event = .listenerCount(try c.decode(Int.self, forKey: .listeners))
        case "participant_joined": event = .participantJoined(try c.decode(Participant.self, forKey: .participant))
        case "participant_left": event = .participantLeft(participantId: try s(.participantId), reason: try s(.reason))
        case "participant_updated": event = .participantUpdated(try c.decode(Participant.self, forKey: .participant))
        case "track_published": event = .trackPublished(try c.decode(TrackInfo.self, forKey: .track))
        case "track_unpublished": event = .trackUnpublished(trackId: try s(.trackId), participantId: try s(.participantId))
        case "track_muted": event = .trackMuted(trackId: try s(.trackId), participantId: try s(.participantId), muted: try c.decode(Bool.self, forKey: .muted))
        case "active_speakers":
            event = .activeSpeakers(speakers: try c.decode([ActiveSpeaker].self, forKey: .speakers),
                                    dominantId: try c.decodeIfPresent(String.self, forKey: .dominantId))
        case "slot_assigned": event = .slotAssigned(mid: try s(.mid), trackId: try s(.trackId), participantId: try s(.participantId))
        case "slot_released": event = .slotReleased(mid: try s(.mid))
        case "layer_changed":
            event = .layerChanged(trackId: try s(.trackId), participantId: try s(.participantId),
                                  layer: try c.decode(LayerSelection.self, forKey: .layer), reason: try s(.reason))
        case "migrate": event = .migrate(reason: try s(.reason), afterMs: try c.decode(Int.self, forKey: .afterMs))
        case "kicked": event = .kicked(reason: try s(.reason))
        case "connection_closed": event = .connectionClosed(reason: try s(.reason), connectionId: try c.decodeIfPresent(String.self, forKey: .connectionId))
        case "answer": event = .answer(id: try s(.id), sdp: try s(.sdp))
        case "ack": event = .ack(id: try s(.id))
        case "error":
            event = .error(id: try c.decodeIfPresent(String.self, forKey: .id), code: try s(.code), detail: try c.decodeIfPresent(String.self, forKey: .detail))
        default: event = .unknown(type: type)
        }
    }
}

/// A client command of the event channel; each is answered by `ack` or `error` with its id.
public enum ClientCommand: Sendable {
    case subscribe(trackId: String, mid: String?, maxSpatial: Int?, maxTemporal: Int?, width: Int?, height: Int?)
    case unsubscribe(trackId: String)
    case mute(trackId: String, muted: Bool)
    case muteParticipant(participantId: String, trackId: String?)
    case kick(participantId: String, reason: String?)
    case offer(sdp: String)
    /// Replaces this participant's activities (S65).
    case setActivities([ParticipantActivity])
    /// One delivery receipt of a connection on this node (S68).
    case receipt(String)

    func json(id: String) -> String {
        func q(_ value: String) -> String { StrictJSON.quote(value) }
        func qn(_ value: String?) -> String { value.map(q) ?? "null" }
        func n(_ value: Int?) -> String { value.map(String.init) ?? "null" }
        switch self {
        case let .subscribe(trackId, mid, maxSpatial, maxTemporal, width, height):
            return "{\"type\":\"subscribe\",\"id\":\(q(id)),\"track_id\":\(q(trackId)),\"mid\":\(qn(mid)),\"max_spatial\":\(n(maxSpatial)),\"max_temporal\":\(n(maxTemporal)),\"width\":\(n(width)),\"height\":\(n(height)),\"rid\":null}"
        case let .unsubscribe(trackId):
            return "{\"type\":\"unsubscribe\",\"id\":\(q(id)),\"track_id\":\(q(trackId))}"
        case let .mute(trackId, muted):
            return "{\"type\":\"mute\",\"id\":\(q(id)),\"track_id\":\(q(trackId)),\"muted\":\(muted)}"
        case let .muteParticipant(participantId, trackId):
            return "{\"type\":\"mute_participant\",\"id\":\(q(id)),\"participant_id\":\(q(participantId)),\"track_id\":\(qn(trackId))}"
        case let .kick(participantId, reason):
            return "{\"type\":\"kick\",\"id\":\(q(id)),\"participant_id\":\(q(participantId)),\"reason\":\(qn(reason))}"
        case let .offer(sdp):
            return "{\"type\":\"offer\",\"id\":\(q(id)),\"sdp\":\(q(sdp))}"
        case let .setActivities(activities):
            return "{\"type\":\"set_activities\",\"id\":\(q(id)),\"activities\":[\(activities.map { q($0.rawValue) }.joined(separator: ","))]}"
        case let .receipt(receipt):
            return "{\"type\":\"receipt\",\"id\":\(q(id)),\"receipt\":\(q(receipt))}"
        }
    }
}

public struct EventCommandError: Error, CustomStringConvertible {
    public let code: String
    public let detail: String?
    public var description: String { detail.map { "\(code): \($0)" } ?? code }
}

/// Protocol state of one event channel, independent of the WebRTC data channel carrying it:
/// sequence checks, the welcome snapshot (welcome then `snapshot` messages until `complete`),
/// and command ids matched to `ack`, `error` or `answer`.
public final class EventChannelState: @unchecked Sendable {
    public typealias Send = @Sendable (String) -> Bool

    private let lock = NSLock()
    private var send: Send
    private var lastSeq = 0
    private var nextId = 1
    private var pending: [String: CheckedContinuation<ServerEvent, Error>] = [:]
    private var snapshot: (participants: [Participant], tracks: [TrackInfo])?
    /// Every server event in order, after snapshot assembly (welcome is delivered once complete).
    public var onEvent: (@Sendable (ServerEvent) -> Void)?
    /// A gap in `seq` (a lost or reordered message): the caller reconnects to resync.
    public var onGap: (@Sendable (_ expected: Int, _ got: Int) -> Void)?

    public init(send: @escaping Send) { self.send = send }

    public func rebind(send: @escaping Send) {
        lock.lock()
        self.send = send
        lastSeq = 0
        snapshot = nil
        lock.unlock()
    }

    /// Feeds one text message received on the channel.
    public func receive(_ text: String) {
        guard text.utf8.count <= MediaEvents.maxMessageBytes,
              let envelope = try? JSONDecoder().decode(ServerEnvelope.self, from: Data(text.utf8)) else { return }
        lock.lock()
        let expected = lastSeq + 1
        lastSeq = envelope.seq
        var deliver: ServerEvent? = envelope.event
        var resume: (CheckedContinuation<ServerEvent, Error>, Result<ServerEvent, Error>)?
        switch envelope.event {
        case let .welcome(participantId, identity, role, sessionId, nodeId, epoch, participants, tracks, listeners, complete):
            if complete {
                snapshot = nil
            } else {
                snapshot = (participants, tracks)
                deliver = nil
                pendingWelcome = (participantId, identity, role, sessionId, nodeId, epoch, listeners)
            }
        case let .snapshot(participants, tracks, complete):
            if var current = snapshot {
                current.participants += participants
                current.tracks += tracks
                if complete, let welcome = pendingWelcome {
                    deliver = .welcome(participantId: welcome.0, identity: welcome.1, role: welcome.2, sessionId: welcome.3, nodeId: welcome.4,
                                       topologyEpoch: welcome.5, participants: current.participants, tracks: current.tracks,
                                       listeners: welcome.6, snapshotComplete: true)
                    snapshot = nil
                    pendingWelcome = nil
                } else {
                    snapshot = current
                    deliver = nil
                }
            }
        case let .ack(id):
            if let continuation = pending.removeValue(forKey: id) { resume = (continuation, .success(envelope.event)) }
        case let .answer(id, _):
            if let continuation = pending.removeValue(forKey: id) { resume = (continuation, .success(envelope.event)) }
        case let .error(id, code, detail):
            if let id, let continuation = pending.removeValue(forKey: id) {
                resume = (continuation, .failure(EventCommandError(code: code, detail: detail)))
            }
        default: break
        }
        let onEvent = self.onEvent
        let onGap = self.onGap
        lock.unlock()
        if envelope.seq != expected { onGap?(expected, envelope.seq) }
        if let (continuation, result) = resume { continuation.resume(with: result) }
        if let deliver { onEvent?(deliver) }
    }

    private var pendingWelcome: (String, String, MediaTokenRole, String, String, Int, Int)?

    /// Sends a command and waits for its `ack` (or `answer` for `offer`); throws on `error`.
    @discardableResult
    public func command(_ command: ClientCommand, timeout: TimeInterval = 10) async throws -> ServerEvent {
        let id = nextCommandId()
        return try await withCheckedThrowingContinuation { continuation in
            lock.lock()
            pending[id] = continuation
            let send = self.send
            lock.unlock()
            if !send(command.json(id: id)) {
                fail(id: id, error: BeamMediaError.transport("event channel closed"))
                return
            }
            Task { [weak self] in
                try? await Task.sleep(nanoseconds: UInt64(timeout * 1_000_000_000))
                self?.fail(id: id, error: BeamMediaError.transport("event command \(id) timed out"))
            }
        }
    }

    /// Fails every pending command (channel closed).
    public func failAll(_ error: Error) {
        lock.lock()
        let all = pending
        pending.removeAll()
        lock.unlock()
        for (_, continuation) in all { continuation.resume(throwing: error) }
    }

    private func fail(id: String, error: Error) {
        lock.lock()
        let continuation = pending.removeValue(forKey: id)
        lock.unlock()
        continuation?.resume(throwing: error)
    }

    private func nextCommandId() -> String {
        lock.lock()
        defer { lock.unlock() }
        let id = "c\(nextId)"
        nextId += 1
        return id
    }
}
