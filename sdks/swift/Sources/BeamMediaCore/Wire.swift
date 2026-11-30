import Foundation

/// SDK identity sent in joins and beacons (section 8.1): `beam-ios/<semver>`, platform `ios`.
/// Apple platforms all report `ios`: they share AVPlayer's missing EME ClearKey (section 12.2).
public enum BeamMediaSDK {
    public static let version = "0.1.0"
    public static let client = MediaClient(sdk: "beam-ios/\(version)", platform: "ios")
}

public struct MediaClient: Codable, Equatable, Sendable {
    public var sdk: String
    public var platform: String
}

/// Error body of every media HTTP route: `{"error", "detail", "retry_after_ms"?, "field"?}`.
public struct MediaErrorBody: Codable, Equatable, Sendable {
    public var error: String
    public var detail: String?
    public var retryAfterMs: Int?
    /// `400 unknown_field` only (section 9.2): the first request key the route does not define, as
    /// a dotted path (`client.foo`, `rtt_hints.0.x`).
    public var field: String?

    enum CodingKeys: String, CodingKey {
        case error, detail, field
        case retryAfterMs = "retry_after_ms"
    }

    static func decode(_ data: Data) -> MediaErrorBody? {
        try? JSONDecoder().decode(MediaErrorBody.self, from: data)
    }
}

/// Every media failure of the SDK. `mediaCode` is the contract's code (token_*, directory, node,
/// event-channel and integrity codes, or an SDK code); `code` is the SDK-wide coarse vocabulary.
public enum BeamMediaError: Error, CustomStringConvertible {
    /// A token_* code from a directory or node (401/403), or a local parse failure.
    case token(MediaTokenErrorCode, detail: String?)
    /// A directory or node error code (sections 8.3, 8.5) or an event-channel code (8.4).
    /// `400 unknown_field` (section 9.2) is `.service(code: "unknown_field", …)`; its detail names
    /// the first request key the route does not define (the body's `field`, `MediaErrorBody.field`).
    case service(code: String, status: Int, detail: String?, retryAfterMs: Int?)
    case http(status: Int, body: MediaErrorBody?)
    /// The session is `protected` and this platform has no EME ClearKey (section 12.2).
    case protectedUnsupported
    /// An e2ee session joined without a key provider.
    case e2eeKeyProviderRequired
    /// The libwebrtc build has no frame encryptor hook.
    case e2eeUnsupported
    case invalidKeyDocument(String)
    case invalidResponse(String)
    case manifest(SegmentManifestErrorCode)
    case integrity(String)
    case iceFailed
    case connectionFailed(String)
    case timeout(String)
    case transport(String)
    case unsupported(String)
    case closed

    /// The contract or SDK code (the browser SDK's `mediaCode`).
    public var mediaCode: String {
        switch self {
        case let .token(code, _): return code.rawValue
        case let .service(code, _, _, _): return code
        case let .http(status, body): return body?.error ?? "http_\(status)"
        case .protectedUnsupported: return "protected_unsupported"
        case .e2eeKeyProviderRequired: return "e2ee_key_provider_required"
        case .e2eeUnsupported: return "e2ee_unsupported"
        case .invalidKeyDocument: return "invalid_key_document"
        case .invalidResponse: return "invalid_response"
        case let .manifest(code): return code.rawValue
        case let .integrity(code): return code
        case .iceFailed: return "ice_failed"
        case .connectionFailed: return "connection_failed"
        case .timeout: return "timeout"
        case .transport: return "network"
        case .unsupported: return "unsupported"
        case .closed: return "closed"
        }
    }

    /// SDK-wide vocabulary: auth_failed, forbidden, not_found, conflict, rate_limited, unavailable,
    /// network, invalid, integrity, unsupported, closed.
    public var code: String {
        switch self {
        case let .token(code, _):
            return code == .roleForbidden || code == .trackForbidden ? "forbidden" : "auth_failed"
        case let .service(code, status, _, _):
            if code == "rate_limited" || status == 429 { return "rate_limited" }
            if status == 403 { return "forbidden" }
            if status == 404 || status == 410 { return "not_found" }
            if status == 409 { return "conflict" }
            if status == 400 || status == 415 { return "invalid" }
            return "unavailable"
        case let .http(status, _):
            return status >= 500 ? "unavailable" : status == 401 ? "auth_failed" : status == 403 ? "forbidden" : "invalid"
        case .protectedUnsupported, .e2eeUnsupported, .unsupported: return "unsupported"
        case .e2eeKeyProviderRequired, .invalidKeyDocument, .invalidResponse: return "invalid"
        case .manifest, .integrity: return "integrity"
        case .iceFailed, .connectionFailed, .timeout: return "unavailable"
        case .transport: return "network"
        case .closed: return "closed"
        }
    }

    public var description: String {
        switch self {
        case let .token(code, detail): return detail.map { "\(code.rawValue): \($0)" } ?? code.rawValue
        case let .service(code, status, detail, _): return "\(code) (\(status))" + (detail.map { ": \($0)" } ?? "")
        case let .http(status, body): return "HTTP \(status)" + (body.map { ": \($0.error)" } ?? "")
        case .protectedUnsupported: return "protected_unsupported: protected sessions need EME ClearKey, which Apple players lack"
        case .e2eeKeyProviderRequired: return "e2ee_key_provider_required: the session is e2ee, pass options.e2ee"
        case .e2eeUnsupported: return "e2ee_unsupported: this libwebrtc build has no frame encryptor hook"
        case let .invalidKeyDocument(what): return "invalid beam-media-keys/v1 document: \(what)"
        case let .invalidResponse(what): return "invalid response: \(what)"
        case let .manifest(code): return "segment manifest: \(code.rawValue)"
        case let .integrity(code): return "integrity: \(code)"
        case .iceFailed: return "ice_failed"
        case let .connectionFailed(what): return "connection_failed: \(what)"
        case let .timeout(what): return "timeout: \(what)"
        case let .transport(what): return "network: \(what)"
        case let .unsupported(what): return "unsupported: \(what)"
        case .closed: return "closed"
        }
    }

    /// A 401 of a directory or node (token refused, or a playback credential `credential_expired`,
    /// `credential_invalid`, `credential_session_mismatch`, whatever the body): playback re-joins and
    /// fetches a fresh multivariant playlist (section 12.1).
    public var isUnauthorized: Bool {
        switch self {
        case let .token(code, _): return code != .roleForbidden && code != .trackForbidden
        case let .service(_, status, _, _): return status == 401
        case let .http(status, _): return status == 401
        default: return false
        }
    }

    /// A node ended an HLS connection for its receipts (S68): a new multivariant request opens another.
    var isReceiptRefusal: Bool {
        if case let .service(code, 403, _, _) = self { return code == "receipt_missing" || code == "receipt_mismatch" }
        return false
    }

    /// Whether playback cannot continue past it by retrying: a token error, a refusal (401/403 after
    /// the player's own re-join), or an ended, unknown, revoked or unplayable session.
    public var endsPlayback: Bool {
        let final: Set<String> = ["session_ended", "session_not_found", "token_revoked", "protected_unsupported"]
        switch self {
        case .token, .protectedUnsupported: return true
        case let .service(code, status, _, _): return status == 401 || status == 403 || final.contains(code)
        case let .http(status, _): return status == 401 || status == 403 || status == 410
        default: return false
        }
    }

    /// Whether re-joining the directory (other node, fresh endpoints) may fix it.
    public var shouldRejoin: Bool {
        switch self {
        case let .service(code, _, _, _):
            return ["session_full", "draining", "topology_expired", "resource_gone", "not_found", "no_capacity", "topology_pending"].contains(code)
        case .transport, .http, .iceFailed, .timeout, .connectionFailed: return true
        default: return false
        }
    }

    /// Maps a non-2xx response of a directory or node to its error.
    static func from(status: Int, data: Data) -> BeamMediaError {
        guard let body = MediaErrorBody.decode(data) else { return .http(status: status, body: nil) }
        if body.error == "protected_unsupported" { return .protectedUnsupported }
        if let code = MediaTokenErrorCode(rawValue: body.error) { return .token(code, detail: body.detail) }
        // unknown_field: the detail always names the key (`field`), even when the body has no detail.
        let detail = body.error == "unknown_field" && body.detail == nil ? body.field.map { "\($0) is not a field of this request" } : body.detail
        return .service(code: body.error, status: status, detail: detail, retryAfterMs: body.retryAfterMs)
    }
}

/// Why the SDK asks a `TokenSource` function for a token.
public enum TokenRequestReason: String, Sendable {
    /// First join.
    case initial
    /// The current token expired; a re-join needs a fresh one.
    case expired
    /// A re-join (reconnect, migrate, edge refresh).
    case rejoin
}

/// A media token, or a function the SDK calls for one (the browser SDK's `TokenSource`). Pass a
/// function whenever a session may outlive its token.
public enum TokenSource: Sendable, ExpressibleByStringLiteral {
    case token(String)
    case provider(@Sendable (TokenRequestReason) async throws -> String)

    public init(stringLiteral value: String) { self = .token(value) }

    public func resolve(_ reason: TokenRequestReason) async throws -> String {
        switch self {
        case let .token(value): return value
        case let .provider(fetch): return try await fetch(reason)
        }
    }

    /// Whether a fresh token can be obtained after expiry.
    public var canRefresh: Bool {
        if case .provider = self { return true }
        return false
    }
}

// MARK: - Directory join (section 8.1, 8.2)

public enum MediaTransport: String, Codable, Sendable {
    case rtc, hls, auto
}

public struct RTTHint: Codable, Equatable, Sendable {
    public var region: String
    public var rttMs: Int
    public init(region: String, rttMs: Int) {
        self.region = region
        self.rttMs = rttMs
    }
    enum CodingKeys: String, CodingKey {
        case region
        case rttMs = "rtt_ms"
    }
}

public struct JoinRequest: Encodable, Sendable {
    public var schemaVersion = "media-join/v1"
    public var transport: MediaTransport
    public var rttHints: [RTTHint]?
    public var excludeNodeIds: [String]?
    /// The `topology_epoch` of the join whose endpoints failed (S56): the directory ignores
    /// `excludeNodeIds` once the session's epoch is greater (a node re-placed under its id).
    public var excludeEpoch: Int?
    public var client: MediaClient? = BeamMediaSDK.client
    /// The client's Ed25519 receipt public key (S68); a directory from before S68 refuses it.
    public var receiptKey: String?

    enum CodingKeys: String, CodingKey {
        case schemaVersion = "schema_version"
        case transport
        case rttHints = "rtt_hints"
        case excludeNodeIds = "exclude_node_ids"
        case excludeEpoch = "exclude_epoch"
        case client
        case receiptKey = "receipt_key"
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(schemaVersion, forKey: .schemaVersion)
        try container.encode(transport, forKey: .transport)
        // Optional fields are absent rather than null (strict schema).
        if let rttHints, !rttHints.isEmpty { try container.encode(Array(rttHints.prefix(16)), forKey: .rttHints) }
        if let excludeNodeIds, !excludeNodeIds.isEmpty {
            try container.encode(Array(excludeNodeIds.suffix(32)), forKey: .excludeNodeIds)
            if let excludeEpoch, excludeEpoch >= 1 { try container.encode(excludeEpoch, forKey: .excludeEpoch) }
        }
        if let client { try container.encode(client, forKey: .client) }
        if let receiptKey { try container.encode(receiptKey, forKey: .receiptKey) }
    }
}

public enum DeliveryProfile: String, Codable, Sendable {
    case interactive, stage, broadcast, vod
}

public struct MediaProtection: Codable, Equatable, Sendable {
    public var mode: String
    public var frameScheme: String?
    public var keyProvider: String?
    public var segmentEncryption: String?

    enum CodingKeys: String, CodingKey {
        case mode
        case frameScheme = "frame_scheme"
        case keyProvider = "key_provider"
        case segmentEncryption = "segment_encryption"
    }

    public var isE2EE: Bool { mode == "e2ee" }
    public var isProtected: Bool { mode == "protected" }
}

public struct JoinEndpoint: Codable, Equatable, Sendable {
    public var nodeId: String
    public var role: String
    public var region: String
    public var url: URL
    public var rank: Int

    enum CodingKeys: String, CodingKey {
        case nodeId = "node_id"
        case role, region, url, rank
    }
}

public struct IceServerInfo: Codable, Equatable, Sendable {
    public var urls: [String]
    public var username: String?
    public var credential: String?
}

public struct ManifestKey: Codable, Equatable, Sendable {
    public var nodeId: String
    public var sessionId: String
    public var publicKey: String
    /// Recordings only (section 8.2, S32): the packager generation whose pages (under
    /// `g<generation>/`) this key signed. A live join lists one entry without it.
    public var generation: Int?

    public init(nodeId: String, sessionId: String, publicKey: String, generation: Int? = nil) {
        self.nodeId = nodeId
        self.sessionId = sessionId
        self.publicKey = publicKey
        self.generation = generation
    }

    enum CodingKeys: String, CodingKey {
        case nodeId = "node_id"
        case sessionId = "session_id"
        case publicKey = "public_key"
        case generation
    }
}

public struct JoinResponse: Codable, Equatable, Sendable {
    public struct RTC: Codable, Equatable, Sendable {
        public var publish: [JoinEndpoint]
        public var subscribe: [JoinEndpoint]
        public var iceServers: [IceServerInfo]
        enum CodingKeys: String, CodingKey {
            case publish, subscribe
            case iceServers = "ice_servers"
        }
    }

    public struct HLS: Codable, Equatable, Sendable {
        public var edges: [JoinEndpoint]
        public var manifestKeys: [ManifestKey]
        public var contentKeyUrl: URL?
        enum CodingKeys: String, CodingKey {
            case edges
            case manifestKeys = "manifest_keys"
            case contentKeyUrl = "content_key_url"
        }
    }

    public struct Beacon: Codable, Equatable, Sendable {
        public var url: URL
        public var intervalMs: Int
        enum CodingKeys: String, CodingKey {
            case url
            case intervalMs = "interval_ms"
        }
    }

    /// The receipt grant to give to nodes and how often to sign (S68): only for a join with `receipt_key`,
    /// from a directory that issues grants.
    public struct Receipts: Codable, Equatable, Sendable {
        public var grant: String
        public var intervalMs: Int64
        enum CodingKeys: String, CodingKey {
            case grant
            case intervalMs = "interval_ms"
        }
    }

    public var schemaVersion: String
    public var sessionId: String
    public var projectId: String?
    public var deliveryProfile: DeliveryProfile
    public var role: MediaTokenRole
    public var identity: String
    public var topologyEpoch: Int
    public var expiresAtMs: Int64
    public var protection: MediaProtection
    public var rtc: RTC?
    public var hls: HLS?
    public var beacon: Beacon
    public var receipts: Receipts?

    enum CodingKeys: String, CodingKey {
        case schemaVersion = "schema_version"
        case sessionId = "session_id"
        case projectId = "project_id"
        case deliveryProfile = "delivery_profile"
        case role, identity
        case topologyEpoch = "topology_epoch"
        case expiresAtMs = "expires_at_ms"
        case protection, rtc, hls, beacon, receipts
    }

    public var expiresAt: Date { Date(timeIntervalSince1970: Double(expiresAtMs) / 1000) }
}

// MARK: - Node ICE (section 8.5)

public struct IceResponse: Codable, Sendable {
    public var iceServers: [IceServerInfo]
    public var expiresAtMs: Int64
    enum CodingKeys: String, CodingKey {
        case iceServers = "ice_servers"
        case expiresAtMs = "expires_at_ms"
    }
}

// MARK: - QoE beacons (section 9.7)

public struct QoEBeacon: Encodable, Sendable {
    public struct ErrorCount: Encodable, Sendable {
        public var code: String
        public var count: Int
        public init(code: String, count: Int) {
            self.code = code
            self.count = count
        }
    }

    public var schemaVersion = "beam-media-qoe/v1"
    public var sessionId: String
    public var nodeId: String
    public var transport: String
    public var periodStartMs: Int64
    public var periodEndMs: Int64
    public var bytesReceived: Int64 = 0
    public var mediaMs: Int64 = 0
    public var stalls: Int = 0
    public var stallMs: Int64 = 0
    public var rttMs: Int?
    public var jitterMs: Int?
    public var packetLossPpm: Int?
    public var latencyMs: Int?
    public var framesDecoded: Int64?
    public var framesDropped: Int64?
    public var bitrateBps: Int64?
    public var renditionId: String?
    public var edgeSwitches: Int = 0
    public var errors: [ErrorCount] = []
    public var client = BeamMediaSDK.client

    enum CodingKeys: String, CodingKey {
        case schemaVersion = "schema_version"
        case sessionId = "session_id"
        case nodeId = "node_id"
        case transport
        case periodStartMs = "period_start_ms"
        case periodEndMs = "period_end_ms"
        case bytesReceived = "bytes_received"
        case mediaMs = "media_ms"
        case stalls
        case stallMs = "stall_ms"
        case rttMs = "rtt_ms"
        case jitterMs = "jitter_ms"
        case packetLossPpm = "packet_loss_ppm"
        case latencyMs = "latency_ms"
        case framesDecoded = "frames_decoded"
        case framesDropped = "frames_dropped"
        case bitrateBps = "bitrate_bps"
        case renditionId = "rendition_id"
        case edgeSwitches = "edge_switches"
        case errors, client
    }

    public init(sessionId: String, nodeId: String, transport: String, periodStartMs: Int64, periodEndMs: Int64) {
        self.sessionId = sessionId
        self.nodeId = nodeId
        self.transport = transport
        self.periodStartMs = periodStartMs
        self.periodEndMs = periodEndMs
    }

    /// Nullable fields are written as null, never omitted (strict schema).
    public func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(schemaVersion, forKey: .schemaVersion)
        try c.encode(sessionId, forKey: .sessionId)
        try c.encode(nodeId, forKey: .nodeId)
        try c.encode(transport, forKey: .transport)
        try c.encode(periodStartMs, forKey: .periodStartMs)
        try c.encode(periodEndMs, forKey: .periodEndMs)
        try c.encode(max(0, bytesReceived), forKey: .bytesReceived)
        try c.encode(max(0, mediaMs), forKey: .mediaMs)
        try c.encode(max(0, stalls), forKey: .stalls)
        try c.encode(max(0, stallMs), forKey: .stallMs)
        try c.encode(rttMs, forKey: .rttMs)
        try c.encode(jitterMs, forKey: .jitterMs)
        try c.encode(packetLossPpm.map { min(max($0, 0), 1_000_000) }, forKey: .packetLossPpm)
        try c.encode(latencyMs, forKey: .latencyMs)
        try c.encode(framesDecoded, forKey: .framesDecoded)
        try c.encode(framesDropped, forKey: .framesDropped)
        try c.encode(bitrateBps, forKey: .bitrateBps)
        try c.encode(renditionId.map { String($0.prefix(32)) }, forKey: .renditionId)
        try c.encode(max(0, edgeSwitches), forKey: .edgeSwitches)
        try c.encode(Array(errors.filter { $0.count >= 1 }.prefix(16)), forKey: .errors)
        try c.encode(client, forKey: .client)
    }
}
