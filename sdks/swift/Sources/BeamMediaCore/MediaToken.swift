import CryptoKit
import Foundation

/// beam-media-token/v1 (docs/media-delivery.md section 5). The SDK parses tokens to learn the
/// session, role and expiry; `MediaTokenVerifier` implements the full offline verification of
/// section 5.4 (used by the vector checks and by apps that verify tokens themselves).
public enum MediaTokenRole: String, Codable, CaseIterable, Sendable {
    case subscribe, publish, admin

    var rank: Int {
        switch self {
        case .subscribe: return 1
        case .publish: return 2
        case .admin: return 3
        }
    }

    /// `admin` includes `publish`, `publish` includes `subscribe`.
    public func includes(_ other: MediaTokenRole) -> Bool { rank >= other.rank }
}

public enum TrackSource: String, Codable, CaseIterable, Sendable {
    case microphone, camera, screen
    case screenAudio = "screen_audio"
    case custom
    /// S64: stereo audio without DTX, never a speaker.
    case music

    /// Track number of the SFrame instance (section 7.3: camera 0, microphone 1, screen 2, ...).
    public var trackNumber: UInt32 {
        switch self {
        case .camera: return 0
        case .microphone: return 1
        case .screen: return 2
        case .screenAudio: return 3
        // custom and music: allocated from 4 upward per sender (MediaKeyRing.allocateInstance).
        case .custom, .music: return 4
        }
    }
}

/// Participant kind (S63): the optional `kind` claim; absent means `human`.
public enum ParticipantKind: String, Codable, CaseIterable, Sendable {
    case human, bot
}

public let broadRegions: Set<String> = ["wnam", "enam", "sam", "weur", "eeur", "apac", "oc", "afr", "me"]

public enum MediaTokenErrorCode: String, Sendable {
    case malformed = "token_malformed"
    case unsupportedVersion = "token_unsupported_version"
    case keyUnknown = "token_key_unknown"
    case signatureInvalid = "token_signature_invalid"
    case claimsInvalid = "token_claims_invalid"
    case audienceMismatch = "token_audience_mismatch"
    case projectMismatch = "token_project_mismatch"
    case sessionMismatch = "token_session_mismatch"
    case notYetValid = "token_not_yet_valid"
    case expired = "token_expired"
    case revoked = "token_revoked"
    case roleForbidden = "token_role_forbidden"
    case grantOnly = "token_grant_only"
    case trackForbidden = "token_track_forbidden"
}

public struct MediaTokenError: Error, CustomStringConvertible, Equatable {
    public let code: MediaTokenErrorCode
    public let detail: String
    public init(_ code: MediaTokenErrorCode, _ detail: String = "") {
        self.code = code
        self.detail = detail
    }
    public var description: String { detail.isEmpty ? code.rawValue : "\(code.rawValue): \(detail)" }
}

public struct MediaTokenClaims: Equatable, Sendable {
    public var aud: String
    public var kid: String
    public var project: String
    public var session: String
    public var role: MediaTokenRole
    public var identity: String
    public var name: String?
    public var tracks: [TrackSource]?
    public var region: String?
    public var meta: String?
    /// S63: `human` (also when nil) or `bot`.
    public var kind: ParticipantKind?
    public var iat: Int64
    public var nbf: Int64?
    public var exp: Int64
    public var nonce: String

    public init(aud: String = MediaToken.defaultAudience, kid: String, project: String, session: String, role: MediaTokenRole,
                identity: String, name: String? = nil, tracks: [TrackSource]? = nil, region: String? = nil, meta: String? = nil,
                kind: ParticipantKind? = nil, iat: Int64, nbf: Int64? = nil, exp: Int64, nonce: String) {
        self.aud = aud
        self.kid = kid
        self.project = project
        self.session = session
        self.role = role
        self.identity = identity
        self.name = name
        self.tracks = tracks
        self.region = region
        self.meta = meta
        self.kind = kind
        self.iat = iat
        self.nbf = nbf
        self.exp = exp
        self.nonce = nonce
    }

    /// Throws token_claims_invalid when a claim breaks section 5.2.
    public func validate() throws {
        func invalid(_ detail: String) -> MediaTokenError { MediaTokenError(.claimsInvalid, detail) }
        if !Pattern.printable(aud) { throw invalid("aud") }
        if !MediaToken.validKid(kid) { throw invalid("kid") }
        if (kid.hasPrefix(MediaToken.serviceKeyPrefix) && !MediaToken.isServiceKid(kid)) ||
            (kid.hasPrefix(MediaToken.managedKeyPrefix) && !MediaToken.isManagedKid(kid)) { throw invalid("kid") }
        if !Pattern.id(project) { throw invalid("project") }
        if !Pattern.id(session) { throw invalid("session") }
        if !Pattern.printable(identity) { throw invalid("identity") }
        let serviceKey = kid.hasPrefix(MediaToken.serviceKeyPrefix)
        let serviceIdentity = identity.hasPrefix("node:") || identity.hasPrefix("audit:")
        if serviceKey != serviceIdentity { throw invalid("identity") }
        if identity.hasPrefix("member:") && !kid.hasPrefix(MediaToken.managedKeyPrefix) { throw invalid("identity") }
        // Ingest grants (S60): stream_key:* identities are reserved for managed keys.
        if identity.hasPrefix("stream_key:") && !kid.hasPrefix(MediaToken.managedKeyPrefix) { throw invalid("identity") }
        if let name {
            let count = name.unicodeScalars.count
            if count < 1 || count > 64 || !MediaToken.textAllowed(name) { throw invalid("name") }
        }
        if let tracks {
            if role == .subscribe || tracks.isEmpty || tracks.count > TrackSource.allCases.count || Set(tracks).count != tracks.count {
                throw invalid("tracks")
            }
        }
        if let region, !broadRegions.contains(region) { throw invalid("region") }
        if let meta, meta.utf8.count > 512 || !MediaToken.textAllowed(meta) { throw invalid("meta") }
        let maxInteger: Int64 = 9_007_199_254_740_991
        if iat < 0 || iat > maxInteger || exp < 0 || exp > maxInteger || exp <= iat || exp - iat > MediaToken.maxLifetimeSeconds {
            throw invalid("exp")
        }
        if let nbf, nbf < 0 || nbf > maxInteger || nbf < iat || nbf >= exp { throw invalid("nbf") }
        if !Pattern.charset(nonce, min: 16, max: 64, extra: [0x5f, 0x2d]) { throw invalid("nonce") }
    }

    /// Canonical payload of section 5.3: claim order, compact, minimal escaping.
    public func canonicalPayload() -> Data {
        var parts: [String] = []
        func text(_ key: String, _ value: String) { parts.append("\"\(key)\":\(StrictJSON.quote(value))") }
        text("aud", aud)
        text("kid", kid)
        text("project", project)
        text("session", session)
        text("role", role.rawValue)
        text("identity", identity)
        if let name { text("name", name) }
        if let tracks { parts.append("\"tracks\":[" + tracks.map { StrictJSON.quote($0.rawValue) }.joined(separator: ",") + "]") }
        if let region { text("region", region) }
        if let meta { text("meta", meta) }
        if let kind { text("kind", kind.rawValue) }
        parts.append("\"iat\":\(iat)")
        if let nbf { parts.append("\"nbf\":\(nbf)") }
        parts.append("\"exp\":\(exp)")
        text("nonce", nonce)
        return Data(("{" + parts.joined(separator: ",") + "}").utf8)
    }

    /// The earliest second the token is usable (`nbf`, defaulting to `iat`).
    public var notBefore: Int64 { max(iat, nbf ?? iat) }
}

public struct MediaTokenKey: Sendable {
    public var kid: String
    /// Unpadded base64url of the 32-byte Ed25519 public key.
    public var publicKey: String
    public var maxRole: MediaTokenRole?
    public init(kid: String, publicKey: String, maxRole: MediaTokenRole? = nil) {
        self.kid = kid
        self.publicKey = publicKey
        self.maxRole = maxRole
    }
}

public struct MediaTokenDenyList: Sendable {
    public var nonces: [(nonce: String, exp: Int64)]
    public var identities: [(identity: String, until: Int64)]
    public init(nonces: [(nonce: String, exp: Int64)] = [], identities: [(identity: String, until: Int64)] = []) {
        self.nonces = nonces
        self.identities = identities
    }
}

public enum MediaToken {
    public static let prefix = "bmt1."
    public static let maxLength = 4096
    public static let maxPayloadBytes = 2048
    public static let clockSkewSeconds: Int64 = 60
    public static let maxLifetimeSeconds: Int64 = 86_400
    public static let defaultAudience = "beam-media"
    static let serviceKeyPrefix = "beam-svc-"
    static let managedKeyPrefix = "mk-"
    static let claimNames: Set<String> = ["aud", "kid", "project", "session", "role", "identity", "name", "tracks", "region", "meta", "kind", "iat", "nbf", "exp", "nonce"]

    static func validKid(_ kid: String) -> Bool { Pattern.charset(kid, min: 1, max: 64, extra: [0x2e, 0x5f, 0x2d]) }

    /// The error code of a token holder refused by an `e2ee` session with MLS keys (sections 7.6, 8.3).
    public static let e2eeMembersOnly = "e2ee_members_only"

    /// Members-only admission (S39): an `e2ee` session whose key provider is `mls` admits room
    /// members (`member:*`) and the session's own nodes (`node:*`) only; every other identity,
    /// `audit:*` probes and auditors included, is refused. Other sessions admit any verified token.
    public static func membersOnlyRefused(mode: String, keyProvider: String?, identity: String) -> Bool {
        guard mode == "e2ee", keyProvider == "mls" else { return false }
        return !identity.hasPrefix("member:") && !identity.hasPrefix("node:")
    }

    /// `^beam-svc-[a-z0-9-]{1,48}$`
    static func isServiceKid(_ kid: String) -> Bool {
        guard kid.hasPrefix(serviceKeyPrefix) else { return false }
        let rest = Array(kid.utf8.dropFirst(serviceKeyPrefix.utf8.count))
        return rest.count >= 1 && rest.count <= 48 && rest.allSatisfy { Pattern.isLowerAlnum($0) || $0 == 0x2d }
    }

    /// `^mk-[0-9a-z]{26}$`
    static func isManagedKid(_ kid: String) -> Bool {
        guard kid.hasPrefix(managedKeyPrefix) else { return false }
        let rest = Array(kid.utf8.dropFirst(managedKeyPrefix.utf8.count))
        return rest.count == 26 && rest.allSatisfy(Pattern.isLowerAlnum)
    }

    /// Free text (name, meta): no C0/C1 controls, DEL, U+2028, U+2029 or U+FFFD.
    static func textAllowed(_ value: String) -> Bool {
        value.unicodeScalars.allSatisfy { scalar in
            let code = scalar.value
            return !(code < 0x20 || (code >= 0x7f && code <= 0x9f) || code == 0x2028 || code == 0x2029 || code == 0xfffd)
        }
    }

    // No minter here: tokens are minted by the customer backend (server SDKs) and Core. CryptoKit's
    // Ed25519 signatures are randomized, so they could not reproduce the deterministic RFC 8032
    // signatures that section 5.3 requires of minters anyway.

    struct Parsed {
        var claims: MediaTokenClaims?
        var kid: String
        var payloadText: String
        var signature: Data
        /// A claim error found while parsing, reported only after the signature check.
        var deferred: MediaTokenError?
    }

    static func parseStructure(_ token: String) throws -> Parsed {
        if token.utf8.count > maxLength { throw MediaTokenError(.malformed, "too long") }
        if !token.hasPrefix(prefix) {
            if isFutureVersion(token) { throw MediaTokenError(.unsupportedVersion) }
            throw MediaTokenError(.malformed, "prefix")
        }
        let parts = token.dropFirst(prefix.count).split(separator: ".", omittingEmptySubsequences: false)
        if parts.count != 2 { throw MediaTokenError(.malformed, "parts") }
        guard let payload = MediaEncoding.decodeB64url(String(parts[0])), !payload.isEmpty, payload.count <= maxPayloadBytes,
              String(data: payload, encoding: .utf8) != nil else { throw MediaTokenError(.malformed, "payload") }
        guard let signature = MediaEncoding.decodeB64url(String(parts[1])), signature.count == 64 else {
            throw MediaTokenError(.malformed, "signature")
        }
        let value: JSONValue
        do { value = try StrictJSON.parse(payload) } catch { throw MediaTokenError(.malformed, "payload JSON") }
        guard let members = value.members else { throw MediaTokenError(.malformed, "payload JSON") }
        var seen = Set<String>()
        for (key, _) in members {
            if !seen.insert(key).inserted { throw MediaTokenError(.malformed, "duplicate claim") }
        }
        guard let kid = value["kid"]?.stringValue, validKid(kid) else { throw MediaTokenError(.claimsInvalid, "kid") }
        var parsed = Parsed(claims: nil, kid: kid, payloadText: String(parts[0]), signature: signature, deferred: nil)
        do { parsed.claims = try claims(from: value) } catch let error as MediaTokenError { parsed.deferred = error }
        return parsed
    }

    /// `^bmt[0-9]+\.`
    private static func isFutureVersion(_ token: String) -> Bool {
        let bytes = Array(token.utf8)
        guard bytes.count > 4, bytes[0] == 0x62, bytes[1] == 0x6d, bytes[2] == 0x74 else { return false }
        var index = 3
        while index < bytes.count, bytes[index] >= 0x30, bytes[index] <= 0x39 { index += 1 }
        return index > 3 && index < bytes.count && bytes[index] == 0x2e
    }

    private static func claims(from value: JSONValue) throws -> MediaTokenClaims {
        func invalid(_ detail: String) -> MediaTokenError { MediaTokenError(.claimsInvalid, detail) }
        for (key, _) in value.members ?? [] where !claimNames.contains(key) { throw invalid("unknown claim \(key)") }
        func text(_ key: String) throws -> String {
            guard case let .string(text, wellFormed)? = value[key] else { throw invalid(key) }
            // A lone surrogate never passes the claim rules (ASCII patterns or the free-text rule).
            if !wellFormed { throw invalid(key) }
            return text
        }
        func optionalText(_ key: String) throws -> String? { value[key] == nil ? nil : try text(key) }
        func integer(_ key: String) throws -> Int64 {
            guard let number = value[key]?.safeInteger else { throw invalid(key) }
            return number
        }
        guard let role = MediaTokenRole(rawValue: try text("role")) else { throw invalid("role") }
        var claims = MediaTokenClaims(aud: try text("aud"), kid: try text("kid"), project: try text("project"), session: try text("session"),
                                      role: role, identity: try text("identity"), iat: 0, exp: 0, nonce: try text("nonce"))
        claims.name = try optionalText("name")
        claims.region = try optionalText("region")
        claims.meta = try optionalText("meta")
        if let kind = try optionalText("kind") {
            guard let value = ParticipantKind(rawValue: kind) else { throw invalid("kind") }
            claims.kind = value
        }
        if let tracksValue = value["tracks"] {
            guard let items = tracksValue.arrayValue else { throw invalid("tracks") }
            var tracks: [TrackSource] = []
            for item in items {
                guard let source = item.stringValue.flatMap(TrackSource.init(rawValue:)) else { throw invalid("tracks") }
                tracks.append(source)
            }
            claims.tracks = tracks
        }
        claims.iat = try integer("iat")
        claims.exp = try integer("exp")
        if value["nbf"] != nil { claims.nbf = try integer("nbf") }
        return claims
    }

    /// Decodes a token's claims without checking its signature: what an SDK learns from the token
    /// it was handed (session, role, expiry). Never use this to authorise anything.
    public static func parseUnverified(_ token: String) throws -> MediaTokenClaims {
        let parsed = try parseStructure(token)
        if let deferred = parsed.deferred { throw deferred }
        guard let claims = parsed.claims else { throw MediaTokenError(.claimsInvalid) }
        try claims.validate()
        return claims
    }

    /// Checks verified claims for an action: the role it needs and, for a publish, the source.
    public static func authorize(_ claims: MediaTokenClaims, role: MediaTokenRole, trackSource: String?) throws {
        if !claims.role.includes(role) { throw MediaTokenError(.roleForbidden) }
        if let trackSource, !trackSource.isEmpty {
            guard let source = TrackSource(rawValue: trackSource) else { throw MediaTokenError(.trackForbidden, trackSource) }
            if let tracks = claims.tracks, !tracks.contains(source) { throw MediaTokenError(.trackForbidden, trackSource) }
        }
    }
}

/// A verify context with keys and deny list indexed; build one per topology revision (section 5.6).
public struct MediaTokenVerifier {
    public let audience: String
    public let project: String
    public let session: String
    private var keys: [String: Curve25519.Signing.PublicKey?] = [:]
    private var maxRoles: [String: MediaTokenRole] = [:]
    private let deniedNonces: Set<String>
    private var deniedIdentities: [String: Int64] = [:]

    public init(audience: String, project: String, session: String, keys: [MediaTokenKey], deny: MediaTokenDenyList) {
        self.audience = audience
        self.project = project
        self.session = session
        for key in keys where self.keys[key.kid] == nil {
            if let raw = MediaEncoding.decodeB64url(key.publicKey), raw.count == 32 {
                self.keys[key.kid] = try? Curve25519.Signing.PublicKey(rawRepresentation: raw)
            } else {
                self.keys[key.kid] = .some(nil)
            }
            if let maxRole = key.maxRole { maxRoles[key.kid] = maxRole }
        }
        deniedNonces = Set(deny.nonces.map(\.nonce))
        for entry in deny.identities where entry.until > (deniedIdentities[entry.identity] ?? -1) {
            deniedIdentities[entry.identity] = entry.until
        }
    }

    /// Section 5.4, steps in order; the first failure is thrown.
    public func verify(_ token: String, now: Int64) throws -> MediaTokenClaims {
        let parsed = try MediaToken.parseStructure(token)
        guard let entry = keys[parsed.kid], let publicKey = entry else { throw MediaTokenError(.keyUnknown, parsed.kid) }
        if !publicKey.isValidSignature(parsed.signature, for: Data((MediaToken.prefix + parsed.payloadText).utf8)) {
            throw MediaTokenError(.signatureInvalid)
        }
        if let deferred = parsed.deferred { throw deferred }
        guard let claims = parsed.claims else { throw MediaTokenError(.claimsInvalid) }
        try claims.validate()
        if claims.aud != audience { throw MediaTokenError(.audienceMismatch) }
        if claims.project != project { throw MediaTokenError(.projectMismatch) }
        if claims.session != session { throw MediaTokenError(.sessionMismatch) }
        if now + MediaToken.clockSkewSeconds < claims.notBefore { throw MediaTokenError(.notYetValid) }
        if now - MediaToken.clockSkewSeconds >= claims.exp { throw MediaTokenError(.expired) }
        if revoked(nonce: claims.nonce, identity: claims.identity, now: now) { throw MediaTokenError(.revoked) }
        if let maxRole = maxRoles[claims.kid], !maxRole.includes(claims.role) {
            throw MediaTokenError(.roleForbidden, "above the key's max_role")
        }
        // An ingest grant is accepted only by an ingest node's grant check (step 13, S60).
        if claims.identity.hasPrefix("stream_key:") { throw MediaTokenError(.grantOnly) }
        return claims
    }

    public func revoked(nonce: String, identity: String, now: Int64) -> Bool {
        if deniedNonces.contains(nonce) { return true }
        if let until = deniedIdentities[identity] { return now < until }
        return false
    }
}
