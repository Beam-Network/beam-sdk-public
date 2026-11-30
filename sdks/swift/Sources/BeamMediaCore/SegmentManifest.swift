import CryptoKit
import Foundation

/// Signed envelope of section 11.1: Ed25519 over `<schema>.<payload>`.
public struct SignedEnvelope: Equatable, Sendable {
    public let schema: String
    public let payload: String
    public let signature: String

    public init(schema: String, payload: String, signature: String) {
        self.schema = schema
        self.payload = payload
        self.signature = signature
    }

    public static func decode(_ data: Data) throws -> SignedEnvelope {
        guard let value = try? StrictJSON.parse(data), let members = value.members,
              Set(members.map(\.0)) == ["schema", "payload", "signature"], members.count == 3,
              let schema = value["schema"]?.stringValue, let payload = value["payload"]?.stringValue,
              let signature = value["signature"]?.stringValue else { throw BeamMediaError.manifest(.envelopeInvalid) }
        return SignedEnvelope(schema: schema, payload: payload, signature: signature)
    }

    /// Checks the schema and the signature; returns the payload bytes, or nil.
    public func open(schema expected: String, publicKey: Data) -> Data? {
        guard schema == expected, publicKey.count == 32,
              let key = try? Curve25519.Signing.PublicKey(rawRepresentation: publicKey),
              let payloadBytes = MediaEncoding.decodeB64url(payload),
              let signatureBytes = MediaEncoding.decodeB64url(signature), signatureBytes.count == 64 else { return nil }
        return key.isValidSignature(signatureBytes, for: Data("\(schema).\(payload)".utf8)) ? payloadBytes : nil
    }
}

public enum SegmentManifestErrorCode: String, Sendable {
    case envelopeInvalid = "envelope_invalid"
    case mismatch = "manifest_mismatch"
    case stale = "manifest_stale"
}

/// beam-segment-manifest/v1 (section 11.3).
public struct SegmentManifest: Equatable, Sendable {
    public static let schema = "beam-segment-manifest/v1"
    public static let maxEntries = 2_048

    public struct Entry: Equatable, Sendable {
        public let uri: String
        public let msn: Int64
        public let part: Int64?
        public let sha256: String
        public let bytes: Int64
    }

    public let sessionId: String
    public let nodeId: String
    public let renditionId: String
    public let topologyEpoch: Int64
    public let sequence: Int64
    public let issuedAtMs: Int64
    public let ended: Bool
    public let window: (firstMsn: Int64, lastMsn: Int64)
    public let page: (index: Int64, count: Int64)?
    public let initSegment: (uri: String, sha256: String)
    public let entries: [Entry]

    public static func == (lhs: SegmentManifest, rhs: SegmentManifest) -> Bool {
        lhs.sessionId == rhs.sessionId && lhs.nodeId == rhs.nodeId && lhs.renditionId == rhs.renditionId && lhs.sequence == rhs.sequence &&
            lhs.entries == rhs.entries && lhs.window == rhs.window && lhs.initSegment == rhs.initSegment
    }

    /// Decodes a manifest payload with the shape rules of `segmentManifestSchema`.
    public static func decode(_ data: Data) throws -> SegmentManifest {
        let invalid = BeamMediaError.manifest(.envelopeInvalid)
        guard let value = try? StrictJSON.parse(data) else { throw invalid }
        do {
            let object = try StrictObject(value, allowed: ["schema_version", "session_id", "node_id", "rendition_id", "topology_epoch", "sequence",
                                                           "issued_at_ms", "ended", "window", "page", "init", "entries"], what: "manifest")
            guard try object.string("schema_version") == schema else { throw invalid }
            let sessionId = try object.string("session_id")
            let nodeId = try object.string("node_id")
            let renditionId = try object.string("rendition_id")
            guard Pattern.id(sessionId), Pattern.nodeId(nodeId), isRenditionId(renditionId) else { throw invalid }
            let topologyEpoch = try object.integer("topology_epoch", 1...9_007_199_254_740_991)
            let sequence = try object.integer("sequence", 1...9_007_199_254_740_991)
            let issuedAt = try object.integer("issued_at_ms")
            guard let ended = value["ended"]?.boolValue, let windowValue = value["window"], let initValue = value["init"],
                  let pageValue = value["page"] else { throw invalid }
            let window = try StrictObject(windowValue, allowed: ["first_msn", "last_msn"], what: "window")
            let first = try window.integer("first_msn")
            let last = try window.integer("last_msn")
            guard last >= first else { throw invalid }
            var page: (Int64, Int64)?
            if !pageValue.isNull {
                let pageObject = try StrictObject(pageValue, allowed: ["index", "count"], what: "page")
                let index = try pageObject.integer("index")
                let count = try pageObject.integer("count", 1...9_007_199_254_740_991)
                guard index < count else { throw invalid }
                page = (index, count)
            }
            let initObject = try StrictObject(initValue, allowed: ["uri", "sha256"], what: "init")
            let initUri = try initObject.string("uri")
            let initHash = try initObject.string("sha256")
            guard isSegmentUri(initUri), MediaEncoding.isLowerHex(initHash, length: 64) else { throw invalid }
            // Versioned init (S34): init_<first 16 hex digits of its SHA-256>.mp4.
            guard initUri == SegmentManifest.initUri(sha256: initHash) else { throw invalid }
            let items = try object.array("entries")
            guard items.count <= maxEntries else { throw invalid }
            var entries: [Entry] = []
            for item in items {
                let entry = try StrictObject(item, allowed: ["uri", "msn", "part", "sha256", "bytes"], what: "entry")
                let uri = try entry.string("uri")
                let msn = try entry.integer("msn")
                guard let partValue = item["part"] else { throw invalid }
                let part: Int64? = partValue.isNull ? nil : try entry.integer("part")
                let hash = try entry.string("sha256")
                let bytes = try entry.integer("bytes")
                guard isSegmentUri(uri), MediaEncoding.isLowerHex(hash, length: 64), msn >= first, msn <= last else { throw invalid }
                entries.append(Entry(uri: uri, msn: msn, part: part, sha256: hash, bytes: bytes))
            }
            return SegmentManifest(sessionId: sessionId, nodeId: nodeId, renditionId: renditionId, topologyEpoch: topologyEpoch, sequence: sequence,
                                   issuedAtMs: issuedAt, ended: ended, window: (first, last), page: page, initSegment: (initUri, initHash), entries: entries)
        } catch let error as BeamMediaError {
            if case .manifest = error { throw error }
            throw invalid
        }
    }

    /// The expected binding of a manifest: the join response's `manifest_keys` entry (for a
    /// recording, the live session and the recording packager), the rendition played, and either the
    /// live minimum sequence (page nil) or the requested VOD page.
    public struct Expectation: Sendable {
        public var sessionId: String
        public var renditionId: String
        public var nodeId: String
        public var minSequence: Int64
        public var page: Int64?
        public init(sessionId: String, renditionId: String, nodeId: String, minSequence: Int64, page: Int64?) {
            self.sessionId = sessionId
            self.renditionId = renditionId
            self.nodeId = nodeId
            self.minSequence = minSequence
            self.page = page
        }
    }

    /// verifySegmentManifest of the reference: signature, shape, binding, then freshness or page.
    public static func verify(envelope: SignedEnvelope, packagerKey: Data, expect: Expectation) throws -> SegmentManifest {
        guard let payload = envelope.open(schema: schema, publicKey: packagerKey) else { throw BeamMediaError.manifest(.envelopeInvalid) }
        let manifest = try decode(payload)
        if manifest.sessionId != expect.sessionId || manifest.renditionId != expect.renditionId || manifest.nodeId != expect.nodeId {
            throw BeamMediaError.manifest(.mismatch)
        }
        guard let page = expect.page else {
            if manifest.page != nil { throw BeamMediaError.manifest(.mismatch) }
            if manifest.sequence < expect.minSequence { throw BeamMediaError.manifest(.stale) }
            return manifest
        }
        guard let manifestPage = manifest.page, manifestPage.index == page, manifest.ended else { throw BeamMediaError.manifest(.mismatch) }
        return manifest
    }

    /// The versioned name of an init segment whose SHA-256 is `sha256` (lowercase hex): `init_` +
    /// its first 16 hex digits + `.mp4` (section 12, S34).
    public static func initUri(sha256: String) -> String { "init_\(sha256.prefix(16)).mp4" }

    /// Whether `uri` is a versioned init name (`init_<16 hex>.mp4`).
    public static func isInitUri(_ uri: String) -> Bool {
        uri.count == 25 && uri.hasPrefix("init_") && uri.hasSuffix(".mp4") && MediaEncoding.isLowerHex(String(uri.dropFirst(5).prefix(16)), length: 16)
    }

    /// The SHA-256 a verified manifest lists for uri (the init segment or a segment or part).
    public func expectedHash(uri: String) -> String? {
        var expected = initSegment.uri == uri ? initSegment.sha256 : nil
        for entry in entries where entry.uri == uri { expected = entry.sha256 }
        return expected
    }

    /// Whether body is the object a verified manifest lists under uri.
    public func check(uri: String, body: Data) -> Bool {
        guard Self.isSegmentUri(uri), let expected = expectedHash(uri: uri), let hash = MediaEncoding.fromHex(expected) else { return false }
        return MediaEncoding.constantTimeEqual(Data(SHA256.hash(data: body)), hash)
    }

    static func isSegmentUri(_ uri: String) -> Bool { Pattern.charset(uri, min: 1, max: 128, extra: [0x2e, 0x5f, 0x2d]) }

    static func isRenditionId(_ id: String) -> Bool {
        let bytes = Array(id.utf8)
        return bytes.count >= 1 && bytes.count <= 32 && bytes.allSatisfy { Pattern.isLowerAlnum($0) || $0 == 0x5f || $0 == 0x2d }
    }
}
