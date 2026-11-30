import CryptoKit
import Foundation
import XCTest

@testable import BeamMediaCore

/// Contract vector check: the vendored vectors
/// are verified against vectors/SHA256SUMS, then run against this SDK's implementation.
/// Run: `swift test --filter MediaVectorTests` from sdks/swift.
final class MediaVectorTests: XCTestCase {
    static let files = ["beam-sframe-v1.json", "rfc9605-sframe.json", "beam-media-token-v1.json", "beam-segment-manifest-v1.json",
                        "beam-media-receipt-v1.json", "media-usage-definitions-v1.json", "media-playback-tag-v1.json"]

    var directory: URL {
        Bundle.module.url(forResource: "vectors", withExtension: nil)!
    }

    func load(_ name: String) throws -> [String: Any] {
        let data = try Data(contentsOf: directory.appendingPathComponent(name))
        return try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: Any])
    }

    func hex(_ text: Any?) -> Data { MediaEncoding.fromHex(text as! String)! }
    func u64(_ text: Any?) -> UInt64 { UInt64(text as! String, radix: 16)! }
    func u64hex(_ value: UInt64) -> String { String(format: "%016llx", value) }

    func testVectorCopyMatchesSHA256SUMS() throws {
        let sums = try String(contentsOf: directory.appendingPathComponent("SHA256SUMS"), encoding: .utf8)
        var expected: [String: String] = [:]
        for line in sums.split(separator: "\n") {
            let parts = line.split(separator: " ", omittingEmptySubsequences: true)
            if parts.count == 2 { expected[String(parts[1])] = String(parts[0]) }
        }
        for file in Self.files {
            let data = try Data(contentsOf: directory.appendingPathComponent(file))
            let digest = MediaEncoding.hex(Data(SHA256.hash(data: data)))
            XCTAssertEqual(digest, expected[file], "\(file) differs from its SHA256SUMS line: re-vendor, do not patch")
        }
    }

    // MARK: Receipts and HLS players (S66 to S68)

    func testReceiptVectors() throws {
        let file = try load("beam-media-receipt-v1.json")
        let client = (file["keys"] as! [String: Any])["client"] as! [String: Any]
        let key = try Curve25519.Signing.PrivateKey(rawRepresentation: hex(client["seed"]))
        XCTAssertEqual(MediaEncoding.b64url(key.publicKey.rawRepresentation), client["public_key"] as? String)
        func int(_ value: Any?) -> Int64 { (value as! NSNumber).int64Value }
        for vector in file["sign"] as! [[String: Any]] {
            let name = vector["name"] as! String
            let fields = vector["receipt"] as! [String: Any]
            let receipt = Receipt(session: fields["session"] as! String, node: fields["node"] as! String,
                                  connection: fields["connection"] as! String, nonce: fields["nonce"] as! String,
                                  sequence: int(fields["sequence"]), connectedMs: int(fields["connected_ms"]), mediaBytes: int(fields["media_bytes"]))
            let input = try receipt.signingInput()
            XCTAssertEqual(input, vector["signing_input"] as? String, "sign/\(name)")
            // CryptoKit signs with randomness: the vector's value and its own signature verify.
            let signature = MediaEncoding.decodeB64url(String((vector["value"] as! String).split(separator: ".").last!))!
            XCTAssertTrue(key.publicKey.isValidSignature(signature, for: Data(input.utf8)), "sign/\(name): value")
            XCTAssertTrue(key.publicKey.isValidSignature(try key.signature(for: Data(input.utf8)), for: Data(input.utf8)))
        }
        func streams(_ value: Any?) -> [RtcStreamReading] {
            (value as! [[String: Any]]).map { stream in
                func count(_ name: String) -> Int64 { (stream[name] as? NSNumber)?.int64Value ?? 0 }
                return RtcStreamReading(id: stream["id"] as? String ?? "", bytes: count("bytes"), headerBytes: count("header_bytes"),
                                        retransmittedBytes: count("retransmitted_bytes"), fecBytes: count("fec_bytes"))
            }
        }
        for vector in file["client_bytes"] as! [[String: Any]] {
            XCTAssertEqual(streams(vector["streams"]).reduce(0) { $0 + $1.mediaBytes }, int(vector["media_bytes"]), "client_bytes/\(vector["name"]!)")
        }
        for vector in file["client_totals"] as! [[String: Any]] {
            var total = RtcClientMediaTotal()
            for reading in vector["readings"] as! [[String: Any]] {
                XCTAssertEqual(total.update(streams(reading["streams"])), int(reading["media_bytes"]), "client_totals/\(vector["name"]!)")
            }
        }
    }

    func testHLSPlayerVectors() throws {
        let file = try load("media-usage-definitions-v1.json")
        var checked = 0
        for vector in file["hls_players"] as! [[String: Any]] {
            let requests = vector["requests"] as! [[String: Any]]
            // A player cannot know what the node replaced, and a node's cuts only shorten what it reports.
            guard !requests.contains(where: { $0["opens"] as? Bool == true }), (vector["cuts"] as! [Any]).isEmpty else { continue }
            var clock = HLSConnectionClock()
            clock.targetMs = (vector["target_ms"] as! NSNumber).int64Value
            var events: [(at: Int64, begin: Bool)] = []
            for request in requests {
                events.append(((request["start_ms"] as! NSNumber).int64Value, true))
                events.append(((request["end_ms"] as! NSNumber).int64Value, false))
            }
            events.sort { $0.at == $1.at ? $0.begin && !$1.begin : $0.at < $1.at }
            var connections = 0
            for event in events {
                if event.begin { if clock.begin(event.at) { connections += 1 } } else { clock.end(event.at) }
            }
            let expected = vector["connections"] as! [[[NSNumber]]]
            let total = expected.flatMap { $0 }.reduce(Int64(0)) { $0 + $1[1].int64Value - $1[0].int64Value }
            XCTAssertEqual(clock.totalMs(Int64.max / 2), total, "hls_players/\(vector["name"]!)")
            XCTAssertEqual(connections, expected.count, "hls_players/\(vector["name"]!)")
            checked += 1
        }
        XCTAssertGreaterThan(checked, 4)
    }

    /// A tagged playlist names the same objects as an untagged one, and gives its tag to every media fetch.
    func testPlaybackTagVectors() throws {
        let file = try load("media-playback-tag-v1.json")
        for vector in file["playlists"] as! [[String: Any]] {
            let name = vector["name"] as! String
            let body = vector["body"] as! String
            let tagged = vector["tagged"] as! String
            XCTAssertNil(HLSPlaylistIndex.playbackTag(of: body), name)
            if tagged != body { XCTAssertEqual(HLSPlaylistIndex.playbackTag(of: tagged), vector["tag"] as? String, name) }
            let plain = HLSPlaylistIndex(playlist: body)
            let index = HLSPlaylistIndex(playlist: tagged)
            XCTAssertEqual(index.initMsn, plain.initMsn, name)
            XCTAssertEqual(index.pages, plain.pages, name)
        }
        let url = URL(string: "https://edge.example/v1/hls/mrec_1/720p/g2/seg_4.m4s?v=7BvNR78rWltTVtrg")!
        XCTAssertEqual(HLSPlaylistIndex.relative(url), "g2/seg_4.m4s?v=7BvNR78rWltTVtrg")
        XCTAssertEqual(HLSPlaylistIndex.relative(URL(string: "https://edge.example/v1/hls/s/720p/seg_4.m4s?pc=x")!), "seg_4.m4s")
    }

    // MARK: beam-media-token/v1

    func testTokenVectors() throws {
        let file = try load("beam-media-token-v1.json")
        var keys: [String: [String: Any]] = [:]
        for key in file["keys"] as! [[String: Any]] {
            let kid = key["kid"] as! String
            let signer = try Curve25519.Signing.PrivateKey(rawRepresentation: hex(key["seed"]))
            XCTAssertEqual(MediaEncoding.b64url(signer.publicKey.rawRepresentation), key["public_key"] as? String, "token key \(kid)")
            keys[kid] = key
        }
        let base = file["context"] as! [String: Any]
        func verifier(_ override: [String: Any]?) -> (MediaTokenVerifier, Int64) {
            let merged = base.merging(override ?? [:]) { $1 }
            let deny = merged["deny"] as! [String: Any]
            let tokenKeys = (merged["keys"] as! [String]).map { kid in
                MediaTokenKey(kid: kid, publicKey: keys[kid]?["public_key"] as? String ?? "",
                              maxRole: (keys[kid]?["max_role"] as? String).flatMap(MediaTokenRole.init(rawValue:)))
            }
            let denyList = MediaTokenDenyList(
                nonces: (deny["nonces"] as! [[String: Any]]).map { ($0["nonce"] as! String, ($0["exp"] as! NSNumber).int64Value) },
                identities: (deny["identities"] as! [[String: Any]]).map { ($0["identity"] as! String, ($0["until"] as! NSNumber).int64Value) })
            return (MediaTokenVerifier(audience: merged["audience"] as! String, project: merged["project"] as! String,
                                       session: merged["session"] as! String, keys: tokenKeys, deny: denyList),
                    (merged["now"] as! NSNumber).int64Value)
        }
        var count = 0
        for vector in file["valid"] as! [[String: Any]] {
            count += 1
            let name = vector["name"] as! String
            let (context, now) = verifier(vector["context"] as? [String: Any])
            let claims: MediaTokenClaims
            do {
                claims = try context.verify(vector["token"] as! String, now: now)
            } catch {
                XCTFail("token valid/\(name): verify: \(error)")
                continue
            }
            let expected = claimsFrom(vector["claims"] as! [String: Any])
            XCTAssertEqual(claims, expected, "token valid/\(name): claims differ")
            if vector["mint"] as? Bool == true {
                // Mobile SDKs parse tokens and never mint (MIRRORING.md): check the canonical payload
                // of section 5.3 against the token's payload part.
                let token = vector["token"] as! String
                let signingInput = token[..<token.lastIndex(of: ".")!]
                XCTAssertEqual(MediaToken.prefix + MediaEncoding.b64url(expected.canonicalPayload()), String(signingInput),
                               "token valid/\(name): canonical payload differs")
            }
            for step in vector["authorize"] as! [[String: Any]] {
                var got = "ok"
                do {
                    try MediaToken.authorize(claims, role: MediaTokenRole(rawValue: step["role"] as! String)!, trackSource: step["track"] as? String)
                } catch let error as MediaTokenError {
                    got = error.code.rawValue
                }
                XCTAssertEqual(got, step["expect"] as? String, "token valid/\(name): authorize \(step)")
            }
        }
        for vector in file["invalid"] as! [[String: Any]] {
            count += 1
            let name = vector["name"] as! String
            let (context, now) = verifier(vector["context"] as? [String: Any])
            var got = "ok"
            do {
                _ = try context.verify(vector["token"] as! String, now: now)
            } catch let error as MediaTokenError {
                got = error.code.rawValue
            }
            XCTAssertEqual(got, vector["expect"] as? String, "token invalid/\(name)")
        }
        // The SDK's own parse (no signature) agrees with the verifier on every valid token.
        for vector in file["valid"] as! [[String: Any]] {
            let parsed = try MediaToken.parseUnverified(vector["token"] as! String)
            XCTAssertEqual(parsed, claimsFrom(vector["claims"] as! [String: Any]), "token parse/\(vector["name"]!)")
        }
        XCTAssertGreaterThan(count, 50)
        // Members-only admission of e2ee sessions with MLS keys (sections 7.6, 8.3).
        let admission = file["admission"] as? [[String: Any]] ?? []
        XCTAssertFalse(admission.isEmpty, "token admission: no vectors")
        for vector in admission {
            let protection = vector["protection"] as! [String: Any]
            let refused = MediaToken.membersOnlyRefused(mode: protection["mode"] as! String, keyProvider: protection["key_provider"] as? String,
                                                        identity: vector["identity"] as! String)
            XCTAssertEqual(refused ? MediaToken.e2eeMembersOnly : "ok", vector["expect"] as? String, "token admission/\(vector["name"]!)")
        }
    }

    func claimsFrom(_ object: [String: Any]) -> MediaTokenClaims {
        func int(_ key: String) -> Int64? { (object[key] as? NSNumber)?.int64Value }
        return MediaTokenClaims(aud: object["aud"] as! String, kid: object["kid"] as! String, project: object["project"] as! String,
                                session: object["session"] as! String, role: MediaTokenRole(rawValue: object["role"] as! String)!,
                                identity: object["identity"] as! String, name: object["name"] as? String,
                                tracks: (object["tracks"] as? [String])?.map { TrackSource(rawValue: $0)! }, region: object["region"] as? String,
                                meta: object["meta"] as? String, kind: (object["kind"] as? String).map { ParticipantKind(rawValue: $0)! },
                                iat: int("iat")!, nbf: int("nbf"), exp: int("exp")!, nonce: object["nonce"] as! String)
    }

    // MARK: beam-sframe-v1

    func sframeCode(_ body: () throws -> Void) -> String {
        do {
            try body()
            return "ok"
        } catch let error as SFrameError {
            return error.code.rawValue
        } catch {
            return "\(error)"
        }
    }

    func codec(_ value: Any?) -> SFrameCodec? { (value as? String).flatMap(SFrameCodec.init(rawValue:)) }

    func testSFrameVectors() throws {
        let file = try load("beam-sframe-v1.json")
        XCTAssertEqual(file["cipher_suite"] as? Int, Int(SFrame.cipherSuite))
        for vector in file["kids"] as! [[String: Any]] {
            let epoch = (vector["epoch"] as! NSNumber).uint64Value
            let kid = SFrame.kid(senderSlot: UInt16(vector["sender_slot"] as! Int), instance: UInt32(vector["instance"] as! Int),
                                 senderIndex: UInt16(vector["sender_index"] as! Int), epoch: epoch)
            XCTAssertEqual(u64hex(kid), vector["kid"] as? String)
            XCTAssertEqual(MediaEncoding.hex(SFrame.encodeHeader(kid: kid, ctr: 0)), vector["header_ctr_0"] as? String)
            let split = SFrame.splitKid(kid)
            XCTAssertEqual(Int(split.senderSlot), vector["sender_slot"] as? Int)
            XCTAssertEqual(Int(split.instance), vector["instance"] as? Int)
            XCTAssertEqual(Int(split.senderIndex), vector["sender_index"] as? Int)
            XCTAssertEqual(UInt64(split.epochBits), epoch & 0xff)
        }
        for vector in file["derivations"] as! [[String: Any]] {
            let derived = SFrame.deriveKeySalt(kid: u64(vector["kid"]), baseKey: hex(vector["base_key"]))
            XCTAssertEqual(MediaEncoding.hex(derived.key), vector["sframe_key"] as? String)
            XCTAssertEqual(MediaEncoding.hex(derived.salt), vector["sframe_salt"] as? String)
        }
        for vector in file["frames"] as! [[String: Any]] {
            let name = vector["name"] as! String
            let baseKey = hex(vector["base_key"])
            let kid = u64(vector["kid"])
            let ctr = u64(vector["ctr"])
            let protected: Data
            if let codec = codec(vector["codec"]) {
                protected = try SFrame.protectFrame(codec: codec, baseKey: baseKey, kid: kid, ctr: ctr, frame: hex(vector["plaintext"]))
            } else {
                protected = try SFrame.encrypt(baseKey: baseKey, kid: kid, ctr: ctr, metadata: hex(vector["metadata"]), plaintext: hex(vector["plaintext"]))
            }
            XCTAssertEqual(MediaEncoding.hex(protected), vector["protected"] as? String, "sframe frame/\(name): protect differs")
            let keys: (UInt64) -> Data? = { $0 == kid ? baseKey : nil }
            let plaintext: Data
            if let codec = codec(vector["codec"]) {
                plaintext = try SFrame.unprotectFrame(codec: codec, keyFor: keys, protectedFrame: hex(vector["protected"])).frame
            } else {
                plaintext = try SFrame.decrypt(keyFor: keys, metadata: hex(vector["metadata"]), ciphertext: hex(vector["protected"])).plaintext
            }
            XCTAssertEqual(MediaEncoding.hex(plaintext), vector["plaintext"] as? String, "sframe frame/\(name): unprotect differs")
        }
        for vector in file["failures"] as! [[String: Any]] {
            let name = vector["name"] as! String
            let baseKey = hex(vector["base_key"])
            let keyKid = u64(vector["key_kid"])
            let keys: (UInt64) -> Data? = { $0 == keyKid ? baseKey : nil }
            let got = sframeCode {
                if let codec = codec(vector["codec"]) {
                    _ = try SFrame.unprotectFrame(codec: codec, keyFor: keys, protectedFrame: hex(vector["protected"]))
                } else {
                    _ = try SFrame.decrypt(keyFor: keys, metadata: hex(vector["metadata"]), ciphertext: hex(vector["protected"]))
                }
            }
            XCTAssertEqual(got, vector["expect"] as? String, "sframe failure/\(name)")
        }
        for vector in file["mls_exporter"] as! [[String: Any]] {
            let output = SFrame.mlsExporter(exporterSecret: hex(vector["exporter_secret"]), label: hex(vector["label"]),
                                            context: hex(vector["context"]), length: vector["length"] as! Int)
            XCTAssertEqual(MediaEncoding.hex(output), vector["output"] as? String, "sframe mls_exporter/\(vector["name"]!)")
            if (vector["label"] as? String) == MediaEncoding.hex(Data(SFrame.mlsExporterLabel.utf8)), (vector["context"] as? String) == "" {
                XCTAssertEqual(MediaEncoding.hex(SFrame.baseKeyFromMls(exporterSecret: hex(vector["exporter_secret"]))), vector["output"] as? String)
            }
        }
        for vector in file["customer_keys"] as! [[String: Any]] {
            let key = SFrame.customerBaseKey(masterSecret: hex(vector["master_secret"]), sessionId: vector["session_id"] as! String,
                                             epoch: (vector["epoch"] as! NSNumber).uint64Value)
            XCTAssertEqual(MediaEncoding.hex(key), vector["base_key"] as? String, "sframe customer key epoch \(vector["epoch"]!)")
        }
        for vector in file["sender_sequences"] as! [[String: Any]] {
            let name = vector["name"] as! String
            let codec = codec(vector["codec"])!
            let sender = SFrameSender(codec: codec, senderIndex: UInt16(vector["sender_index"] as! Int),
                                      senderSlot: UInt16(vector["sender_slot"] as! Int), instance: UInt32(vector["instance"] as! Int))
            let receiver = SFrameReceiver(codec: codec)
            let epochs = (vector["epochs"] as! [NSNumber]).map(\.uint64Value)
            let baseKeys = vector["base_keys"] as! [String]
            let expected = vector["protected"] as! [String]
            for (index, frame) in (vector["frames"] as! [String]).enumerated() {
                let baseKey = hex(baseKeys[index])
                let protected = try sender.protect(epoch: epochs[index], baseKey: baseKey, frame: hex(frame))
                XCTAssertEqual(MediaEncoding.hex(protected), expected[index], "sframe sender/\(name) frame \(index)")
                receiver.setEpoch(epochs[index], baseKey: baseKey)
                let received = try receiver.unprotect(hex(expected[index]))
                XCTAssertEqual(MediaEncoding.hex(received.frame), frame, "sframe sender/\(name) frame \(index): receive differs")
            }
        }
        // Concurrent protect() calls on one sender get distinct counters (reservation under lock).
        do {
            let sender = SFrameSender(codec: .opus, senderIndex: 1, senderSlot: 1, instance: 7)
            let baseKey = hex("8f3c1a5e9b2d4f6071829304a5b6c7d8")
            let lock = NSLock()
            var counters: [UInt64] = []
            DispatchQueue.concurrentPerform(iterations: 64) { _ in
                let frame = try! sender.protect(epoch: 9, baseKey: baseKey, frame: Data([1, 2, 3]))
                let ctr = try! SFrame.decodeHeader(frame).ctr
                lock.lock()
                counters.append(ctr)
                lock.unlock()
            }
            XCTAssertEqual(Set(counters).count, 64, "sframe concurrent sender: counters reused")
        }
        for vector in file["replay"] as! [[String: Any]] {
            let name = vector["name"] as! String
            let receiver = SFrameReceiver(codec: codec(vector["codec"])!)
            receiver.setEpoch((vector["epoch"] as! NSNumber).uint64Value, baseKey: hex(vector["base_key"]))
            for (index, step) in (vector["steps"] as! [[String: Any]]).enumerated() {
                if let install = step["install"] as? [String: Any] {
                    receiver.setEpoch((install["epoch"] as! NSNumber).uint64Value, baseKey: hex(install["base_key"]))
                    continue
                }
                let got = sframeCode { _ = try receiver.unprotect(hex(step["protected"])) }
                XCTAssertEqual(got, step["expect"] as? String, "sframe replay/\(name) step \(index)")
            }
        }
        // Bounded receivers (section 7.5, S40), with each case's bounds.
        let limits = file["receiver_limits"] as? [[String: Any]] ?? []
        XCTAssertFalse(limits.isEmpty, "sframe receiver_limits: no vectors")
        XCTAssertTrue(limits.contains {
            ($0["max_kids"] as! NSNumber).intValue == SFrameReceiver.maxKidsDefault
                && ($0["max_tombstones"] as! NSNumber).intValue == SFrameReceiver.maxTombstonesDefault
        }, "sframe receiver_limits: no case at the contract bounds")
        for vector in limits {
            let name = vector["name"] as! String
            let receiver = SFrameReceiver(codec: codec(vector["codec"])!, maxKids: (vector["max_kids"] as! NSNumber).intValue,
                                          maxTombstones: (vector["max_tombstones"] as! NSNumber).intValue)
            receiver.setEpoch((vector["epoch"] as! NSNumber).uint64Value, baseKey: hex(vector["base_key"]))
            for (index, step) in (vector["steps"] as! [[String: Any]]).enumerated() {
                if let install = step["install"] as? [String: Any] {
                    receiver.setEpoch((install["epoch"] as! NSNumber).uint64Value, baseKey: hex(install["base_key"]))
                } else if let remove = step["remove"] as? NSNumber {
                    receiver.removeEpoch(remove.uint64Value)
                } else if let kids = step["kid_count"] as? NSNumber {
                    XCTAssertEqual(receiver.kidCount, kids.intValue, "sframe receiver_limits/\(name) step \(index): KIDs held")
                } else if let tombstones = step["tombstone_count"] as? NSNumber {
                    XCTAssertEqual(receiver.tombstoneCount, tombstones.intValue, "sframe receiver_limits/\(name) step \(index): tombstones held")
                } else {
                    let got = sframeCode { _ = try receiver.unprotect(hex(step["protected"])) }
                    XCTAssertEqual(got, step["expect"] as? String, "sframe receiver_limits/\(name) step \(index)")
                }
            }
        }
        // Receiver lifetime (section 7.5, S48): one receive state per session key context, kept
        // across reconnects, so a frame received before a reconnect is refused when replayed after it.
        let reconnects = file["reconnect"] as? [[String: Any]] ?? []
        XCTAssertFalse(reconnects.isEmpty, "sframe reconnect: no vectors")
        for vector in reconnects {
            let name = vector["name"] as! String
            let vectorCodec = codec(vector["codec"])!
            let session = SFrameSessionReceivers(sessionId: vector["session_id"] as! String)
            session.setEpoch((vector["epoch"] as! NSNumber).uint64Value, baseKey: hex(vector["base_key"]))
            var slot = session.receiver(for: vectorCodec)
            for (index, step) in (vector["steps"] as! [[String: Any]]).enumerated() {
                if let install = step["install"] as? [String: Any] {
                    session.setEpoch((install["epoch"] as! NSNumber).uint64Value, baseKey: hex(install["base_key"]))
                } else if let remove = step["remove"] as? NSNumber {
                    session.removeEpoch(remove.uint64Value)
                } else if let installs = step["reconnect"] as? [[String: Any]] {
                    let next = session.receiver(for: vectorCodec)
                    XCTAssertTrue(next === slot, "sframe reconnect/\(name) step \(index): the new connection got another receiver")
                    slot = next
                    for install in installs {
                        session.setEpoch((install["epoch"] as! NSNumber).uint64Value, baseKey: hex(install["base_key"]))
                    }
                } else {
                    let got = sframeCode { _ = try slot.unprotect(hex(step["protected"])) }
                    XCTAssertEqual(got, step["expect"] as? String, "sframe reconnect/\(name) step \(index)")
                }
            }
        }
    }

    // MARK: RFC 9605 appendix C

    func testRFC9605Vectors() throws {
        let file = try load("rfc9605-sframe.json")
        let headers = file["headers"] as! [[String: Any]]
        XCTAssertEqual(headers.count, 289)
        for vector in headers {
            let kid = u64(vector["kid"])
            let ctr = u64(vector["ctr"])
            let header = vector["header"] as! String
            XCTAssertEqual(MediaEncoding.hex(SFrame.encodeHeader(kid: kid, ctr: ctr)), header)
            let decoded = try SFrame.decodeHeader(hex(header))
            XCTAssertEqual(decoded.kid, kid)
            XCTAssertEqual(decoded.ctr, ctr)
            XCTAssertEqual(decoded.length * 2, header.count)
        }
        for vector in file["encryption"] as! [[String: Any]] {
            let derived = SFrame.deriveKeySalt(kid: u64(vector["kid"]), baseKey: hex(vector["base_key"]))
            XCTAssertEqual(MediaEncoding.hex(derived.key), vector["sframe_key"] as? String)
            XCTAssertEqual(MediaEncoding.hex(derived.salt), vector["sframe_salt"] as? String)
            let sealed = try SFrame.encrypt(baseKey: hex(vector["base_key"]), kid: u64(vector["kid"]), ctr: u64(vector["ctr"]),
                                            metadata: hex(vector["metadata"]), plaintext: hex(vector["plaintext"]))
            XCTAssertEqual(MediaEncoding.hex(sealed), vector["ciphertext"] as? String, "rfc9605 encryption")
        }
    }

    // MARK: beam-segment-manifest/v1

    func testSegmentManifestVectors() throws {
        let file = try load("beam-segment-manifest-v1.json")
        let nodeKey = file["node_key"] as! [String: Any]
        let publicKey = MediaEncoding.decodeB64url(nodeKey["public_key"] as! String)!
        let signer = try Curve25519.Signing.PrivateKey(rawRepresentation: hex(nodeKey["seed"]))
        XCTAssertEqual(signer.publicKey.rawRepresentation, publicKey)
        func envelope(_ object: Any?) throws -> SignedEnvelope {
            try SignedEnvelope.decode(JSONSerialization.data(withJSONObject: object!))
        }
        var envelopes: [String: SignedEnvelope] = [:]
        for vector in file["valid"] as! [[String: Any]] {
            let name = vector["name"] as! String
            let signed = try envelope(vector["envelope"])
            envelopes[name] = signed
            let payload = try XCTUnwrap(signed.open(schema: SegmentManifest.schema, publicKey: publicKey), "manifest valid/\(name): open")
            XCTAssertEqual(String(data: payload, encoding: .utf8), vector["payload_json"] as? String)
            XCTAssertNoThrow(try SegmentManifest.decode(payload), "manifest valid/\(name): shape")
        }
        for vector in file["invalid"] as! [[String: Any]] {
            let name = vector["name"] as! String
            var accepted = false
            if let signed = try? envelope(vector["envelope"]), let payload = signed.open(schema: SegmentManifest.schema, publicKey: publicKey) {
                accepted = (try? SegmentManifest.decode(payload)) != nil
            }
            XCTAssertFalse(accepted, "manifest invalid/\(name): accepted")
        }
        for vector in file["verify"] as! [[String: Any]] {
            let name = vector["name"] as! String
            var got = "ok"
            do {
                _ = try SegmentManifest.verify(envelope: envelopes[vector["manifest"] as! String]!, packagerKey: publicKey,
                                               expect: .init(sessionId: vector["session_id"] as! String, renditionId: vector["rendition_id"] as! String,
                                                             nodeId: vector["node_id"] as! String,
                                                             minSequence: (vector["min_sequence"] as! NSNumber).int64Value,
                                                             page: (vector["page"] as? NSNumber)?.int64Value))
            } catch let BeamMediaError.manifest(code) {
                got = code.rawValue
            }
            XCTAssertEqual(got, vector["expect"] as? String, "manifest verify/\(name)")
        }
        let first = (file["valid"] as! [[String: Any]])[0]
        let manifest = try SegmentManifest.decode(Data((first["payload_json"] as! String).utf8))
        for vector in file["segments"] as! [[String: Any]] {
            XCTAssertEqual(manifest.check(uri: vector["uri"] as! String, body: hex(vector["body"])), vector["expect"] as? Bool,
                           "manifest segment \(vector["uri"]!)")
        }
    }
}
