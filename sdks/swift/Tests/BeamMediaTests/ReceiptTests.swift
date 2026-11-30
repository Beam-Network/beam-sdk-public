import CryptoKit
import Foundation
import XCTest

@testable import BeamMediaCore

/// Delivery receipts of calls and players (docs/media-delivery.md 8.1, 11.7, 12.4, S68).
final class ReceiptTests: XCTestCase {
    static let session = "msn_test0000000000000000000000"

    /// A token with `nonce` (parsed, never verified, by the SDK).
    static func token(nonce: String = "n0nce-subscribe-0001") -> String {
        let claims = MediaTokenClaims(kid: "test-key", project: "mprj_test0000000000000000000000", session: session, role: .subscribe,
                                      identity: "user-42", iat: 1_798_761_300, exp: 1_798_764_900, nonce: nonce)
        return MediaToken.prefix + MediaEncoding.b64url(claims.canonicalPayload()) + "." + MediaEncoding.b64url(Data(count: 64))
    }

    /// A grant as the directory writes it (its signature is the node's to check).
    static func grantValue(key: String, nonce: String = "n0nce-subscribe-0001", session: String = session) -> String {
        let payload = "{\"kid\":\"rgk-1\",\"session\":\"\(session)\",\"nonce\":\"\(nonce)\",\"identity\":\"user-42\",\"role\":\"subscribe\","
            + "\"kind\":\"human\",\"iat\":1798761300,\"exp\":1798764900,\"key\":\"\(key)\"}"
        return "brg1." + MediaEncoding.b64url(Data(payload.utf8)) + "." + MediaEncoding.b64url(Data(count: 64))
    }

    static func join(grant: String? = nil, edges: [String] = ["https://edge-a.example/v1/hls/\(session)/master.m3u8"], manifestKey: String = "") -> JoinResponse {
        var response = JoinResponse(
            schemaVersion: "media-join/v1", sessionId: session, projectId: nil, deliveryProfile: .broadcast, role: .subscribe,
            identity: "user-42", topologyEpoch: 3, expiresAtMs: 1_798_762_200_000, protection: MediaProtection(mode: "public"),
            hls: .init(edges: edges.enumerated().map { index, url in
                JoinEndpoint(nodeId: "edge-\(index)", role: "edge", region: "weur", url: URL(string: url)!, rank: index + 1)
            }, manifestKeys: [ManifestKey(nodeId: "package-1", sessionId: session, publicKey: manifestKey)]),
            beacon: .init(url: URL(string: "https://directory.example/v1/media/beacons")!, intervalMs: 10_000))
        if let grant { response.receipts = .init(grant: grant, intervalMs: 20_000) }
        return response
    }

    static func payload(_ receipt: String) -> [String: Any] {
        let data = MediaEncoding.decodeB64url(String(receipt.split(separator: ".")[1]))!
        return try! JSONSerialization.jsonObject(with: data) as! [String: Any]
    }

    static func int(_ value: Any?) -> Int64 { (value as! NSNumber).int64Value }

    /// Whether `receipt` was signed by the key of `publicKey`.
    static func verified(_ receipt: String, by publicKey: String) -> Bool {
        let cut = receipt.lastIndex(of: ".")!
        let key = try! Curve25519.Signing.PublicKey(rawRepresentation: MediaEncoding.decodeB64url(publicKey)!)
        return key.isValidSignature(MediaEncoding.decodeB64url(String(receipt[receipt.index(after: cut)...]))!, for: Data(receipt[..<cut].utf8))
    }

    func testGrantOfAJoin() throws {
        let key = ReceiptKey()
        let grant = try XCTUnwrap(key.grant(of: Self.join(grant: Self.grantValue(key: key.publicKey))))
        XCTAssertEqual(grant.intervalMs, 20_000)
        XCTAssertNotNil(grant.presented(with: Self.token()))
        XCTAssertNil(grant.presented(with: Self.token(nonce: "n0nce-subscribe-0002")), "a renewed token needs a new join")
        XCTAssertNil(key.grant(of: Self.join()))
        for value in [Self.grantValue(key: "other"), Self.grantValue(key: key.publicKey, session: "msn_other"), "bmt1.a.b", "brg1.x"] {
            XCTAssertNil(key.grant(of: Self.join(grant: value)), value)
        }
        let endpoint = URL(string: "https://sfu.example/v1/rtc/s/whep")!
        XCTAssertEqual(WhipClient.url(endpoint, with: grant).absoluteString, endpoint.absoluteString + "?receipt_grant=" + grant.value)
        XCTAssertEqual(WhipClient.url(endpoint, with: nil), endpoint)
    }

    func testJoinResponseAndCommandOnTheWire() throws {
        XCTAssertNil(Self.join().receipts)
        var request = JoinRequest(transport: .rtc)
        XCTAssertFalse(String(decoding: try JSONEncoder().encode(request), as: UTF8.self).contains("receipt_key"))
        request.receiptKey = "T4l2F1q9QAaU6Py0rmDOe_TOm9WubTI4QiEDltwn-OM"
        XCTAssertTrue(String(decoding: try JSONEncoder().encode(request), as: UTF8.self).contains("\"receipt_key\":\"T4l2F1q9"))
        XCTAssertEqual(ClientCommand.receipt("bmr1.a.b").json(id: "r-1"), "{\"type\":\"receipt\",\"id\":\"r-1\",\"receipt\":\"bmr1.a.b\"}")
    }

    /// A join refused for `receipt_key` is repeated at once without it; the directory is not sent it again.
    func testJoinWithoutTheKeyOnAnOlderDirectory() async throws {
        let session = StubServer.session { request, body in
            let json = try! JSONSerialization.jsonObject(with: body) as! [String: Any]
            if json["receipt_key"] != nil {
                return (400, Data("{\"error\":\"unknown_field\",\"detail\":null,\"field\":\"receipt_key\"}".utf8))
            }
            return (200, try! JSONEncoder().encode(Self.join()))
        }
        for _ in 0..<2 {
            let directory = MediaDirectory(baseURL: URL(string: "https://old-directory.example")!, session: session)
            directory.receiptKey = ReceiptKey()
            let response = try await directory.join(token: Self.token())
            XCTAssertNil(response.receipts)
        }
        XCTAssertEqual(StubServer.requests.map { $0.body.contains("receipt_key") }, [true, false, false])
    }

    // MARK: WebRTC connections

    /// Cumulative totals: vanished and restarted streams, a hole of an ICE restart, a late (throttled or
    /// suspended) turn; at most one receipt per interval.
    func testReceiptsOfAConnection() async throws {
        let box = Box()
        let (receipts, key, clock) = connection(box)
        clock.set(true, now: 0)
        box.at = 10_000
        await receipts.poll()
        XCTAssertTrue(box.sent.isEmpty)
        box.at = 20_000
        box.streams = [.init(id: "a", bytes: 1_000, headerBytes: 100), .init(id: "b", bytes: 500, headerBytes: 50)]
        await receipts.poll()
        box.at = 25_000
        await receipts.poll()
        clock.set(false, now: 25_000)
        box.at = 36_500
        await receipts.poll() // no media in the hole
        clock.set(true, now: 36_500)
        box.at = 40_000
        box.streams = [.init(id: "a", bytes: 1_500, headerBytes: 150)]
        await receipts.poll()
        box.at = 140_000 // suspended meanwhile
        box.streams = [.init(id: "a", bytes: 200, headerBytes: 20)]
        await receipts.poll()
        let payloads = box.sent.map(Self.payload)
        XCTAssertEqual(payloads.map { Self.int($0["sequence"]) }, [1, 2, 3])
        XCTAssertEqual(payloads.map { Self.int($0["connected_ms"]) }, [20_000, 28_500, 128_500])
        XCTAssertEqual(payloads.map { Self.int($0["media_bytes"]) }, [1_650, 2_200, 2_420])
        XCTAssertEqual(payloads[0]["node"] as? String, "sfu-1")
        XCTAssertTrue(box.sent.allSatisfy { Self.verified($0, by: key.publicKey) })
        XCTAssertEqual(key.counters.accepted, 3)
    }

    func testReceiptsAreBoundedAndFailSilently() async throws {
        let box = Box()
        let (receipts, key, clock) = connection(box)
        clock.set(true, now: 0)
        box.hang = true
        box.at = 20_000
        let started = Date()
        await receipts.finish()
        XCTAssertLessThan(Date().timeIntervalSince(started), 2, "the last receipt holds a leave for a moment at most")
        box.at = 60_000
        await receipts.poll() // the first one has not been answered: one at a time
        XCTAssertEqual(box.sent.count, 1)

        let other = Box()
        let (failing, failingKey, failingClock) = connection(other)
        failingClock.set(true, now: 0)
        other.failure = EventCommandError(code: "rate_limited", detail: nil)
        other.at = 20_000
        await failing.poll()
        other.failure = BeamMediaError.service(code: "receipt_unbound", status: 404, detail: nil, retryAfterMs: nil)
        other.at = 40_000
        await failing.poll()
        other.at = 60_000
        await failing.poll()
        XCTAssertEqual(other.sent.count, 2, "stops where the node knows no such connection")
        XCTAssertEqual(failingKey.counters.failed, 2)
        XCTAssertEqual(key.counters.failed, 0)
    }

    private func connection(_ box: Box, inbound: Bool = true) -> (RtcReceipts, ReceiptKey, ConnectedClock) {
        let key = ReceiptKey()
        let grant = key.grant(of: Self.join(grant: Self.grantValue(key: key.publicKey)))!
        let clock = ConnectedClock()
        let receipts = RtcReceipts(key: key, grant: grant, node: "sfu-1", connection: "c_5Wq0mYb1kT3xZ8aR", inbound: inbound, clock: clock,
                                   stats: { box.streams }, send: { receipt in
                                       box.sent.append(receipt)
                                       if let failure = box.failure { throw failure }
                                       if box.hang { try await Task.sleep(nanoseconds: 30_000_000_000) }
                                   }, now: { box.at })
        return (receipts, key, clock)
    }

    // MARK: HLS

    /// Asks for its connection, signs time and body bytes, follows a pause, a late bind and another node.
    func testReceiptsOfAPlayer() async throws {
        let box = Box()
        let key = ReceiptKey()
        let edges = ["edge-a.example": FakeEdge("edge-a"), "edge-b.example": FakeEdge("edge-b")]
        let receipts = HLSReceipts(key: key, post: { url, body in
            XCTAssertEqual(url.path, "/v1/hls/\(Self.session)/receipt")
            return edges[url.host!]!.answer(body)
        }, now: { box.at })
        receipts.setGrant(key.grant(of: Self.join(grant: Self.grantValue(key: key.publicKey))))
        let grant = try XCTUnwrap(receipts.grant(for: Self.token()))
        let a = URL(string: "https://edge-a.example/v1/hls/\(Self.session)/720p/playlist.m3u8")!
        let b = URL(string: "https://edge-b.example/v1/hls/\(Self.session)/720p/playlist.m3u8")!
        func load(_ url: URL, _ bytes: Int, _ ms: Int64, master: Bool = false) {
            let meter = master ? receipts.masterRequest(url, grant: grant) : receipts.request(url)
            box.at += ms
            meter.received(bytes)
            if master { meter.opened() }
            meter.end()
        }
        let edge = edges["edge-a.example"]!
        edge.connection = "c_aaaaaaaaaaaaaaaa1"
        load(a, 500, 100, master: true)
        load(a, 800, 100)
        receipts.playlist(a, targetDuration: 6)
        try await wait { edge.posts.count == 1 }
        XCTAssertNil(edge.receipts.first)
        box.at += 9_700
        load(a, 10_000, 100)
        await receipts.flush()
        XCTAssertEqual(Self.int(edge.payloads[0]["connected_ms"]), 10_000)
        XCTAssertEqual(Self.int(edge.payloads[0]["media_bytes"]), 11_300)
        XCTAssertTrue(Self.verified(edge.receipts[0], by: key.publicKey))

        // Failover: the credential only; the totals of that node.
        let next = edges["edge-b.example"]!
        next.connection = "c_bbbbbbbbbbbbbbbb1"
        box.at += 1_000
        load(b, 900, 100)
        receipts.playlist(b, targetDuration: 6)
        try await wait { next.posts.count == 1 }
        box.at += 5_900
        load(b, 5_000, 100)
        await receipts.flush()
        XCTAssertEqual(next.payloads.map { Self.int($0["media_bytes"]) }, [5_900])
        XCTAssertEqual(next.payloads[0]["node"] as? String, "edge-b")

        // The node replaced the connection (a late bind): 409, then a new sequence and the totals go on.
        next.connection = "c_bbbbbbbbbbbbbbbb2"
        box.at += 6_000
        load(b, 1_000, 100)
        await receipts.flush()
        box.at += 6_000
        load(b, 1_000, 100)
        await receipts.flush()
        XCTAssertEqual(next.payloads.last.map { [Self.int($0["sequence"]), Self.int($0["media_bytes"])] }, [1, 7_900])

        // A pause that ended it: the next request opened another, totals from 0.
        box.at += 60_000
        next.connection = "c_bbbbbbbbbbbbbbbb3"
        load(b, 700, 100)
        await receipts.flush()
        XCTAssertEqual(next.payloads.last.map { [Self.int($0["connected_ms"]), Self.int($0["media_bytes"])] }, [100, 700])

        // A refusal for receipts, then a multivariant request: the same.
        box.at += 6_000
        receipts.refused(b)
        next.connection = "c_bbbbbbbbbbbbbbbb4"
        load(b, 500, 50, master: true)
        await receipts.flush()
        XCTAssertEqual(next.payloads.last.map { Self.int($0["media_bytes"]) }, 500)
        receipts.stop()
    }

    func testANodeFromBeforeReceiptsIsLeftAlone() async throws {
        let box = Box()
        let key = ReceiptKey()
        let edge = FakeEdge("edge-a")
        edge.old = true
        let receipts = HLSReceipts(key: key, post: { _, body in edge.answer(body) }, now: { box.at })
        receipts.setGrant(key.grant(of: Self.join(grant: Self.grantValue(key: key.publicKey))))
        let url = URL(string: "https://edge-a.example/v1/hls/\(Self.session)/720p/playlist.m3u8")!
        let meter = receipts.masterRequest(url, grant: receipts.grant(for: Self.token()))
        meter.opened()
        meter.end()
        for _ in 0..<3 {
            box.at += 6_000
            receipts.request(url).end()
            await receipts.flush()
        }
        XCTAssertEqual(edge.posts.count, 1)
        receipts.stop()
    }

    /// A refusal clears what the node answered before; network errors back off and never give a node up.
    func testRefusalsAndNetworkErrorsOfAPlayer() async throws {
        let box = Box()
        let key = ReceiptKey()
        let edge = FakeEdge("edge-a")
        edge.old = true
        let receipts = HLSReceipts(key: key, post: { _, body in
            box.attempts += 1
            if box.hang { throw URLError(.notConnectedToInternet) }
            return edge.answer(body)
        }, now: { box.at })
        receipts.setGrant(key.grant(of: Self.join(grant: Self.grantValue(key: key.publicKey))))
        let url = URL(string: "https://edge-a.example/v1/hls/\(Self.session)/720p/playlist.m3u8")!
        let grant = receipts.grant(for: Self.token())
        func master() {
            let meter = receipts.masterRequest(url, grant: grant)
            meter.opened()
            meter.end()
        }
        func play(_ ticks: Int) async {
            for _ in 0..<ticks {
                for _ in 0..<4 {
                    box.at += 4_900
                    let meter = receipts.request(url)
                    box.at += 100
                    meter.received(1_000)
                    meter.end()
                }
                await receipts.flush()
            }
        }
        master()
        await play(2)
        XCTAssertEqual(box.attempts, 1, "404 not_found: a node from before S68")
        edge.old = false
        edge.connection = "c_aaaaaaaaaaaaaaaa1"
        receipts.refused(url)
        await play(1)
        XCTAssertEqual(edge.receipts.count, 1)
        box.hang = true
        box.attempts = 0
        await play(30)
        XCTAssertGreaterThan(box.attempts, 8)
        XCTAssertLessThan(box.attempts, 14, "600 s: at most one a minute after the first ones")
        box.hang = false
        await play(4)
        XCTAssertGreaterThan(edge.receipts.count, 1)
        receipts.stop()
    }

    /// A node that took no receipts is asked again once a multivariant request with a grant succeeded (A3).
    func testAMultivariantRequestAsksANodeAgain() async throws {
        let box = Box()
        let key = ReceiptKey()
        let edge = FakeEdge("edge-a")
        edge.old = true
        let receipts = HLSReceipts(key: key, post: { _, body in edge.answer(body) }, now: { box.at })
        receipts.setGrant(key.grant(of: Self.join(grant: Self.grantValue(key: key.publicKey))))
        let url = URL(string: "https://edge-a.example/v1/hls/\(Self.session)/720p/playlist.m3u8")!
        for upgraded in [false, true] {
            if upgraded {
                edge.old = false
                edge.connection = "c_aaaaaaaaaaaaaaaa1"
                box.at += 6_000
                receipts.request(url).end()
                await receipts.flush()
                XCTAssertEqual(edge.posts.count, 1, "nothing but a multivariant request asks again")
            }
            let meter = receipts.masterRequest(url, grant: receipts.grant(for: Self.token()))
            box.at += 100
            meter.opened()
            meter.end()
            await receipts.flush()
        }
        XCTAssertEqual(edge.receipts.count, 1)
        receipts.stop()
    }

    /// `connection_closed.connection_id` (A2): on the wire, and what it is about.
    func testConnectionClosedNamesTheConnection() throws {
        func event(_ fields: String) throws -> ServerEvent {
            try JSONDecoder().decode(ServerEnvelope.self, from: Data("{\"type\":\"connection_closed\",\"seq\":2,\"ts_ms\":1,\"reason\":\"receipt_missing\"\(fields)}".utf8)).event
        }
        XCTAssertEqual(try event(""), .connectionClosed(reason: "receipt_missing"))
        XCTAssertEqual(try event(",\"connection_id\":\"c_1\""), .connectionClosed(reason: "receipt_missing", connectionId: "c_1"))
        let publications: [String?] = [nil, "c_2", "c_3"]
        XCTAssertEqual(ClosedConnection(id: nil, eventConnection: nil, publications: publications), .eventConnection)
        XCTAssertEqual(ClosedConnection(id: nil, eventConnection: "c_1", publications: publications), .eventConnection)
        XCTAssertEqual(ClosedConnection(id: "c_1", eventConnection: "c_1", publications: publications), .eventConnection)
        XCTAssertEqual(ClosedConnection(id: "c_3", eventConnection: "c_1", publications: publications), .publication(2))
        XCTAssertEqual(ClosedConnection(id: "c_9", eventConnection: "c_1", publications: publications), .unknown)
        XCTAssertEqual(ClosedConnection(id: "c_9", eventConnection: nil, publications: publications), .eventConnection)
        XCTAssertEqual(ClosedConnection(id: "c_2", eventConnection: nil, publications: publications), .publication(1))
    }

    /// The error of a POST that failed keeps its code and loses its URL, which holds the grant.
    func testAFailedPostHidesTheGrant() async throws {
        let key = ReceiptKey()
        let grant = key.grant(of: Self.join(grant: Self.grantValue(key: key.publicKey)))!
        let client = WhipClient(session: StubServer.session { _, _ in (-1, Data()) })
        do {
            _ = try await client.post(endpoint: URL(string: "https://sfu.example/v1/rtc/s/whep")!, offer: "v=0", token: "bmt1.t", receiptGrant: grant)
            XCTFail("the request fails")
        } catch {
            XCTAssertEqual((error as? URLError)?.code, .cannotConnectToHost)
            XCTAssertFalse("\(error) \((error as NSError).userInfo)".contains("brg1."))
        }
    }

    /// Nothing is signed before the connection was connected; a node that does not know it yet, or a failed
    /// request, is tried again; time with media arriving is connected, a publisher's hole is not (A2).
    func testReceiptsWaitAndTryAgain() async throws {
        let box = Box()
        let (receipts, _, clock) = connection(box)
        box.at = 40_000
        await receipts.poll()
        XCTAssertTrue(box.sent.isEmpty)
        clock.set(true, now: 41_000)
        for (index, code) in ["receipt_connection", "receipt_invalid", "network", "receipt_connection"].enumerated() {
            box.failure = BeamMediaError.service(code: code, status: 409, detail: nil, retryAfterMs: nil)
            box.at = 60_000 + Int64(index) * 20_000
            await receipts.poll()
        }
        XCTAssertEqual(box.sent.map { Self.int(Self.payload($0)["sequence"]) }, [1, 2, 3, 4])

        for (inbound, expected) in [(true, Int64(15_000)), (false, 12_000)] {
            let box = Box()
            let (receipts, _, clock) = connection(box, inbound: inbound)
            clock.set(true, now: 0)
            box.at = 10_000
            box.streams = [.init(id: "a", bytes: 1_000)]
            await receipts.poll()
            clock.set(false, now: 12_000)
            box.at = 15_000
            box.streams = [.init(id: "a", bytes: 2_000)] // consent withheld, media arrives
            await receipts.poll()
            box.at = 20_000 // nothing arrives: a hole
            await receipts.poll()
            XCTAssertEqual(box.sent.map { Self.int(Self.payload($0)["connected_ms"]) }, [expected])
        }
    }

    /// Through the proxy: the grant on the multivariant playlist only, the tag on every media fetch (objects
    /// and manifests), one more multivariant request after `403 receipt_missing`, no receipts without a grant.
    func testProxyCarriesTheGrantAndTheTag() async throws {
        let vectors = try JSONSerialization.jsonObject(with: Data(contentsOf: Bundle.module.url(forResource: "vectors", withExtension: nil)!
            .appendingPathComponent("beam-segment-manifest-v1.json"))) as! [String: Any]
        let envelope = ((vectors["valid"] as! [[String: Any]])[0])["envelope"] as! [String: Any]
        let manifest = try JSONSerialization.data(withJSONObject: envelope)
        let segment = MediaEncoding.fromHex((vectors["segments"] as! [[String: Any]])[1]["body"] as! String)!
        let packager = (vectors["node_key"] as! [String: Any])["public_key"] as! String
        let tag = "7BvNR78rWltTVtrg"
        for offered in [true, false] {
            let key = ReceiptKey()
            let refusals = Counter(offered ? 1 : 0)
            let session = StubServer.session { request, _ in
                switch request.url!.lastPathComponent {
                case "master.m3u8":
                    return (200, Data("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\n720p/playlist.m3u8?pc=bpc1.A.B\n".utf8))
                case "playlist.m3u8":
                    if refusals.take() { return (403, Data("{\"error\":\"receipt_missing\",\"detail\":null}".utf8)) }
                    return (200, Data("#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXT-X-MAP:URI=\"init_4cb00edfaf8511e0.mp4?v=\(tag)\"\n#EXTINF:2,\nseg_1200.m4s?v=\(tag)\n".utf8))
                case "manifest.json": return (200, manifest)
                case "receipt": return (200, Data("{\"node_id\":\"edge-0\",\"connection_id\":\"c_5Wq0mYb1kT3xZ8aR\",\"sequence\":0}".utf8))
                default: return (200, segment)
                }
            }
            let value = Self.grantValue(key: key.publicKey)
            let join = Self.join(grant: offered ? value : nil, manifestKey: packager)
            let proxy = VerifyingHLSProxy(join: join, token: Self.token(), session: session, receiptKey: key) { _ in join }
            let local = try await proxy.start()
            let base = local.deletingLastPathComponent()
            _ = try await URLSession.shared.data(from: local)
            let (text, _) = try await URLSession.shared.data(from: URL(string: "r/720p/playlist.m3u8", relativeTo: base)!)
            XCTAssertTrue(String(decoding: text, as: UTF8.self).contains("seg_1200.m4s?v=\(tag)"), "AVPlayer asks for tagged objects")
            let (body, _) = try await URLSession.shared.data(from: URL(string: "r/720p/seg_1200.m4s?v=\(tag)", relativeTo: base)!)
            XCTAssertEqual(body, segment)
            if offered { try await wait { StubServer.requests.contains { $0.url.lastPathComponent == "receipt" } } }
            proxy.stop()
            let requests = StubServer.requests
            func query(_ url: URL, _ name: String) -> [String?] {
                (URLComponents(url: url, resolvingAgainstBaseURL: true)?.queryItems ?? []).filter { $0.name == name }.map(\.value)
            }
            let masters = requests.filter { $0.url.lastPathComponent == "master.m3u8" }
            XCTAssertEqual(masters.count, offered ? 2 : 1)
            for request in masters {
                XCTAssertEqual(query(request.url, "receipt_grant"), offered ? [value] : [])
                XCTAssertEqual(query(request.url, "token"), [Self.token()])
            }
            for request in requests where request.url.lastPathComponent != "master.m3u8" {
                XCTAssertFalse(request.url.absoluteString.contains("receipt_grant"))
                XCTAssertFalse(request.url.absoluteString.contains("token="))
            }
            let objects = requests.filter { $0.url.lastPathComponent == "seg_1200.m4s" || $0.url.lastPathComponent == "manifest.json" }
            XCTAssertGreaterThanOrEqual(objects.count, 2)
            for request in objects { XCTAssertEqual(query(request.url, "v"), [tag], request.url.path) }
            let posts = requests.filter { $0.url.lastPathComponent == "receipt" }
            XCTAssertEqual(posts.isEmpty, !offered)
            if let post = posts.first { XCTAssertEqual(post.body, "{\"grant\":\"\(value)\",\"receipt\":null}") }
        }
    }

    private func wait(_ condition: () -> Bool) async throws {
        for _ in 0..<200 where !condition() { try await Task.sleep(nanoseconds: 10_000_000) }
        XCTAssertTrue(condition())
    }
}

/// A test's clock and what a connection sees and sends.
private final class Box: @unchecked Sendable {
    var at: Int64 = 0
    var streams: [RtcStreamReading] = []
    var sent: [String] = []
    var failure: Error?
    var hang = false
    var attempts = 0
}

private final class Counter: @unchecked Sendable {
    private let lock = NSLock()
    private var left: Int
    init(_ left: Int) { self.left = left }
    func take() -> Bool {
        lock.lock()
        defer { lock.unlock() }
        left -= 1
        return left >= 0
    }
}

/// The receipt side of an HLS node.
private final class FakeEdge: @unchecked Sendable {
    let node: String
    var connection: String?
    var old = false
    private let lock = NSLock()
    private var bodies: [[String: Any]] = []
    private var last: (connection: String, sequence: Int64)?

    init(_ node: String) { self.node = node }

    var posts: [[String: Any]] {
        lock.lock()
        defer { lock.unlock() }
        return bodies
    }
    /// The receipts taken (refused ones left out).
    private(set) var receipts: [String] = []
    var payloads: [[String: Any]] { receipts.map(ReceiptTests.payload) }

    func answer(_ body: Data) -> (status: Int, body: Data) {
        lock.lock()
        defer { lock.unlock() }
        let json = try! JSONSerialization.jsonObject(with: body) as! [String: Any]
        bodies.append(json)
        func error(_ status: Int, _ code: String) -> (status: Int, body: Data) {
            (status, Data("{\"error\":\"\(code)\",\"detail\":null}".utf8))
        }
        if old { return error(404, "not_found") }
        guard let connection else { return error(404, "receipt_unbound") }
        if let receipt = json["receipt"] as? String {
            let payload = ReceiptTests.payload(receipt)
            guard payload["connection"] as? String == connection else { return error(409, "receipt_connection") }
            let sequence = ReceiptTests.int(payload["sequence"])
            if let last, last.connection == connection, sequence <= last.sequence { return error(400, "receipt_invalid") }
            last = (connection, sequence)
            receipts.append(receipt)
        }
        let sequence = last?.connection == connection ? last!.sequence : 0
        return (200, Data("{\"node_id\":\"\(node)\",\"connection_id\":\"\(connection)\",\"sequence\":\(sequence)}".utf8))
    }
}

/// Answers every request of a URLSession from a closure and records it.
final class StubServer: URLProtocol {
    typealias Handler = @Sendable (URLRequest, Data) -> (Int, Data)
    private static let lock = NSLock()
    private static var handler: Handler = { _, _ in (404, Data()) }
    private static var recorded: [(url: URL, body: String)] = []

    static var requests: [(url: URL, body: String)] { lock.locked { recorded } }

    static func session(_ handler: @escaping Handler) -> URLSession {
        lock.locked {
            Self.handler = handler
            recorded = []
        }
        let configuration = URLSessionConfiguration.ephemeral
        configuration.protocolClasses = [StubServer.self]
        return URLSession(configuration: configuration)
    }

    override class func canInit(with request: URLRequest) -> Bool { true }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }
    override func stopLoading() {}

    override func startLoading() {
        var body = request.httpBody ?? Data()
        if let stream = request.httpBodyStream {
            stream.open()
            var buffer = [UInt8](repeating: 0, count: 4_096)
            while stream.hasBytesAvailable {
                let count = stream.read(&buffer, maxLength: buffer.count)
                if count <= 0 { break }
                body.append(buffer, count: count)
            }
            stream.close()
        }
        let handler = Self.lock.locked { () -> Handler in
            Self.recorded.append((request.url!, String(decoding: body, as: UTF8.self)))
            return Self.handler
        }
        let (status, data) = handler(request, body)
        if status < 0 {
            client?.urlProtocol(self, didFailWithError: URLError(.cannotConnectToHost, userInfo: [NSURLErrorFailingURLErrorKey: request.url!]))
            return
        }
        let response = HTTPURLResponse(url: request.url!, statusCode: status, httpVersion: "HTTP/1.1", headerFields: nil)!
        client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
        client?.urlProtocol(self, didLoad: data)
        client?.urlProtocolDidFinishLoading(self)
    }
}
