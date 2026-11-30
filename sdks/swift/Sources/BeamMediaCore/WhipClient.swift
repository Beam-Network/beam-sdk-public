import Foundation

/// WHIP (RFC 9725) and WHEP signalling against a node (docs/media-delivery.md section 8.5):
/// POST the offer, PATCH trickle ICE / ICE restart, DELETE the resource, and the node's ICE route.
public final class WhipClient: @unchecked Sendable {
    public struct Resource: Sendable {
        /// The endpoint the offer was posted to.
        public let endpoint: URL
        /// The resource URL from `Location` (`…/whip/<resource_id>` or `…/whep/<resource_id>`).
        public let location: URL
        public let answer: String
        public let etag: String?
        /// The connection to sign receipts for, when the node bound the grant (S68).
        public let receiptConnection: String?
    }

    private let session: URLSession

    public init(session: URLSession = .shared) { self.session = session }

    /// POSTs an SDP offer. `trackSources` fills `Beam-Track-Sources` (`<mid>=<source>`, WHIP only);
    /// `receiptGrant` goes beside the token (S68), in a query parameter nodes from before it ignore.
    public func post(endpoint: URL, offer: String, token: String, trackSources: [(mid: String, source: TrackSource)] = [],
                     receiptGrant: ReceiptGrant? = nil) async throws -> Resource {
        var request = URLRequest(url: Self.url(endpoint, with: receiptGrant))
        request.httpMethod = "POST"
        request.setValue("application/sdp", forHTTPHeaderField: "Content-Type")
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        if !trackSources.isEmpty {
            request.setValue(trackSources.map { "\($0.mid)=\($0.source.rawValue)" }.joined(separator: ","), forHTTPHeaderField: "Beam-Track-Sources")
        }
        request.httpBody = Data(offer.utf8)
        let (data, response): (Data, URLResponse)
        do {
            (data, response) = try await session.data(for: request)
        } catch let error as URLError where receiptGrant != nil {
            // The same error without the URL it failed on, which holds the grant: errors get logged.
            throw URLError(error.code)
        }
        guard let http = response as? HTTPURLResponse else { throw BeamMediaError.transport("no HTTP response") }
        guard http.statusCode == 201 || http.statusCode == 200 else { throw BeamMediaError.from(status: http.statusCode, data: data) }
        guard let location = http.value(forHTTPHeaderField: "Location"), let url = URL(string: location, relativeTo: endpoint)?.absoluteURL else {
            throw BeamMediaError.invalidResponse("WHIP/WHEP answer without Location")
        }
        guard let answer = String(data: data, encoding: .utf8), answer.hasPrefix("v=") else {
            throw BeamMediaError.invalidResponse("WHIP/WHEP answer is not SDP")
        }
        let connection = receiptGrant == nil ? nil : http.value(forHTTPHeaderField: ReceiptRules.connectionHeader)
        return Resource(endpoint: endpoint, location: url, answer: answer, etag: http.value(forHTTPHeaderField: "ETag"),
                        receiptConnection: connection.flatMap { ReceiptRules.isConnectionId($0) ? $0 : nil })
    }

    static func url(_ endpoint: URL, with grant: ReceiptGrant?) -> URL {
        guard let grant, var components = URLComponents(url: endpoint, resolvingAgainstBaseURL: true) else { return endpoint }
        components.queryItems = (components.queryItems ?? []) + [URLQueryItem(name: ReceiptRules.grantQueryParameter, value: grant.value)]
        return components.url ?? endpoint
    }

    /// `POST <resource>/receipt`, for a client without an event channel on that node (8.5).
    public func postReceipt(resource: Resource, token: String, receipt: String) async throws {
        var request = URLRequest(url: resource.location.appendingPathComponent("receipt"))
        request.httpMethod = "POST"
        request.timeoutInterval = 10
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.httpBody = Data("{\"receipt\":\"\(receipt)\"}".utf8)
        let (data, response) = try await session.data(for: request)
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        guard (200..<300).contains(status) else { throw BeamMediaError.from(status: status, data: data) }
    }

    /// PATCH with an SDP fragment: trickle candidates, or an ICE restart (new ufrag/pwd), which
    /// returns the node's fragment (200) to apply to the remote description.
    public func patch(resource: Resource, fragment: String, token: String, iceRestart: Bool) async throws -> String? {
        var request = URLRequest(url: resource.location)
        request.httpMethod = "PATCH"
        request.setValue("application/trickle-ice-sdpfrag", forHTTPHeaderField: "Content-Type")
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.setValue(iceRestart ? "\"*\"" : (resource.etag ?? "\"*\""), forHTTPHeaderField: "If-Match")
        request.httpBody = Data(fragment.utf8)
        let (data, response) = try await session.data(for: request)
        guard let http = response as? HTTPURLResponse else { throw BeamMediaError.transport("no HTTP response") }
        switch http.statusCode {
        case 204: return nil
        case 200: return String(data: data, encoding: .utf8)
        default: throw BeamMediaError.from(status: http.statusCode, data: data)
        }
    }

    public func delete(resource: Resource, token: String) async {
        var request = URLRequest(url: resource.location)
        request.httpMethod = "DELETE"
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        _ = try? await session.data(for: request)
    }

    /// `GET /v1/rtc/<session_id>/ice` on the node of a WHIP/WHEP endpoint: its STUN/TURN servers
    /// with short-lived TURN credentials.
    public func ice(endpoint: URL, token: String) async throws -> IceResponse {
        guard let url = Self.iceURL(for: endpoint) else { throw BeamMediaError.invalidResponse("endpoint is not /v1/rtc/<session>/(whip|whep)") }
        var request = URLRequest(url: url)
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        let (data, response) = try await session.data(for: request)
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        guard status == 200 else { throw BeamMediaError.from(status: status, data: data) }
        return try JSONDecoder().decode(IceResponse.self, from: data)
    }

    static func iceURL(for endpoint: URL) -> URL? {
        let parts = endpoint.path.split(separator: "/")
        guard parts.count >= 4, parts[0] == "v1", parts[1] == "rtc", parts[3] == "whip" || parts[3] == "whep" else { return nil }
        var components = URLComponents(url: endpoint, resolvingAgainstBaseURL: false)
        components?.path = "/v1/rtc/\(parts[2])/ice"
        components?.query = nil
        return components?.url
    }
}

/// SDP helpers for trickle ICE fragments (RFC 8840) and ICE restarts over WHIP/WHEP.
public enum SDPFragment {
    public struct Credentials: Equatable {
        public let ufrag: String
        public let pwd: String
    }

    public static func lines(_ sdp: String) -> [String] {
        sdp.components(separatedBy: "\n").map { $0.hasSuffix("\r") ? String($0.dropLast()) : $0 }.filter { !$0.isEmpty }
    }

    public static func credentials(in sdp: String) -> Credentials? {
        var ufrag: String?
        var pwd: String?
        for line in lines(sdp) {
            if ufrag == nil, line.hasPrefix("a=ice-ufrag:") { ufrag = String(line.dropFirst("a=ice-ufrag:".count)) }
            if pwd == nil, line.hasPrefix("a=ice-pwd:") { pwd = String(line.dropFirst("a=ice-pwd:".count)) }
        }
        guard let ufrag, let pwd else { return nil }
        return Credentials(ufrag: ufrag, pwd: pwd)
    }

    /// The first media section's mid (bundled transports carry candidates there).
    public static func firstMid(in sdp: String) -> String? {
        lines(sdp).first { $0.hasPrefix("a=mid:") }.map { String($0.dropFirst("a=mid:".count)) }
    }

    /// A fragment for an ICE restart or trickle: credentials, then candidates under the first mid.
    public static func make(credentials: Credentials, mid: String?, candidates: [String], endOfCandidates: Bool) -> String {
        var out = ["a=ice-ufrag:\(credentials.ufrag)", "a=ice-pwd:\(credentials.pwd)"]
        if let mid {
            out.append("m=audio 9 RTP/AVP 0")
            out.append("a=mid:\(mid)")
        }
        for candidate in candidates { out.append(candidate.hasPrefix("a=") ? candidate : "a=\(candidate)") }
        if endOfCandidates { out.append("a=end-of-candidates") }
        return out.joined(separator: "\r\n") + "\r\n"
    }

    /// Applies the node's restart fragment to the previous answer: new credentials in every media
    /// section, old candidates replaced by the fragment's.
    public static func apply(fragment: String, to answer: String) -> String {
        guard let credentials = credentials(in: fragment) else { return answer }
        let candidates = lines(fragment).filter { $0.hasPrefix("a=candidate:") || $0 == "a=end-of-candidates" }
        var out: [String] = []
        var inFirstMedia = false
        var addedCandidates = false
        for line in lines(answer) {
            if line.hasPrefix("m=") {
                if inFirstMedia && !addedCandidates {
                    out.append(contentsOf: candidates)
                    addedCandidates = true
                }
                inFirstMedia = !addedCandidates
            }
            if line.hasPrefix("a=candidate:") || line == "a=end-of-candidates" { continue }
            if line.hasPrefix("a=ice-ufrag:") { out.append("a=ice-ufrag:\(credentials.ufrag)"); continue }
            if line.hasPrefix("a=ice-pwd:") { out.append("a=ice-pwd:\(credentials.pwd)"); continue }
            out.append(line)
        }
        if !addedCandidates { out.append(contentsOf: candidates) }
        return out.joined(separator: "\r\n") + "\r\n"
    }
}
