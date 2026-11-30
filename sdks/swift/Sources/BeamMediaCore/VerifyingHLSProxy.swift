import CryptoKit
import Foundation
import Network

/// A loopback HTTP server between a native HLS player (AVPlayer) and Beam edges
/// (docs/media-delivery.md sections 11.3 and 12). Native players cannot check segment hashes, so
/// the player reads `http://127.0.0.1:<port>/<random 128-bit prefix>/master.m3u8` (other local apps
/// cannot guess the prefix; requests without it are refused) and the proxy:
///
/// - fetches the multivariant playlist with `?token=` once and keeps each rendition's playback
///   credential (`pc=`) from the edge's rewritten variant URIs;
/// - forwards media playlist requests (LL-HLS blocking parameters included) with the credential;
/// - verifies every signed segment manifest with the join response's `manifest_keys`, bound to the
///   session, packager and rendition (live: exactly one key, non-decreasing sequence; recording:
///   the key of the object's generation and the requested page of `<rendition>/g<g>/manifest.json`,
///   the page computed from the stitched VOD playlist);
/// - checks the SHA-256 of every init segment, segment and part before serving it, refetching a
///   mismatching object from another edge and counting `segment_hash_mismatch`;
/// - fails over between the ranked edges, and re-joins the directory (new endpoints, credentials,
///   manifest keys) on 401 or when manifests stop verifying (package re-placement).
public final class VerifyingHLSProxy: @unchecked Sendable {
    public struct Stats: Sendable {
        public var bytesReceived: Int64 = 0
        public var edgeSwitches = 0
        public var errors: [String: Int] = [:]
        public var renditionId: String?
        public var nodeId: String?
    }

    public enum Event: Sendable {
        case edgeChanged(region: String, rank: Int)
        case renditionChanged(renditionId: String)
        case integrityFailed(code: String, uri: String)
    }

    /// A variant of the multivariant playlist.
    public struct Rendition: Sendable, Equatable {
        public let renditionId: String
        public let bandwidth: Int
        public let width: Int?
        public let height: Int?
    }

    /// Called on the proxy's queue.
    public var onEvent: (@Sendable (Event) -> Void)?
    private var renditionList: [Rendition] = []
    public var renditions: [Rendition] { lock.locked { renditionList } }

    /// Returns a fresh join response (re-join with the current token, excluding failed nodes).
    public typealias Rejoin = @Sendable (_ excludeNodeIds: [String]) async throws -> JoinResponse

    private let lock = NSLock()
    private var join: JoinResponse
    private var token: String
    private let rejoin: Rejoin
    private let session: URLSession
    private var listener: NWListener?
    private let queue = DispatchQueue(label: "beam.media.hls-proxy")
    private var edgeIndex = 0
    private var excluded: [String] = []
    private var credentials: [String: String] = [:]
    /// Per rendition: object URI (relative to the rendition directory, `g<g>/…` for a recording) → SHA-256.
    private var hashes: [String: [String: String]] = [:]
    /// Per rendition, the live manifests accepted, for the sequence floors (section 11.3, S53).
    private var floors: [String: ManifestFloors] = [:]
    /// Re-join pacing and the re-join in flight (single flight: concurrent failures share it).
    private let pacing = RejoinPacing()
    private var rejoinTask: Task<Void, Error>?
    private var edgeAnnounced = false
    private var terminalError: BeamMediaError?

    /// The last error after which playback cannot continue (token refused, session ended or unknown,
    /// token revoked), if any request met one: a failed AVPlayerItem is then final, not restarted.
    public var lastTerminalError: BeamMediaError? { lock.locked { terminalError } }
    /// Per rendition, from its media playlist: live, init URI → msn of a segment using it; VOD, the
    /// generation and page of every object.
    private var playlistIndex: [String: HLSPlaylistIndex] = [:]
    private var stats = Stats()
    /// Random 128-bit path prefix of every local URL.
    private let pathPrefix: String = {
        var bytes = [UInt8](repeating: 0, count: 16)
        for index in bytes.indices { bytes[index] = UInt8.random(in: 0...255) }
        return MediaEncoding.hex(Data(bytes))
    }()
    /// Largest body accepted from an edge for a playlist or manifest.
    static let maxPlaylistBytes = 8 << 20
    /// Largest init segment accepted (manifests carry no size for it).
    static let maxInitBytes = 4 << 20
    private var sizes: [String: [String: Int64]] = [:]
    private var loader: CappedLoader!
    /// LL-HLS blocking requests (`_HLS_msn`, `_HLS_part`): an edge holds them until the part they
    /// name exists, up to 3 × the target duration (section 12), so they get their own deadline
    /// (the hold limit plus a margin) on a session whose idle timeout allows the longest hold.
    private var blockingLoader: CappedLoader!
    /// Per rendition, the target duration (s) its media playlist declares.
    private var targetDurations: [String: Double] = [:]
    /// Holds last at most this many target durations (section 12).
    static let holdTargetDurations: Double = 3
    /// Beyond the hold limit: an edge's upstream request may wait this long past its parent's hold.
    static let holdMargin: TimeInterval = 10
    /// Before a rendition's playlist was seen: the largest target duration of an encoded ladder.
    static let unknownTargetDuration: Double = 15
    /// The largest target duration a session can declare (source ladder, 10 s segments, 10 s GOP).
    static let maxTargetDuration: Double = 30
    private var currentRendition: String?
    /// The playback tag of the latest media playlist (12.4); nil: its node tags nothing.
    private var playbackTag: String?
    private let receiptKey: ReceiptKey?
    private let receipts: HLSReceipts?
    public private(set) var port: UInt16 = 0

    /// `session` supplies only its configuration: edge requests run on a private delegate session
    /// (to cap response sizes while reading), never on the caller's session or its delegate.
    public init(join: JoinResponse, token: String, session: URLSession? = nil, receiptKey: ReceiptKey? = nil, rejoin: @escaping Rejoin) {
        self.join = join
        self.token = token
        self.rejoin = rejoin
        if let session {
            self.session = session
        } else {
            let config = URLSessionConfiguration.ephemeral
            config.timeoutIntervalForRequest = 30
            config.requestCachePolicy = .reloadIgnoringLocalCacheData
            self.session = URLSession(configuration: config)
        }
        self.receiptKey = receiptKey
        let http = self.session
        receipts = receiptKey.map { key in
            HLSReceipts(key: key, post: { url, body in
                var request = URLRequest(url: url, timeoutInterval: 10)
                request.httpMethod = "POST"
                request.setValue("application/json", forHTTPHeaderField: "Content-Type")
                request.httpBody = body
                let (data, response) = try await http.data(for: request)
                return ((response as? HTTPURLResponse)?.statusCode ?? 0, data)
            })
        }
        receipts?.setGrant(receiptKey?.grant(of: join))
        loader = CappedLoader(configuration: self.session.configuration)
        let blocking = self.session.configuration.copy() as! URLSessionConfiguration
        blocking.timeoutIntervalForRequest = max(blocking.timeoutIntervalForRequest,
                                                 Self.holdTargetDurations * Self.maxTargetDuration + Self.holdMargin)
        blockingLoader = CappedLoader(configuration: blocking)
    }

    public var isVOD: Bool { join.sessionId.hasPrefix("mrec_") || join.deliveryProfile == .vod }

    /// Starts listening on 127.0.0.1 and returns the multivariant playlist URL for the player.
    public func start() async throws -> URL {
        let parameters = NWParameters.tcp
        parameters.requiredLocalEndpoint = NWEndpoint.hostPort(host: "127.0.0.1", port: .any)
        let listener = try NWListener(using: parameters)
        self.listener = listener
        listener.newConnectionHandler = { [weak self] connection in self?.accept(connection) }
        let port: UInt16 = try await withCheckedThrowingContinuation { continuation in
            let once = Once()
            listener.stateUpdateHandler = { state in
                switch state {
                case .ready:
                    if once.claim() { continuation.resume(returning: listener.port?.rawValue ?? 0) }
                case let .failed(error):
                    if once.claim() { continuation.resume(throwing: error) }
                default: break
                }
            }
            listener.start(queue: queue)
        }
        self.port = port
        return URL(string: "http://127.0.0.1:\(port)/\(pathPrefix)/master.m3u8")!
    }

    /// Stops listening and cancels edge requests (the proxy's private session only).
    public func stop() {
        receipts?.stop()
        listener?.cancel()
        listener = nil
        loader.invalidate()
        blockingLoader.invalidate()
        lock.locked { rejoinTask }?.cancel()
    }

    public func updateToken(_ token: String) { lock.locked { self.token = token } }

    /// Stats since the last call (the beacon period).
    public func takeStats() -> Stats {
        lock.locked {
            let current = stats
            stats = Stats(renditionId: current.renditionId, nodeId: current.nodeId)
            return current
        }
    }

    public func record(error code: String) { lock.locked { stats.errors[code, default: 0] += 1 } }

    // MARK: HTTP server

    private func accept(_ connection: NWConnection) {
        connection.start(queue: queue)
        receiveRequest(on: connection, buffer: Data())
    }

    private func receiveRequest(on connection: NWConnection, buffer: Data) {
        connection.receive(minimumIncompleteLength: 1, maximumLength: 65_536) { [weak self] data, _, complete, error in
            guard let self else { return }
            var buffer = buffer
            if let data { buffer.append(data) }
            if let end = buffer.range(of: Data("\r\n\r\n".utf8)) {
                let head = String(decoding: buffer[..<end.lowerBound], as: UTF8.self)
                let rest = buffer[end.upperBound...]
                Task {
                    let response = await self.respond(to: head)
                    connection.send(content: response, completion: .contentProcessed { _ in
                        if complete || error != nil { connection.cancel() } else { self.receiveRequest(on: connection, buffer: Data(rest)) }
                    })
                }
            } else if complete || error != nil || buffer.count > 65_536 {
                connection.cancel()
            } else {
                self.receiveRequest(on: connection, buffer: buffer)
            }
        }
    }

    private func respond(to head: String) async -> Data {
        let requestLine = head.split(separator: "\r\n", maxSplits: 1).first.map(String.init) ?? ""
        let parts = requestLine.split(separator: " ")
        guard parts.count >= 2, parts[0] == "GET" || parts[0] == "HEAD", let url = URLComponents(string: String(parts[1])) else {
            return Self.http(status: 400, type: "text/plain", body: Data("bad request".utf8))
        }
        guard url.path.hasPrefix("/\(pathPrefix)/") else {
            return Self.http(status: 403, type: "text/plain", body: Data("forbidden".utf8))
        }
        let path = String(url.path.dropFirst(pathPrefix.count + 1))
        let query = url.queryItems ?? []
        do {
            if path == "/master.m3u8" {
                return Self.http(status: 200, type: "application/vnd.apple.mpegurl", body: try await master())
            }
            let segments = path.split(separator: "/").map(String.init)
            // /r/<rendition>/<object>, or /r/<rendition>/g<generation>/<object> for a recording.
            guard segments.count == 3 || (segments.count == 4 && HLSPlaylistIndex.generation(of: segments[2]) != nil), segments[0] == "r" else {
                return Self.http(status: 404, type: "text/plain", body: Data())
            }
            let rendition = segments[1]
            let object = segments.dropFirst(2).joined(separator: "/")
            if object == "playlist.m3u8" {
                return Self.http(status: 200, type: "application/vnd.apple.mpegurl", body: try await mediaPlaylist(rendition: rendition, query: query))
            }
            let tag = query.first { $0.name == ReceiptRules.playbackTagQueryParameter }?.value
            let body = try await verifiedObject(rendition: rendition, uri: object, tag: tag)
            return Self.http(status: 200, type: object.hasSuffix(".mp4") || object.hasSuffix(".m4s") ? "video/mp4" : "application/octet-stream", body: body)
        } catch {
            // AVPlayer only sees a 502: the player reads the final cause here before restarting.
            if let error = error as? BeamMediaError, error.endsPlayback { lock.locked { terminalError = error } }
            return Self.http(status: 502, type: "text/plain", body: Data("\(error)".utf8))
        }
    }

    private static func http(status: Int, type: String, body: Data) -> Data {
        let reason = status == 200 ? "OK" : status == 404 ? "Not Found" : status == 400 ? "Bad Request" : status == 403 ? "Forbidden" : "Bad Gateway"
        var head = "HTTP/1.1 \(status) \(reason)\r\nContent-Type: \(type)\r\nContent-Length: \(body.count)\r\n"
        head += "Cache-Control: no-store\r\nConnection: keep-alive\r\n\r\n"
        return Data(head.utf8) + body
    }

    // MARK: Upstream

    private var edges: [JoinEndpoint] { (join.hls?.edges ?? []).sorted { $0.rank < $1.rank } }

    private func currentEdge() throws -> JoinEndpoint {
        try lock.locked {
            let list = edges
            guard !list.isEmpty else { throw BeamMediaError.service(code: "no_capacity", status: 503, detail: "no HLS edge", retryAfterMs: nil) }
            return list[edgeIndex % list.count]
        }
    }

    /// `/v1/hls/<session>/` on the current edge.
    private func base(_ edge: JoinEndpoint) -> URL {
        edge.url.deletingLastPathComponent()
    }

    /// The deadline of a request for `rendition` with `query`: nil for an ordinary request (the
    /// session's), the hold limit plus a margin for a blocking one (on the blocking session, whose idle
    /// timeout allows the longest hold: a second `URLSession` is simpler than per-request overrides of
    /// a session-level timeout).
    private func blockingTimeout(rendition: String, query: [URLQueryItem]) -> TimeInterval? {
        guard query.contains(where: { $0.name == "_HLS_msn" || $0.name == "_HLS_part" }) else { return nil }
        let target = lock.locked { targetDurations[rendition] ?? targetDurations.values.max() } ?? Self.unknownTargetDuration
        // One blocking deadline in every player: the hold limit plus the margin.
        return Self.holdTargetDurations * target + Self.holdMargin
    }

    /// `EXT-X-TARGETDURATION` of a media playlist, in seconds.
    static func targetDuration(_ playlist: String) -> Double? {
        let tag = "#EXT-X-TARGETDURATION:"
        for line in playlist.split(whereSeparator: \.isNewline) where line.hasPrefix(tag) {
            if let value = Double(line.dropFirst(tag.count).trimmingCharacters(in: .whitespaces)), value.isFinite, value > 0 {
                return min(value, maxTargetDuration)
            }
        }
        return nil
    }

    /// GET on the current edge; network errors and 5xx move to the next edge (then re-join).
    /// `timeout` (a blocking request's hold limit plus margin) replaces the session's request timeout.
    private func fetch(_ build: (URL) -> URL, attempts: Int = 3, maxBytes: Int = VerifyingHLSProxy.maxPlaylistBytes,
                       timeout: TimeInterval? = nil, master: Bool = false) async throws -> (Data, HTTPURLResponse) {
        var lastError: Error = BeamMediaError.transport("no edge")
        for _ in 0..<max(attempts, 1) {
            let edge = try currentEdge()
            var url = build(base(edge))
            let meter: HLSReceipts.Meter?
            if master {
                let grant = receipts?.grant(for: lock.locked { token })
                url = WhipClient.url(url, with: grant)
                meter = receipts?.masterRequest(url, grant: grant)
            } else {
                meter = receipts?.request(url)
            }
            defer { meter?.end() }
            do {
                let (data, http) = try await (timeout == nil ? loader : blockingLoader)
                    .load(url, maxBytes: maxBytes, timeout: timeout, received: { meter?.received($0) })
                if http.statusCode == 200 { meter?.opened() }
                if http.statusCode == 401 {
                    // Token or playback credential refused (any body): the caller re-joins and fetches a
                    // fresh multivariant playlist (section 12.1).
                    let error = BeamMediaError.from(status: 401, data: data)
                    throw error.isUnauthorized ? error : BeamMediaError.http(status: 401, body: nil)
                }
                if http.statusCode == 403 {
                    let error = BeamMediaError.from(status: 403, data: data)
                    if error.isReceiptRefusal { receipts?.refused(url) }
                    throw error
                }
                if http.statusCode >= 500 || http.statusCode == 429 {
                    lastError = BeamMediaError.from(status: http.statusCode, data: data)
                    switchEdge(failed: edge)
                    continue
                }
                lock.locked {
                    stats.bytesReceived += Int64(data.count)
                    stats.nodeId = edge.nodeId
                }
                return (data, http)
            } catch let error as BeamMediaError {
                switch error {
                case .transport, .integrity:
                    // Network failure or an oversized body: next edge.
                    lastError = error
                    switchEdge(failed: edge)
                default:
                    throw error
                }
            } catch {
                lastError = error
                switchEdge(failed: edge)
            }
        }
        try await refreshJoin()
        throw lastError
    }

    private func switchEdge(failed edge: JoinEndpoint) {
        let next: JoinEndpoint? = lock.locked {
            edgeIndex += 1
            stats.edgeSwitches += 1
            if !excluded.contains(edge.nodeId) { excluded.append(edge.nodeId) }
            let list = edges
            return list.isEmpty ? nil : list[edgeIndex % list.count]
        }
        if let next { onEvent?(.edgeChanged(region: next.region, rank: next.rank)) }
    }

    /// Re-joins now (the join's expiry: follow the directory's ranking without interrupting).
    public func rejoinNow() async throws {
        try await refreshJoin(failure: false)
        if let edge = try? currentEdge() { onEvent?(.edgeChanged(region: edge.region, rank: edge.rank)) }
    }

    public var joinResponse: JoinResponse { lock.locked { join } }

    /// Re-joins the directory, paced (`RejoinPacing`) and single flight. A re-join that excludes failed
    /// nodes and finds nothing else (`topology_pending`, `no_capacity`) forgives them and asks for the
    /// full ranking.
    private func refreshJoin(failure: Bool = true) async throws {
        let task = lock.locked { () -> Task<Void, Error> in
            if let running = rejoinTask { return running }
            let task = Task { [weak self] in
                guard let self else { return }
                defer {
                    self.pacing.finished()
                    self.lock.locked { self.rejoinTask = nil }
                }
                let wait = self.pacing.delay(failure: failure)
                if wait > 0 { try await Task.sleep(nanoseconds: UInt64(wait * 1_000_000_000)) }
                self.pacing.started(failure: failure)
                let exclude = Array(self.lock.locked { self.excluded }.suffix(32))
                let fresh: JoinResponse
                do {
                    fresh = try await self.rejoin(exclude)
                } catch let error as BeamMediaError {
                    guard case let .service(code, _, _, retryAfter) = error else { throw error }
                    guard !exclude.isEmpty, code == "topology_pending" || code == "no_capacity" else {
                        self.pacing.retryAfter(ms: retryAfter)
                        throw error
                    }
                    self.lock.locked { self.excluded.removeAll() }
                    fresh = try await self.rejoin([])
                }
                self.lock.locked {
                    if fresh.hls?.manifestKeys != self.join.hls?.manifestKeys { self.floors.removeAll() }
                    self.join = fresh
                    self.receipts?.setGrant(self.receiptKey?.grant(of: fresh))
                    self.edgeIndex = 0
                    self.excluded.removeAll()
                    self.credentials.removeAll()
                }
            }
            rejoinTask = task
            return task
        }
        try await task.value
    }

    // MARK: Playlists

    /// The multivariant playlist. `rejoinOnUnauthorized` is false when the caller has just
    /// re-joined (one re-join per request).
    private func master(rejoinOnUnauthorized: Bool = true) async throws -> Data {
        // The token is read per attempt: a re-join may have renewed it.
        let build: (URL) -> URL = { [unowned self] base in
            var components = URLComponents(url: base.appendingPathComponent("master.m3u8"), resolvingAgainstBaseURL: false)!
            components.queryItems = [URLQueryItem(name: "token", value: self.lock.locked { self.token })]
            return components.url!
        }
        let (data, http) = rejoinOnUnauthorized ? try await fetchAuthorized(build) : try await fetch(build, master: true)
        guard let text = String(data: data, encoding: .utf8), text.hasPrefix("#EXTM3U") else { throw BeamMediaError.invalidResponse("master playlist") }
        let upstream = try http.url ?? base(currentEdge())
        var out: [String] = []
        var found: [Rendition] = []
        var pendingInf: String?
        for line in text.components(separatedBy: "\n").map({ $0.trimmingCharacters(in: .whitespacesAndNewlines) }) {
            if line.isEmpty { continue }
            if line.hasPrefix("#") {
                if line.hasPrefix("#EXT-X-STREAM-INF:") { pendingInf = line }
                out.append(rewriteAttributeURIs(line, relativeTo: upstream))
            } else {
                let local = rewriteVariant(line, relativeTo: upstream)
                if let inf = pendingInf, let local {
                    found.append(Self.rendition(inf: inf, id: local.split(separator: "/").map(String.init)[1]))
                }
                pendingInf = nil
                out.append(local ?? line)
            }
        }
        let first = lock.locked { () -> Bool in
            renditionList = found
            defer { edgeAnnounced = true }
            return !edgeAnnounced
        }
        // The first edge is a selection too: announce it once it served the multivariant playlist.
        if first, let edge = try? currentEdge() { onEvent?(.edgeChanged(region: edge.region, rank: edge.rank)) }
        return Data((out.joined(separator: "\n") + "\n").utf8)
    }

    /// Fetches with one re-join on 401/403 (the token or credential was refused).
    private func fetchAuthorized(_ build: @escaping (URL) -> URL) async throws -> (Data, HTTPURLResponse) {
        do {
            return try await fetch(build, master: true)
        } catch let error as BeamMediaError {
            guard error.isUnauthorized else { throw error }
            try await refreshJoin()
            return try await fetch(build, master: true)
        }
    }

    /// `<rendition>/playlist.m3u8?pc=…` → `/r/<rendition>/playlist.m3u8`, keeping the credential.
    private func rewriteVariant(_ uri: String, relativeTo base: URL) -> String? {
        guard let absolute = URL(string: uri, relativeTo: base)?.absoluteURL,
              let components = URLComponents(url: absolute, resolvingAgainstBaseURL: false) else { return nil }
        let parts = components.path.split(separator: "/").map(String.init)
        guard parts.count >= 2, parts.last == "playlist.m3u8" else { return nil }
        let rendition = parts[parts.count - 2]
        if let pc = components.queryItems?.first(where: { $0.name == "pc" })?.value { lock.locked { credentials[rendition] = pc } }
        return "/\(pathPrefix)/r/\(rendition)/playlist.m3u8"
    }

    private func rewriteAttributeURIs(_ line: String, relativeTo base: URL) -> String {
        guard let range = line.range(of: "URI=\"") else { return line }
        let start = range.upperBound
        guard let end = line[start...].firstIndex(of: "\"") else { return line }
        let uri = String(line[start..<end])
        guard let local = rewriteVariant(uri, relativeTo: base) else { return line }
        return line.replacingCharacters(in: start..<end, with: local)
    }

    private func mediaPlaylist(rendition: String, query: [URLQueryItem], retried: Bool = false) async throws -> Data {
        guard SegmentManifest.isRenditionId(rendition) else { throw BeamMediaError.invalidResponse("rendition") }
        let changed = lock.locked { () -> Bool in
            defer { stats.renditionId = rendition; currentRendition = rendition }
            return currentRendition != rendition
        }
        if changed { onEvent?(.renditionChanged(renditionId: rendition)) }
        var credential = lock.locked { credentials[rendition] }
        if credential == nil {
            _ = try await master()
            credential = lock.locked { credentials[rendition] }
        }
        let blocking = query.filter { ["_HLS_msn", "_HLS_part", "_HLS_skip"].contains($0.name) }
        let build: (URL) -> URL = { base in
            var components = URLComponents(url: base.appendingPathComponent(rendition).appendingPathComponent("playlist.m3u8"), resolvingAgainstBaseURL: false)!
            components.queryItems = blocking + (credential.map { [URLQueryItem(name: "pc", value: $0)] } ?? [])
            return components.url!
        }
        let data: Data
        let http: HTTPURLResponse
        do {
            (data, http) = try await fetch(build, timeout: blockingTimeout(rendition: rendition, query: blocking))
        } catch let error as BeamMediaError {
            if error.isReceiptRefusal, !retried {
                // The node ended this connection for its receipts (11.7): a multivariant request opens another.
                lock.locked { credentials.removeAll() }
                _ = try await master()
                return try await mediaPlaylist(rendition: rendition, query: query, retried: true)
            }
            // An expired or refused credential: re-join and fetch a fresh multivariant playlist, once.
            guard error.isUnauthorized, !retried else { throw error }
            try await refreshJoin()
            _ = try await master(rejoinOnUnauthorized: false)
            return try await mediaPlaylist(rendition: rendition, query: query, retried: true)
        }
        guard let text = String(data: data, encoding: .utf8) else { throw BeamMediaError.invalidResponse("media playlist") }
        let relative = relativize(text)
        let target = Self.targetDuration(text)
        if let url = http.url { receipts?.playlist(url, targetDuration: target) }
        lock.locked {
            playbackTag = HLSPlaylistIndex.playbackTag(of: relative)
            playlistIndex[rendition] = HLSPlaylistIndex(playlist: relative)
            if let target { targetDurations[rendition] = target }
        }
        if !isVOD {
            // Hashes for what this playlist lists: the manifest of the same blocking point.
            try await loadManifest(rendition: rendition, query: blocking.filter { $0.name != "_HLS_skip" }, page: nil)
        }
        return Data(relative.utf8)
    }

    /// Absolute URIs on an edge become relative to the rendition directory (served by the proxy),
    /// keeping a recording's generation directory (`g<g>/<file>`).
    private func relativize(_ text: String) -> String {
        text.components(separatedBy: "\n").map { line -> String in
            if !line.hasPrefix("#"), line.hasPrefix("http"), let url = URL(string: line.trimmingCharacters(in: .whitespaces)) {
                return HLSPlaylistIndex.relative(url)
            }
            if line.hasPrefix("#"), let range = line.range(of: "URI=\"http") {
                let start = line.index(range.lowerBound, offsetBy: 5)
                if let end = line[start...].firstIndex(of: "\""), let url = URL(string: String(line[start..<end])) {
                    return line.replacingCharacters(in: start..<end, with: HLSPlaylistIndex.relative(url))
                }
            }
            return line
        }.joined(separator: "\n")
    }

    static func rendition(inf: String, id: String) -> Rendition {
        func attribute(_ name: String) -> String? {
            guard let range = inf.range(of: name + "=") else { return nil }
            return String(inf[range.upperBound...].prefix { $0 != "," })
        }
        let resolution = attribute("RESOLUTION")?.split(separator: "x").compactMap { Int($0) }
        return Rendition(renditionId: id, bandwidth: Int(attribute("BANDWIDTH") ?? "") ?? 0,
                         width: resolution?.count == 2 ? resolution![0] : nil, height: resolution?.count == 2 ? resolution![1] : nil)
    }

    // MARK: Manifests and objects

    /// The keys a manifest may be signed with: live, the one entry without `generation`; a
    /// recording's generation `g`, the entry of that generation.
    private func manifestKeys(generation: Int?) -> [ManifestKey] {
        let keys = lock.locked { join.hls?.manifestKeys ?? [] }
        if let generation { return keys.filter { $0.generation == generation } }
        if isVOD { return keys }
        return Array(keys.filter { $0.generation == nil }.prefix(1))
    }

    /// Fetches and verifies a manifest, then records its hashes for the rendition (for a recording,
    /// generation `generation`'s page under `<rendition>/g<generation>/`).
    private func loadManifest(rendition: String, query: [URLQueryItem], page: Int64?, generation: Int? = nil, retried: Bool = false) async throws {
        let timeout = page == nil ? blockingTimeout(rendition: rendition, query: query) : nil
        // With the playlist's tag (12.4): untagged, its bytes would belong to no viewer.
        let tagItems = Self.tagItems(lock.locked { playbackTag })
        let (data, _) = try await fetch({ base in
            var directory = base.appendingPathComponent(rendition)
            if let generation { directory = directory.appendingPathComponent("g\(generation)") }
            var components = URLComponents(url: directory.appendingPathComponent("manifest.json"), resolvingAgainstBaseURL: false)!
            let items = (page.map { [URLQueryItem(name: "page", value: String($0))] } ?? query) + tagItems
            components.queryItems = items.isEmpty ? nil : items
            return components.url!
        }, timeout: timeout)
        let envelope = try SignedEnvelope.decode(data)
        let keys = manifestKeys(generation: generation)
        // Live: the sequence floor and window of the blocking point asked (section 11.3, S53).
        let msn = page == nil ? query.first(where: { $0.name == "_HLS_msn" })?.value.flatMap { Int64($0) } : nil
        let minimum = page == nil ? lock.locked { (floors[rendition] ?? ManifestFloors()).floor(msn: msn) } : 0
        let prefix = generation.map { "g\($0)/" } ?? ""
        var lastError = BeamMediaError.manifest(.envelopeInvalid)
        var wrongWindow = false
        for key in keys {
            guard let publicKey = MediaEncoding.decodeB64url(key.publicKey) else { continue }
            do {
                let manifest = try SegmentManifest.verify(envelope: envelope, packagerKey: publicKey,
                                                          expect: .init(sessionId: key.sessionId, renditionId: rendition, nodeId: key.nodeId,
                                                                        minSequence: minimum, page: page))
                if let msn, manifest.window.lastMsn != msn {
                    // The edge's answer to another blocking point: another edge, no re-join.
                    lastError = .manifest(.mismatch)
                    wrongWindow = true
                    break
                }
                lock.locked {
                    if page == nil {
                        var state = floors[rendition] ?? ManifestFloors()
                        state.accept(sequence: manifest.sequence, window: manifest.window)
                        floors[rendition] = state
                    }
                    var map = hashes[rendition] ?? [:]
                    if map.count > 4_096 { map.removeAll() }
                    map[prefix + manifest.initSegment.uri] = manifest.initSegment.sha256
                    for entry in manifest.entries { map[prefix + entry.uri] = entry.sha256 }
                    hashes[rendition] = map
                    var sizeMap = map.count > 4_096 ? [:] : (sizes[rendition] ?? [:])
                    for entry in manifest.entries { sizeMap[prefix + entry.uri] = entry.bytes }
                    sizes[rendition] = sizeMap
                }
                return
            } catch let BeamMediaError.manifest(code) {
                lastError = .manifest(code)
            }
        }
        var stale = false
        if case .manifest(.stale) = lastError { stale = true }
        if wrongWindow || stale, !retried {
            // A lagging edge, or one answering another blocking point: ask another one.
            if let edge = try? currentEdge() { switchEdge(failed: edge) }
            return try await loadManifest(rendition: rendition, query: query, page: page, generation: generation, retried: true)
        }
        if case .manifest(.envelopeInvalid) = lastError, !retried {
            // The packager may have changed: new manifest_keys from a fresh join (section 11.3).
            try await refreshJoin()
            return try await loadManifest(rendition: rendition, query: query, page: page, generation: generation, retried: true)
        }
        record(error: lastError.mediaCode)
        onEvent?(.integrityFailed(code: lastError.mediaCode, uri: "\(rendition)/\(prefix)manifest.json"))
        throw lastError
    }

    private static func tagItems(_ tag: String?) -> [URLQueryItem] {
        tag.map { [URLQueryItem(name: ReceiptRules.playbackTagQueryParameter, value: $0)] } ?? []
    }

    private func verifiedObject(rendition: String, uri: String, tag: String? = nil) async throws -> Data {
        let (_, file) = HLSPlaylistIndex.split(uri)
        guard SegmentManifest.isSegmentUri(file), SegmentManifest.isRenditionId(rendition) else { throw BeamMediaError.invalidResponse("object name") }
        if lock.locked({ hashes[rendition]?[uri] }) == nil {
            try await loadManifestFor(rendition: rendition, uri: uri)
        }
        for attempt in 0..<2 {
            // The response may not exceed the size the signed manifest gives (init: a fixed cap).
            let cap = lock.locked { sizes[rendition]?[uri] }.map { Int(clamping: $0) } ?? Self.maxInitBytes
            let items = Self.tagItems(tag ?? lock.locked { playbackTag })
            let (body, _) = try await fetch({ base in
                let url = uri.split(separator: "/").reduce(base.appendingPathComponent(rendition)) { $0.appendingPathComponent(String($1)) }
                guard !items.isEmpty, var components = URLComponents(url: url, resolvingAgainstBaseURL: false) else { return url }
                components.queryItems = items
                return components.url ?? url
            }, maxBytes: cap)
            guard let expected = lock.locked({ hashes[rendition]?[uri] }) else { throw BeamMediaError.manifest(.mismatch) }
            if let digest = MediaEncoding.fromHex(expected), MediaEncoding.constantTimeEqual(Data(SHA256Digest.of(body)), digest) {
                pacing.healthy()
                return body
            }
            record(error: "segment_hash_mismatch")
            onEvent?(.integrityFailed(code: "segment_hash_mismatch", uri: "\(rendition)/\(uri)"))
            if attempt == 0, let edge = try? currentEdge() { switchEdge(failed: edge) }
        }
        throw BeamMediaError.manifest(.mismatch)
    }

    /// The manifest that lists an object not seen yet: live, the blocking manifest of its msn and
    /// part (`seg_<msn>.m4s`, `seg_<msn>.<part>.m4s`), or for an init segment the window at a
    /// segment that uses it (a window never spans an init change); VOD, the page of its generation
    /// that the playlist places it on.
    private func loadManifestFor(rendition: String, uri: String) async throws {
        let (generation, file) = HLSPlaylistIndex.split(uri)
        let position = HLSPlaylistIndex.position(file)
        let index = lock.locked { playlistIndex[rendition] }
        if isVOD {
            let page = index?.pages[uri] ?? 0
            try await loadManifest(rendition: rendition, query: [], page: page, generation: generation)
        } else {
            var query: [URLQueryItem] = []
            if let msn = position?.msn ?? index?.initMsn[file] {
                query.append(URLQueryItem(name: "_HLS_msn", value: String(msn)))
                if let part = position?.part { query.append(URLQueryItem(name: "_HLS_part", value: String(part))) }
            }
            try await loadManifest(rendition: rendition, query: query, page: nil)
        }
    }
}

/// The live manifests a player accepted for one rendition, and the sequence floor they set for the
/// next one (docs/media-delivery.md 11.3, S53): without a blocking point, the highest accepted; at
/// `_HLS_msn=m`, the highest accepted from a manifest windowed at a later segment (edges cache one
/// answer per blocking point, so answers for different points are not ordered by sequence); a DVR
/// seek (below the newest accepted window), none.
struct ManifestFloors {
    var highest: Int64 = 0
    var newestWindowFirst: Int64 = 0
    var recent: [(lastMsn: Int64, sequence: Int64)] = []

    func floor(msn: Int64?) -> Int64 {
        guard let msn else { return highest }
        if msn < newestWindowFirst { return 0 }
        return recent.filter { $0.lastMsn > msn }.map(\.sequence).max() ?? 0
    }

    mutating func accept(sequence: Int64, window: (firstMsn: Int64, lastMsn: Int64)) {
        if sequence >= highest {
            highest = sequence
            newestWindowFirst = max(newestWindowFirst, window.firstMsn)
        }
        recent.append((window.lastMsn, sequence))
        if recent.count > 8 { recent.removeFirst() }
    }
}

/// What a media playlist says about its objects (URIs relative to the rendition directory):
/// live, the msn of a segment using each init; VOD, the generation and page of every segment and
/// init. Pages (section 11.3) are local to a generation: each run of segments with the same
/// EXT-X-MAP is cut into chunks of 256, so the page of a segment comes from the playlist alone.
struct HLSPlaylistIndex {
    static let pageSegments: Int64 = 256
    var initMsn: [String: Int64] = [:]
    var pages: [String: Int64] = [:]

    init(playlist: String) {
        var map: String?
        var runMap: String?
        var generation: Int??
        var pagesBefore: Int64 = 0
        var inRun: Int64 = 0
        for raw in playlist.components(separatedBy: "\n") {
            let line = raw.trimmingCharacters(in: .whitespacesAndNewlines)
            if line.isEmpty { continue }
            if line.hasPrefix("#") {
                if line.hasPrefix("#EXT-X-MAP:"), let range = line.range(of: "URI=\"") {
                    let rest = line[range.upperBound...]
                    // Without its query: objects are asked for, and listed in manifests, by name.
                    if let end = rest.firstIndex(of: "\"") { map = rest[..<end].components(separatedBy: "?")[0] }
                }
                continue
            }
            let uri = line.components(separatedBy: "?")[0]
            let (segmentGeneration, file) = Self.split(uri)
            guard let position = Self.position(file), position.part == nil else { continue }
            if let map { initMsn[Self.split(map).file] = position.msn }
            if generation == nil || generation! != segmentGeneration {
                generation = .some(segmentGeneration)
                pagesBefore = 0
                inRun = 0
                runMap = map
            } else if map != runMap {
                pagesBefore += (inRun + Self.pageSegments - 1) / Self.pageSegments
                inRun = 0
                runMap = map
            }
            let page = pagesBefore + inRun / Self.pageSegments
            inRun += 1
            pages[uri] = page
            if let map, pages[map] == nil { pages[map] = page }
        }
    }

    /// `g<g>` → g (1-64), else nil.
    static func generation(of directory: String) -> Int? {
        guard directory.hasPrefix("g"), let value = Int(directory.dropFirst()), value >= 1, value <= 64,
              directory == "g\(value)" else { return nil }
        return value
    }

    /// `g<g>/<file>` → (g, file); any other URI → (nil, uri).
    static func split(_ uri: String) -> (generation: Int?, file: String) {
        let parts = uri.split(separator: "/", maxSplits: 1).map(String.init)
        if parts.count == 2, let generation = generation(of: parts[0]) { return (generation, parts[1]) }
        return (nil, uri)
    }

    /// `seg_<msn>.m4s` → (msn, nil), `seg_<msn>.<part>.m4s` → (msn, part), else nil.
    static func position(_ file: String) -> (msn: Int64, part: Int64?)? {
        guard file.hasPrefix("seg_"), file.hasSuffix(".m4s") else { return nil }
        let name = file.dropFirst(4).dropLast(4).split(separator: ".", omittingEmptySubsequences: false).map(String.init)
        guard let first = name.first, let msn = Int64(first) else { return nil }
        if name.count == 1 { return (msn, nil) }
        guard name.count == 2, let part = Int64(name[1]) else { return nil }
        return (msn, part)
    }

    /// An absolute object URL made relative to its rendition directory (`g<g>/<file>` or `<file>`), with its
    /// playback tag.
    static func relative(_ url: URL) -> String {
        let parts = url.pathComponents.filter { $0 != "/" }
        guard let file = parts.last else { return url.lastPathComponent }
        let items = URLComponents(url: url, resolvingAgainstBaseURL: true)?.queryItems ?? []
        let tag = items.first { $0.name == ReceiptRules.playbackTagQueryParameter }?.value.map { "?\(ReceiptRules.playbackTagQueryParameter)=\($0)" } ?? ""
        if parts.count >= 2, generation(of: parts[parts.count - 2]) != nil { return "\(parts[parts.count - 2])/\(file)\(tag)" }
        return file + tag
    }

    private static let taggedURI = try? NSRegularExpression(pattern: "[?&]\(ReceiptRules.playbackTagQueryParameter)=([A-Za-z0-9_-]{16})(?=[\"&\\s]|$)")

    /// The playback tag the node put on the object URIs of a media playlist (12.4), or nil.
    static func playbackTag(of playlist: String) -> String? {
        guard let match = taggedURI?.firstMatch(in: playlist, range: NSRange(playlist.startIndex..., in: playlist)),
              let range = Range(match.range(at: 1), in: playlist) else { return nil }
        return String(playlist[range])
    }
}

enum SHA256Digest {
    static func of(_ data: Data) -> Data { Data(SHA256.hash(data: data)) }
}

/// True exactly once (resumes a continuation from a callback that may fire repeatedly).
final class Once: @unchecked Sendable {
    private let lock = NSLock()
    private var done = false
    func claim() -> Bool { lock.locked { if done { return false }; done = true; return true } }
}

/// GETs that stop reading once a body exceeds its cap (an edge cannot make the player buffer more
/// than the signed manifest announces).
final class CappedLoader: NSObject, URLSessionDataDelegate, @unchecked Sendable {
    private final class Pending {
        let continuation: CheckedContinuation<(Data, HTTPURLResponse), Error>
        let maxBytes: Int
        let received: ((Int) -> Void)?
        var data = Data()
        var response: HTTPURLResponse?
        init(continuation: CheckedContinuation<(Data, HTTPURLResponse), Error>, maxBytes: Int, received: ((Int) -> Void)?) {
            self.continuation = continuation
            self.maxBytes = maxBytes
            self.received = received
        }
    }

    private var session: URLSession!
    private let lock = NSLock()
    private var pending: [Int: Pending] = [:]

    init(configuration: URLSessionConfiguration) {
        super.init()
        session = URLSession(configuration: configuration, delegate: self, delegateQueue: nil)
    }

    /// Cancels pending requests and releases the private session (it retains this delegate).
    func invalidate() {
        session.invalidateAndCancel()
        let all = lock.locked { () -> [Pending] in
            let all = Array(pending.values)
            pending.removeAll()
            return all
        }
        for entry in all { entry.continuation.resume(throwing: BeamMediaError.closed) }
    }

    /// `timeout`, when given, is the request's idle timeout (the session's otherwise); `received` gets the
    /// body bytes as they arrive.
    func load(_ url: URL, maxBytes: Int, timeout: TimeInterval? = nil, received: ((Int) -> Void)? = nil) async throws -> (Data, HTTPURLResponse) {
        try await withCheckedThrowingContinuation { continuation in
            // The session's cache policy and timeout, as a task created from the URL alone would use.
            let configuration = session.configuration
            let request = URLRequest(url: url, cachePolicy: configuration.requestCachePolicy,
                                     timeoutInterval: timeout ?? configuration.timeoutIntervalForRequest)
            let task = session.dataTask(with: request)
            lock.locked { pending[task.taskIdentifier] = Pending(continuation: continuation, maxBytes: maxBytes, received: received) }
            task.resume()
        }
    }

    private func finish(_ task: URLSessionTask, _ result: Result<(Data, HTTPURLResponse), Error>) {
        guard let entry = lock.locked({ pending.removeValue(forKey: task.taskIdentifier) }) else { return }
        entry.continuation.resume(with: result)
    }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive response: URLResponse,
                    completionHandler: @escaping (URLSession.ResponseDisposition) -> Void) {
        guard let http = response as? HTTPURLResponse, let entry = lock.locked({ pending[dataTask.taskIdentifier] }) else {
            completionHandler(.cancel)
            return
        }
        if http.expectedContentLength > Int64(entry.maxBytes) {
            completionHandler(.cancel)
            finish(dataTask, .failure(BeamMediaError.integrity("response_too_large")))
            return
        }
        lock.locked { entry.response = http }
        completionHandler(.allow)
    }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
        guard let entry = lock.locked({ pending[dataTask.taskIdentifier] }) else { return }
        entry.received?(data.count)
        let tooLarge = lock.locked { () -> Bool in
            entry.data.append(data)
            return entry.data.count > entry.maxBytes
        }
        if tooLarge {
            dataTask.cancel()
            finish(dataTask, .failure(BeamMediaError.integrity("response_too_large")))
        }
    }

    func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        guard let entry = lock.locked({ pending[task.taskIdentifier] }) else { return }
        if let error {
            finish(task, .failure(BeamMediaError.transport("\(error.localizedDescription)")))
            return
        }
        guard let response = lock.locked({ entry.response }) else {
            finish(task, .failure(BeamMediaError.transport("no HTTP response")))
            return
        }
        finish(task, .success((lock.locked { entry.data }, response)))
    }
}
