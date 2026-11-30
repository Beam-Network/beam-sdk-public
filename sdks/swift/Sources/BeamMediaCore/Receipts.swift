import CryptoKit
import Foundation

// Delivery receipts, the client's side (docs/media-delivery.md 8.1, 8.2, 11.5, 11.7 and 12.4, S68).
//
// A call, stage or player generates one Ed25519 key in memory and joins with its public half
// (`receipt_key`). A directory that has a grant key answers a receipt grant, which the client gives to
// nodes beside its token; a node that bound it names the connection to sign for, and every
// `interval_ms` the client signs how long it was connected and the media bytes it counted. Without a
// grant, or with a directory or a node from before S68, nothing is signed and nothing else changes.
//
// Receipts never hold media back: one at a time per connection, bounded, a failure counted and
// forgotten. Keys, grants and receipts are never logged.

/// Constants of section 11.7.
public enum ReceiptRules {
    public static let grantPrefix = "brg1."
    public static let prefix = "bmr1."
    public static let grantQueryParameter = "receipt_grant"
    public static let connectionHeader = "Beam-Receipt-Connection"
    public static let playbackTagQueryParameter = "v"
    public static let minIntervalMs: Int64 = 5_000
    static let grantMaxLength = 1_024
    static let maxInteger: Int64 = 9_007_199_254_740_991

    /// `c_` and 16 to 40 base64url characters.
    static func isConnectionId(_ value: String) -> Bool {
        value.hasPrefix("c_") && Pattern.charset(String(value.dropFirst(2)), min: 16, max: 40, extra: [0x5f, 0x2d])
    }

    /// The target duration assumed before a media playlist declares one.
    static let unknownTargetMs: Int64 = 6_000
    /// A pause longer than this many target durations ends an HLS player's connection (11.5).
    static let pauseTargets: Int64 = 3
}

/// Milliseconds of a clock that never goes back and runs while the device sleeps.
@inline(__always)
func monotonicMs() -> Int64 { Int64(clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW) / 1_000_000) }

/// What a client signs for one connection: totals since the connection started, never reset.
public struct Receipt: Equatable, Sendable {
    public var session: String
    public var node: String
    public var connection: String
    public var nonce: String
    /// From 1, increasing.
    public var sequence: Int64
    public var connectedMs: Int64
    public var mediaBytes: Int64

    public init(session: String, node: String, connection: String, nonce: String, sequence: Int64, connectedMs: Int64, mediaBytes: Int64) {
        self.session = session
        self.node = node
        self.connection = connection
        self.nonce = nonce
        self.sequence = sequence
        self.connectedMs = connectedMs
        self.mediaBytes = mediaBytes
    }

    /// `bmr1.` B64URL(canonical JSON): these keys in this order, compact, plain integers.
    public func signingInput() throws -> String {
        let counts = [sequence, connectedMs, mediaBytes]
        guard Pattern.id(session), Pattern.nodeId(node), ReceiptRules.isConnectionId(connection),
              Pattern.charset(nonce, min: 16, max: 64, extra: [0x5f, 0x2d]), sequence >= 1,
              counts.allSatisfy({ $0 >= 0 && $0 <= ReceiptRules.maxInteger }) else {
            throw BeamMediaError.invalidResponse("receipt")
        }
        // Every string is within JSON's unescaped characters (checked above).
        let payload = "{\"session\":\"\(session)\",\"node\":\"\(node)\",\"connection\":\"\(connection)\",\"nonce\":\"\(nonce)\","
            + "\"sequence\":\(sequence),\"connected_ms\":\(connectedMs),\"media_bytes\":\(mediaBytes)}"
        return ReceiptRules.prefix + MediaEncoding.b64url(Data(payload.utf8))
    }
}

/// The grant of a join response, usable with this client's key.
public struct ReceiptGrant: Equatable, Sendable {
    public let value: String
    public let session: String
    /// The nonce of the token it was minted for: the only one it may be presented with.
    public let nonce: String
    public let intervalMs: Int64
}

/// The receipt key of one call, stage or player: in memory only, kept across its re-joins.
public final class ReceiptKey: @unchecked Sendable {
    private let key: Curve25519.Signing.PrivateKey
    public let publicKey: String
    private let lock = NSLock()
    private var counts = (accepted: 0, failed: 0)

    public init() {
        key = Curve25519.Signing.PrivateKey()
        publicKey = MediaEncoding.b64url(key.publicKey.rawRepresentation)
    }

    public func sign(_ receipt: Receipt) throws -> String {
        let input = try receipt.signingInput()
        return input + "." + MediaEncoding.b64url(try key.signature(for: Data(input.utf8)))
    }

    /// The grant of a join response made with this key; nil when it offers none, or one that is not
    /// for this client (the node checks its signature).
    public func grant(of join: JoinResponse) -> ReceiptGrant? {
        struct Claims: Decodable { let session: String; let nonce: String; let key: String }
        guard let offered = join.receipts, offered.grant.utf8.count <= ReceiptRules.grantMaxLength,
              offered.grant.hasPrefix(ReceiptRules.grantPrefix) else { return nil }
        let parts = offered.grant.split(separator: ".", omittingEmptySubsequences: false)
        guard parts.count == 3, let payload = MediaEncoding.decodeB64url(String(parts[1])),
              let claims = try? JSONDecoder().decode(Claims.self, from: payload),
              claims.key == publicKey, claims.session == join.sessionId else { return nil }
        return ReceiptGrant(value: offered.grant, session: claims.session, nonce: claims.nonce,
                            intervalMs: max(ReceiptRules.minIntervalMs, offered.intervalMs))
    }

    /// Receipts the nodes took, and those that failed (tests and diagnostics).
    var counters: (accepted: Int, failed: Int) { lock.locked { counts } }
    func count(accepted: Bool) {
        lock.locked { if accepted { counts.accepted += 1 } else { counts.failed += 1 } }
    }
}

extension ReceiptGrant {
    /// The grant to present with `token`: only with the token it names (a renewed one needs a new join).
    public func presented(with token: String) -> ReceiptGrant? {
        (try? MediaToken.parseUnverified(token))?.nonce == nonce ? self : nil
    }
}

/// Directories from before S68, which refuse `receipt_key`: not sent to them again by this process (8.1).
final class ReceiptKeyRefusals: @unchecked Sendable {
    static let shared = ReceiptKeyRefusals()
    private let lock = NSLock()
    private var refused: Set<String> = []
    func contains(_ directory: String) -> Bool { lock.locked { refused.contains(directory) } }
    func add(_ directory: String) { lock.locked { _ = refused.insert(directory) } }
}

// MARK: What is counted

/// Adds up the time a connection was connected, on the monotonic clock: holes are left out, but for time
/// in which media arrived, which is connected whatever the state says (11.7).
public final class ConnectedClock: @unchecked Sendable {
    private let lock = NSLock()
    private var total: Int64 = 0
    private var since: Int64?
    private var first: Int64?
    private var mark: (at: Int64, total: Int64)?

    public init() {}

    public func set(_ connected: Bool) { set(connected, now: monotonicMs()) }

    func set(_ connected: Bool, now: Int64) {
        lock.locked {
            if connected == (since != nil) { return }
            if connected, first == nil { first = now }
            if let since { total += max(0, now - since) }
            since = connected ? now : nil
        }
    }

    /// Whether the connection was ever connected.
    var started: Bool { lock.locked { first != nil } }

    /// A reading of the statistics; `arrived`: media came since the last one, so that time was connected.
    func sample(arrived: Bool, now: Int64) {
        lock.locked {
            guard let first else { return }
            let from = mark ?? (at: first, total: 0)
            if arrived { total += max(0, now - from.at - (sum(now) - from.total)) }
            mark = (at: now, total: sum(now))
        }
    }

    private func sum(_ now: Int64) -> Int64 { total + (since.map { max(0, now - $0) } ?? 0) }

    func totalMs(now: Int64) -> Int64 { lock.locked { sum(now) } }
}

/// One reading of a stream's RTP statistics.
public struct RtcStreamReading: Equatable, Sendable {
    public var id: String
    public var bytes: Int64
    public var headerBytes: Int64
    public var retransmittedBytes: Int64
    public var fecBytes: Int64

    public init(id: String, bytes: Int64, headerBytes: Int64 = 0, retransmittedBytes: Int64 = 0, fecBytes: Int64 = 0) {
        self.id = id
        self.bytes = bytes
        self.headerBytes = headerBytes
        self.retransmittedBytes = retransmittedBytes
        self.fecBytes = fecBytes
    }

    /// Payload and headers, without retransmissions and FEC (11.7).
    public var mediaBytes: Int64 { max(0, bytes + headerBytes - retransmittedBytes - fecBytes) }
}

/// A client's running total for one connection: a stream that leaves the statistics keeps its part, one
/// whose counter restarts adds its new value, and the total never goes down.
public struct RtcClientMediaTotal: Sendable {
    private var streams: [String: (bytes: Int64, media: Int64)] = [:]
    public private(set) var total: Int64 = 0

    public init() {}

    @discardableResult
    public mutating func update(_ readings: [RtcStreamReading]) -> Int64 {
        for reading in readings {
            let media = reading.mediaBytes
            if let last = streams[reading.id], reading.bytes >= last.bytes {
                total += max(0, media - last.media)
            } else {
                total += media
            }
            streams[reading.id] = (reading.bytes, media)
        }
        return total
    }
}

/// Connected time of one HLS player on one node (11.5), from its own requests: a request in flight is
/// connected time, a pause of at most three target durations too, a longer one ended the connection at
/// its last answer plus one target duration.
struct HLSConnectionClock {
    private var ended: Int64 = 0
    private var start: Int64?
    private var lastEnd: Int64 = 0
    private var active = 0
    var targetMs = ReceiptRules.unknownTargetMs

    /// A request starts; true when it opens a connection.
    mutating func begin(_ now: Int64) -> Bool {
        let opens = start == nil || (active == 0 && now > lastEnd + ReceiptRules.pauseTargets * targetMs)
        if opens {
            ended = totalMs(now)
            start = now
            lastEnd = now
        }
        active += 1
        return opens
    }

    /// A request ends: answered or failed.
    mutating func end(_ now: Int64) {
        active = max(0, active - 1)
        lastEnd = max(lastEnd, now)
    }

    /// Whether the connection may still be going on.
    func open(_ now: Int64) -> Bool {
        start != nil && (active > 0 || now <= lastEnd + ReceiptRules.pauseTargets * targetMs)
    }

    /// The time of every connection so far. Never goes down.
    func totalMs(_ now: Int64) -> Int64 {
        guard let start else { return ended }
        let until = active > 0 ? now : min(now, lastEnd + targetMs)
        return ended + max(0, until - start)
    }
}

// MARK: WebRTC connections

/// The receipts of one WebRTC connection whose node bound the grant. Totals run from its start, through
/// ICE restarts, renegotiations and a suspended app; a new connection has new ones.
public final class RtcReceipts: @unchecked Sendable {
    /// How often the statistics are read: a stream that leaves them keeps its last reading, at most this old.
    static let sampleMs: Int64 = 5_000
    /// Longest the last receipt holds a close back.
    static let finalWaitMs: UInt64 = 300

    private let key: ReceiptKey
    private let grant: ReceiptGrant
    private let node: String
    /// The connection these receipts are for: `connection_closed.connection_id` names it (8.4).
    public let connection: String
    /// Whether the connection receives media (a publisher's holes are ICE's alone, 11.5).
    private let inbound: Bool
    private let clock: ConnectedClock
    private let stats: @Sendable () async -> [RtcStreamReading]
    private let send: @Sendable (String) async throws -> Void
    private let now: @Sendable () -> Int64
    private let lock = NSLock()
    private var media = RtcClientMediaTotal()
    private var sequence: Int64 = 0
    private var lastSent: Int64
    private var busy = false
    private var stopped = false
    private var task: Task<Void, Never>?

    /// `send` delivers a receipt and throws the node's refusal.
    public convenience init(key: ReceiptKey, grant: ReceiptGrant, node: String, connection: String, inbound: Bool, clock: ConnectedClock,
                            stats: @escaping @Sendable () async -> [RtcStreamReading],
                            send: @escaping @Sendable (String) async throws -> Void) {
        self.init(key: key, grant: grant, node: node, connection: connection, inbound: inbound, clock: clock, stats: stats, send: send,
                  now: { monotonicMs() })
    }

    init(key: ReceiptKey, grant: ReceiptGrant, node: String, connection: String, inbound: Bool, clock: ConnectedClock,
         stats: @escaping @Sendable () async -> [RtcStreamReading], send: @escaping @Sendable (String) async throws -> Void,
         now: @escaping @Sendable () -> Int64) {
        self.key = key
        self.grant = grant
        self.node = node
        self.connection = connection
        self.inbound = inbound
        self.clock = clock
        self.stats = stats
        self.send = send
        self.now = now
        lastSent = now()
    }

    public func start() {
        task = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(nanoseconds: UInt64(Self.sampleMs) * 1_000_000)
                guard let self, !Task.isCancelled else { return }
                await self.poll()
            }
        }
    }

    /// Reads the statistics and signs when the interval has passed (`force`: when 5 s have). A turn that
    /// is late signs the whole totals.
    public func poll(force: Bool = false) async {
        let mine = lock.locked { () -> Bool in
            if busy || stopped { return false }
            busy = true
            return true
        }
        guard mine else { return }
        defer { lock.locked { busy = false } }
        let readings = await stats()
        let at = now()
        // The interval less half a sample: a turn does not wait for one more because its timer was early.
        let interval = force ? ReceiptRules.minIntervalMs : max(ReceiptRules.minIntervalMs, grant.intervalMs - Self.sampleMs / 2)
        let receipt = lock.locked { () -> Receipt? in
            let before = media.total
            media.update(readings)
            clock.sample(arrived: inbound && media.total > before, now: at)
            // Nothing to sign before the connection was connected once: the node may not know it yet.
            guard !stopped, clock.started, at - lastSent >= interval else { return nil }
            sequence += 1
            lastSent = at
            return Receipt(session: grant.session, node: node, connection: connection, nonce: grant.nonce, sequence: sequence,
                           connectedMs: clock.totalMs(now: at), mediaBytes: media.total)
        }
        guard let receipt else { return }
        do {
            try await send(try key.sign(receipt))
            key.count(accepted: true)
        } catch {
            key.count(accepted: false)
            // The connection ended, or it is not receipt-bound: nothing more to sign for. Anything else, a node that
            // does not know the connection yet included, is tried again at the next interval.
            if let code = Self.code(of: error), ["receipt_unbound", "resource_gone"].contains(code) { stop() }
        }
    }

    /// Signs the last totals before the client closes the connection, for a moment at most.
    public func finish() async {
        if lock.locked({ stopped }) { return }
        await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
            let once = Once()
            Task {
                await self.poll(force: true)
                if once.claim() { continuation.resume() }
            }
            Task {
                try? await Task.sleep(nanoseconds: Self.finalWaitMs * 1_000_000)
                if once.claim() { continuation.resume() }
            }
        }
    }

    public func stop() {
        lock.locked { stopped = true }
        task?.cancel()
    }

    static func code(of error: Error) -> String? {
        if let error = error as? BeamMediaError { return error.mediaCode }
        return (error as? EventCommandError)?.code
    }
}

/// What a `connection_closed` is about (8.4): the event channel's own connection (no id, or its own), one of
/// this session's publications, which is opened again alone, or a connection replaced since.
public enum ClosedConnection: Equatable, Sendable {
    case eventConnection
    case publication(Int)
    case unknown

    public init(id: String?, eventConnection: String?, publications: [String?]) {
        if id == nil || id == eventConnection {
            self = .eventConnection
        } else if let index = publications.firstIndex(of: id) {
            self = .publication(index)
        } else {
            // Holding no receipts for the event connection, its id is not known here: it may be this one.
            self = eventConnection == nil ? .eventConnection : .unknown
        }
    }
}

// MARK: HLS players

/// The receipts of an HLS player: one per player, kept across its items, edges and re-joins. Requests are
/// measured, never held.
final class HLSReceipts: @unchecked Sendable {
    /// POSTs a body to a URL: status and answer.
    typealias Post = @Sendable (URL, Data) async throws -> (status: Int, body: Data)

    /// One request of the player, measured.
    struct Meter {
        fileprivate let owner: HLSReceipts
        fileprivate let node: Node?
        fileprivate let epoch: Epoch?
        fileprivate let master: Bool

        func received(_ bytes: Int) { if let node { owner.lock.locked { node.bytes += Int64(bytes) } } }
        func end() { if let node { owner.lock.locked { node.clock.end(owner.now()) } } }
        /// The multivariant playlist was answered: its credential is this grant's player from now on.
        func opened() { if master { owner.opened(epoch, node) } }
    }

    /// What this player counted on one node, and the connection it signs for there.
    fileprivate final class Node {
        let url: URL
        var clock = HLSConnectionClock()
        var bytes: Int64 = 0
        /// Where the connection being signed for starts in the totals.
        var base = (connected: Int64(0), bytes: Int64(0))
        /// The player opened a connection itself (its first request, a pause, a refusal): where in the totals.
        var opening: (connected: Int64, bytes: Int64)?
        var connection: (id: String, node: String, sequence: Int64)?
        /// The node must be asked which connection is current before signing.
        var ask = true
        var asked = false
        var lastSent = Int64.min / 2
        var lastSigned: Int64 = -1
        var answered = false
        var unsupported = false
        /// Failures in a row, and when the next attempt is due after them.
        var failures = 0
        var notBefore = Int64.min / 2
        var busy = false
        init(url: URL) { self.url = url }

        /// Asks again, whatever the node answered before: at its next playlist or tick.
        func askAgain() {
            if unsupported { asked = false }
            unsupported = false
            forgive()
        }

        func forgive() {
            failures = 0
            notBefore = Int64.min / 2
        }
    }

    /// The nodes of one grant: another token is another player to the nodes.
    fileprivate final class Epoch {
        var grant: ReceiptGrant
        var nodes: [String: Node] = [:]
        init(grant: ReceiptGrant) { self.grant = grant }
    }

    private struct Answer: Decodable {
        let node_id: String
        let connection_id: String
        let sequence: Int64
    }

    private let key: ReceiptKey
    private let post: Post
    fileprivate let now: @Sendable () -> Int64
    fileprivate let lock = NSLock()
    private var grant: ReceiptGrant?
    private var epoch: Epoch?
    private var task: Task<Void, Never>?
    private var stopped = false

    init(key: ReceiptKey, post: @escaping Post, now: @escaping @Sendable () -> Int64 = { monotonicMs() }) {
        self.key = key
        self.post = post
        self.now = now
    }

    /// The grant of the latest join; nil when the directory offers none.
    func setGrant(_ grant: ReceiptGrant?) { lock.locked { self.grant = grant } }

    /// The grant to append to a multivariant request made with `token`; nil: the request carries none.
    func grant(for token: String) -> ReceiptGrant? {
        lock.locked { stopped ? nil : grant }?.presented(with: token)
    }

    /// Measures one request to a node.
    func request(_ url: URL) -> Meter {
        lock.locked { meter(url, epoch: epoch, master: false) }
    }

    /// Measures a multivariant request, which decides whose player the next requests are.
    func masterRequest(_ url: URL, grant: ReceiptGrant?) -> Meter {
        lock.locked {
            var next: Epoch?
            if let grant { next = epoch?.grant.nonce == grant.nonce ? epoch : Epoch(grant: grant) }
            return meter(url, epoch: next, master: true)
        }
    }

    private func meter(_ url: URL, epoch: Epoch?, master: Bool) -> Meter {
        guard !stopped, let epoch, let node = node(epoch, url) else { return Meter(owner: self, node: nil, epoch: epoch, master: master) }
        let at = now()
        let before = (connected: node.clock.totalMs(at), bytes: node.bytes)
        if node.clock.begin(at) {
            node.opening = before
            node.ask = true
        }
        return Meter(owner: self, node: node, epoch: epoch, master: master)
    }

    fileprivate func opened(_ epoch: Epoch?, _ node: Node?) {
        let interval = lock.locked { () -> Int64? in
            if stopped { return nil }
            self.epoch = epoch
            // The node may have been upgraded, or have got its receipt keys, since it took none.
            node?.askAgain()
            if let grant, let epoch, grant.nonce == epoch.grant.nonce { epoch.grant = grant }
            guard let epoch, task == nil else { return nil }
            return epoch.grant.intervalMs
        }
        guard let interval else { return }
        let task = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(nanoseconds: UInt64(interval) * 1_000_000)
                guard let self, !Task.isCancelled else { return }
                await self.flush()
            }
        }
        lock.locked { self.task = task }
    }

    /// A media playlist was answered: its target duration, and the first time the node can be asked for
    /// the connection.
    func playlist(_ url: URL, targetDuration: Double?) {
        let first = lock.locked { () -> (Epoch, Node)? in
            guard !stopped, let epoch, let node = node(epoch, url) else { return nil }
            if let targetDuration { node.clock.targetMs = Int64(targetDuration * 1000) }
            if node.asked { return nil }
            node.asked = true
            return (epoch, node)
        }
        if let (epoch, node) = first { Task { await self.turn(epoch, node, sign: false) } }
    }

    /// The node refused a media playlist for its receipts (`403`): that connection ended, the next request
    /// opens one.
    func refused(_ url: URL) {
        lock.locked {
            guard let epoch, let node = node(epoch, url) else { return }
            node.opening = (connected: node.clock.totalMs(now()), bytes: node.bytes)
            node.ask = true
            // A node that refuses for receipts takes them.
            node.askAgain()
        }
    }

    /// Signs now for every node, at most one receipt per 5 s each.
    func flush() async {
        let turns = lock.locked { () -> [(Epoch, Node)] in
            guard let epoch else { return [] }
            return epoch.nodes.values.map { (epoch, $0) }
        }
        await withTaskGroup(of: Void.self) { group in
            for (epoch, node) in turns { group.addTask { await self.turn(epoch, node, sign: true) } }
        }
    }

    /// Stops; the last receipts go out on their own.
    func stop() {
        let task = lock.locked { () -> Task<Void, Never>? in
            if stopped { return nil }
            stopped = true
            return self.task
        }
        task?.cancel()
        Task { await self.flush() }
    }

    /// The receipt URL of a node's requests: `/v1/hls/<session>/receipt` on their origin.
    private func node(_ epoch: Epoch, _ url: URL) -> Node? {
        guard let range = url.path.range(of: "/v1/hls/"),
              let end = url.path[range.upperBound...].firstIndex(of: "/"),
              var components = URLComponents(url: url, resolvingAgainstBaseURL: true) else { return nil }
        let path = url.path[..<end] + "/receipt"
        components.path = String(path)
        components.query = nil
        guard let target = components.url else { return nil }
        let origin = "\(components.scheme ?? "")://\(components.host ?? ""):\(components.port ?? -1)"
        if let node = epoch.nodes[origin] { return node }
        let node = Node(url: target)
        epoch.nodes[origin] = node
        return node
    }

    /// One turn for one node: asks for the connection when it has to, then signs (`sign`) what changed.
    private func turn(_ epoch: Epoch, _ node: Node, sign: Bool) async {
        let ask = lock.locked { () -> Bool? in
            let at = now()
            if node.busy || node.unsupported || at < node.notBefore { return nil }
            if sign, node.clock.totalMs(at) + node.bytes == node.lastSigned, !node.clock.open(at) { return nil }
            node.busy = true
            return node.ask || node.connection == nil
        }
        guard let ask else { return }
        defer { lock.locked { node.busy = false } }
        do {
            if ask { adopt(node, try await exchange(epoch, node, receipt: nil)) }
            guard sign, let (receipt, signed) = next(epoch, node) else { return }
            _ = try await exchange(epoch, node, receipt: try key.sign(receipt))
            lock.locked { node.lastSigned = signed }
            key.count(accepted: true)
        } catch {
            key.count(accepted: false)
            failed(epoch, node, error)
        }
    }

    /// The next receipt of a node's connection, with the totals it covers; nil when it is not time.
    private func next(_ epoch: Epoch, _ node: Node) -> (Receipt, Int64)? {
        lock.locked {
            let at = now()
            // `ask`: a request opened another connection meanwhile, signed for at the next turn.
            guard var connection = node.connection, !node.ask, at - node.lastSent >= ReceiptRules.minIntervalMs else { return nil }
            connection.sequence += 1
            node.connection = connection
            node.lastSent = at
            let connected = node.clock.totalMs(at)
            return (Receipt(session: epoch.grant.session, node: connection.node, connection: connection.id, nonce: epoch.grant.nonce,
                            sequence: connection.sequence, connectedMs: max(0, connected - node.base.connected),
                            mediaBytes: max(0, node.bytes - node.base.bytes)), connected + node.bytes)
        }
    }

    private func exchange(_ epoch: Epoch, _ node: Node, receipt: String?) async throws -> Answer {
        let grant = lock.locked { epoch.grant.value }
        let body = "{\"grant\":\"\(grant)\",\"receipt\":\(receipt.map { "\"\($0)\"" } ?? "null")}"
        let (status, data) = try await post(node.url, Data(body.utf8))
        guard status == 200 else { throw BeamMediaError.from(status: status, data: data) }
        guard let answer = try? JSONDecoder().decode(Answer.self, from: data), ReceiptRules.isConnectionId(answer.connection_id) else {
            throw BeamMediaError.invalidResponse("receipt answer")
        }
        lock.locked {
            node.answered = true
            node.forgive()
        }
        return answer
    }

    private func adopt(_ node: Node, _ answer: Answer) {
        lock.locked {
            if var connection = node.connection, connection.id == answer.connection_id {
                connection.sequence = max(connection.sequence, answer.sequence)
                node.connection = connection
            } else {
                node.connection = (id: answer.connection_id, node: answer.node_id, sequence: answer.sequence)
                // Opened by a request of this player: its totals start there. Replaced by the node (a late
                // bind): they go on.
                if let opening = node.opening { node.base = opening }
            }
            node.opening = nil
            node.ask = false
        }
    }

    private func failed(_ epoch: Epoch, _ node: Node, _ error: Error) {
        let code = RtcReceipts.code(of: error) ?? ""
        lock.locked {
            if ["receipt_connection", "receipt_unbound", "receipt_invalid"].contains(code) {
                node.answered = true
                node.ask = true
            }
            // A node from before S68 takes no receipts: nothing else says so for good.
            if case let BeamMediaError.service(code, status, _, _) = error, !node.answered,
               (code == "not_found" && status == 404) || (code == "invalid_request" && status == 400) {
                node.unsupported = true
                return
            }
            // Asks again at the next tick, then less and less often.
            node.failures += 1
            if node.failures == 1 { return }
            let interval = epoch.grant.intervalMs
            node.notBefore = now() + min(Self.maxBackoffMs, interval << min(6, Int64(node.failures - 1))) - interval / 2
        }
    }

    /// Longest between two attempts on a node whose receipt requests keep failing.
    private static let maxBackoffMs: Int64 = 60_000
}
