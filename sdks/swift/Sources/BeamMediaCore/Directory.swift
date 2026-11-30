import Foundation

/// The stateless edge directory (section 8): `POST {directory}/v1/media/join` with the media
/// token, ranked endpoints back. `topology_pending` and `rate_limited` are retried here with the
/// server's `retry_after_ms`; every other error is returned to the caller.
public final class MediaDirectory: @unchecked Sendable {
    public let baseURL: URL
    private let session: URLSession
    /// `topology_pending`, `no_capacity` and `rate_limited` are retried for this long before surfacing.
    public var joinTimeout: TimeInterval = 30
    /// The receipt key joins carry (S68); nil: the client joins without one.
    public var receiptKey: ReceiptKey?

    /// `baseURL` is `BEAM_MEDIA_DIRECTORY_URL` (configuration, no default domain in the SDK).
    public init(baseURL: URL, session: URLSession = .shared) {
        self.baseURL = baseURL
        self.session = session
    }

    /// How long before join attempt `attempt + 1` after a wait code: from 500 ms doubling to 10 s, never
    /// below the directory's `retry_after_ms`, plus up to 20 % jitter (so `topology_pending`, whose
    /// `retry_after_ms` is short, does not spend the per-token join budget into `rate_limited`).
    public static func joinRetryDelayMs(attempt: Int, retryAfterMs: Int?) -> Int {
        let backoff = min(10_000, 500 << min(max(0, attempt), 5))
        let base = max(backoff, max(0, retryAfterMs ?? 0))
        return base + Int(Double(base) * 0.2 * Double.random(in: 0...1))
    }

    /// `timeout` overrides `joinTimeout` for this join (0: one try).
    public func join(token: String, transport: MediaTransport = .auto, rttHints: [RTTHint] = [],
                     excludeNodeIds: [String] = [], excludeEpoch: Int? = nil, timeout: TimeInterval? = nil) async throws -> JoinResponse {
        var request = JoinRequest(transport: transport, rttHints: rttHints, excludeNodeIds: excludeNodeIds, excludeEpoch: excludeEpoch)
        let deadline = Date().addingTimeInterval(timeout ?? joinTimeout)
        let budgetKey = "\(baseURL.absoluteString) \(token)"
        let directory = baseURL.absoluteString
        if let receiptKey, !ReceiptKeyRefusals.shared.contains(directory) { request.receiptKey = receiptKey.publicKey }
        var attempt = 0
        while true {
            let budgetWait = JoinBudget.shared.waitMs(budgetKey)
            if budgetWait > 0 {
                guard Date().addingTimeInterval(Double(budgetWait) / 1000) < deadline else {
                    throw BeamMediaError.service(code: "rate_limited", status: 429,
                                                 detail: "too many directory joins with this token in the last minute",
                                                 retryAfterMs: budgetWait)
                }
                try await Task.sleep(nanoseconds: UInt64(budgetWait + Int.random(in: 0...500)) * 1_000_000)
                continue
            }
            JoinBudget.shared.spend(budgetKey)
            var http = URLRequest(url: baseURL.appendingPathComponent("v1/media/join"))
            http.httpMethod = "POST"
            http.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
            http.setValue("application/json", forHTTPHeaderField: "Content-Type")
            http.httpBody = try JSONEncoder().encode(request)
            let (data, response) = try await session.data(for: http)
            let status = (response as? HTTPURLResponse)?.statusCode ?? 0
            if status == 200 {
                do {
                    let decoded = try JSONDecoder().decode(JoinResponse.self, from: data)
                    guard decoded.schemaVersion == "media-join/v1" else { throw BeamMediaError.invalidResponse("join schema_version") }
                    return decoded
                } catch let error as BeamMediaError {
                    throw error
                } catch {
                    throw BeamMediaError.invalidResponse("join response: \(error)")
                }
            }
            if request.receiptKey != nil, let body = MediaErrorBody.decode(data), body.error == "unknown_field", body.field == "receipt_key" {
                // A directory from before S68: again at once without the key, and never with it (8.1).
                ReceiptKeyRefusals.shared.add(directory)
                request.receiptKey = nil
                continue
            }
            let error = BeamMediaError.from(status: status, data: data)
            if case let .service(code, _, _, retryAfter) = error, ["topology_pending", "no_capacity", "rate_limited"].contains(code) {
                let headerDelay = (response as? HTTPURLResponse)?.value(forHTTPHeaderField: "Retry-After").flatMap(Int.init).map { $0 * 1000 }
                let delay = Self.joinRetryDelayMs(attempt: attempt, retryAfterMs: retryAfter ?? headerDelay)
                attempt += 1
                if Date().addingTimeInterval(Double(delay) / 1000) < deadline {
                    try await Task.sleep(nanoseconds: UInt64(delay) * 1_000_000)
                    continue
                }
            }
            throw error
        }
    }
}

/// Client-side join budget per directory and token, shared by every player and session of the
/// process: the directory refuses more than `BEAM_MEDIA_DIRECTORY_RATE_TOKEN` (30 by default) joins per
/// token nonce per minute (section 8.1), so several players on one token stay below it together.
final class JoinBudget: @unchecked Sendable {
    static let shared = JoinBudget()
    static let budget = 20
    static let window: TimeInterval = 60
    private let lock = NSLock()
    private var sent: [String: [Date]] = [:]

    /// Milliseconds until a join to `key` fits the budget (0: now).
    func waitMs(_ key: String, now: Date = Date()) -> Int {
        lock.lock(); defer { lock.unlock() }
        let recent = (sent[key] ?? []).filter { now.timeIntervalSince($0) < Self.window }
        sent[key] = recent.isEmpty ? nil : recent
        guard recent.count >= Self.budget, let oldest = recent.first else { return 0 }
        return max(1, Int((Self.window - now.timeIntervalSince(oldest)) * 1000))
    }

    func spend(_ key: String, now: Date = Date()) {
        lock.lock(); defer { lock.unlock() }
        if sent.count > 256 {
            sent = sent.filter { _, dates in dates.last.map { now.timeIntervalSince($0) < Self.window } ?? false }
        }
        sent[key, default: []].append(now)
    }
}

/// Sends a QoE beacon every `beacon.interval_ms` (section 9.7; at most one per 5 s per token).
public final class BeaconReporter: @unchecked Sendable {
    public typealias Sample = @Sendable (_ periodStartMs: Int64, _ periodEndMs: Int64) async -> QoEBeacon?
    private let url: URL
    private let interval: Int
    private let session: URLSession
    private var token: String
    private var task: Task<Void, Never>?
    private let lock = NSLock()

    public init(beacon: JoinResponse.Beacon, token: String, session: URLSession = .shared) {
        url = beacon.url
        interval = max(beacon.intervalMs, 5_000)
        self.token = token
        self.session = session
    }

    public func updateToken(_ token: String) {
        lock.lock()
        self.token = token
        lock.unlock()
    }

    public func start(sample: @escaping Sample) {
        stop()
        task = Task { [weak self] in
            var start = Int64(Date().timeIntervalSince1970 * 1000)
            while !Task.isCancelled {
                guard let interval = self?.interval else { return }
                try? await Task.sleep(nanoseconds: UInt64(interval) * 1_000_000)
                if Task.isCancelled { return }
                let end = Int64(Date().timeIntervalSince1970 * 1000)
                if let beacon = await sample(start, end) { await self?.send(beacon) }
                start = end
            }
        }
    }

    public func stop() {
        task?.cancel()
        task = nil
    }

    /// Sends one beacon now (also used for the final beacon when playback stops).
    public func send(_ beacon: QoEBeacon) async {
        let token = lock.locked { self.token }
        var request = URLRequest(url: url)
        request.httpMethod = "POST"
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.httpBody = try? JSONEncoder().encode(beacon)
        _ = try? await session.data(for: request)
    }
}
