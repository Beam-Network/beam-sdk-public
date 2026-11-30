import Foundation

/// beam-media-keys/v1 (docs/media-delivery.md section 7.6): the key document every non-local key
/// source returns (customer backend, Web Agent gateway, Core).
public struct MediaKeyDocument: Equatable, Sendable {
    public static let schemaVersion = "beam-media-keys/v1"

    public struct EpochKey: Equatable, Sendable {
        public let epoch: UInt64
        /// 16 bytes.
        public let baseKey: Data
    }

    public let sessionId: String
    public let senderIndex: UInt16
    public let senderSlot: UInt16
    public let currentEpoch: UInt64
    public let keys: [EpochKey]
    public let refreshAfterMs: Int

    public init(sessionId: String, senderIndex: UInt16, senderSlot: UInt16, currentEpoch: UInt64, keys: [EpochKey], refreshAfterMs: Int) {
        self.sessionId = sessionId
        self.senderIndex = senderIndex
        self.senderSlot = senderSlot
        self.currentEpoch = currentEpoch
        self.keys = keys
        self.refreshAfterMs = refreshAfterMs
    }

    public var currentKey: EpochKey? { keys.first { $0.epoch == currentEpoch } }

    /// Decodes and validates a document strictly (unknown fields refused, every rule of 7.6).
    public static func decode(_ data: Data) throws -> MediaKeyDocument {
        let value: JSONValue
        do { value = try StrictJSON.parse(data) } catch { throw BeamMediaError.invalidKeyDocument("not JSON") }
        let object = try StrictObject(value, allowed: ["schema_version", "session_id", "cipher_suite", "sender_index", "sender_slot",
                                                       "current_epoch", "keys", "refresh_after_ms"], what: "key document")
        guard try object.string("schema_version") == schemaVersion else { throw BeamMediaError.invalidKeyDocument("schema_version") }
        let sessionId = try object.string("session_id")
        guard Pattern.id(sessionId) else { throw BeamMediaError.invalidKeyDocument("session_id") }
        guard try object.integer("cipher_suite") == 4 else { throw BeamMediaError.invalidKeyDocument("cipher_suite") }
        let senderIndex = try object.integer("sender_index", 0...65_535)
        let senderSlot = try object.integer("sender_slot", 0...65_535)
        let currentEpoch = try object.integer("current_epoch", 0...Int64.max)
        let refresh = try object.integer("refresh_after_ms", 1_000...3_600_000)
        let items = try object.array("keys")
        guard (1...4).contains(items.count) else { throw BeamMediaError.invalidKeyDocument("keys") }
        var keys: [EpochKey] = []
        for item in items {
            let key = try StrictObject(item, allowed: ["epoch", "base_key"], what: "key document key")
            let epoch = try key.integer("epoch", 0...Int64.max)
            let hex = try key.string("base_key")
            guard MediaEncoding.isLowerHex(hex, length: 32), let raw = MediaEncoding.fromHex(hex) else {
                throw BeamMediaError.invalidKeyDocument("base_key")
            }
            keys.append(EpochKey(epoch: UInt64(epoch), baseKey: raw))
        }
        guard keys.contains(where: { $0.epoch == UInt64(currentEpoch) }) else { throw BeamMediaError.invalidKeyDocument("keys include current_epoch") }
        return MediaKeyDocument(sessionId: sessionId, senderIndex: UInt16(senderIndex), senderSlot: UInt16(senderSlot),
                                currentEpoch: UInt64(currentEpoch), keys: keys, refreshAfterMs: Int(refresh))
    }
}

/// Strict object access over JSONValue: unknown members refused, required members present.
struct StrictObject {
    let value: JSONValue
    let what: String

    init(_ value: JSONValue, allowed: Set<String>, what: String) throws {
        guard let members = value.members else { throw BeamMediaError.invalidKeyDocument("\(what) is not an object") }
        var seen = Set<String>()
        for (key, _) in members {
            guard allowed.contains(key), seen.insert(key).inserted else { throw BeamMediaError.invalidKeyDocument("\(what): \(key)") }
        }
        self.value = value
        self.what = what
    }

    func string(_ key: String) throws -> String {
        guard let text = value[key]?.stringValue else { throw BeamMediaError.invalidKeyDocument("\(what): \(key)") }
        return text
    }

    func integer(_ key: String, _ range: ClosedRange<Int64> = 0...9_007_199_254_740_991) throws -> Int64 {
        guard let number = value[key]?.integer, range.contains(number) else { throw BeamMediaError.invalidKeyDocument("\(what): \(key)") }
        return number
    }

    func array(_ key: String) throws -> [JSONValue] {
        guard let items = value[key]?.arrayValue else { throw BeamMediaError.invalidKeyDocument("\(what): \(key)") }
        return items
    }
}

/// Where an e2ee session's SFrame keys come from (section 7.6). A session has exactly one key
/// provider for all its senders and receivers; the topology's `protection.key_provider` names it.
public protocol MediaKeyProvider: AnyObject, Sendable {
    /// Returns the current document. `knownEpoch` is the newest epoch the SDK holds (nil at first).
    func fetchKeys(sessionId: String, token: String, knownEpoch: UInt64?) async throws -> MediaKeyDocument
}

/// `key_provider: "customer"`: the customer backend. The SDK POSTs the app's key URL with the media
/// token as Bearer and `{"session_id", "known_epoch"}`, and gets a beam-media-keys/v1 document.
public final class CustomerBackendKeyProvider: MediaKeyProvider, @unchecked Sendable {
    public let url: URL
    private let session: URLSession
    private let extraHeaders: [String: String]

    public init(url: URL, headers: [String: String] = [:], session: URLSession = .shared) {
        self.url = url
        self.session = session
        self.extraHeaders = headers
    }

    public func fetchKeys(sessionId: String, token: String, knownEpoch: UInt64?) async throws -> MediaKeyDocument {
        var request = URLRequest(url: url)
        request.httpMethod = "POST"
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        for (name, value) in extraHeaders { request.setValue(value, forHTTPHeaderField: name) }
        let epoch = knownEpoch.map(String.init) ?? "null"
        request.httpBody = Data("{\"session_id\":\(StrictJSON.quote(sessionId)),\"known_epoch\":\(epoch)}".utf8)
        let (data, response) = try await session.data(for: request)
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        guard (200..<300).contains(status) else { throw BeamMediaError.http(status: status, body: MediaErrorBody.decode(data)) }
        let document = try MediaKeyDocument.decode(data)
        guard document.sessionId == sessionId else { throw BeamMediaError.invalidKeyDocument("session_id differs") }
        return document
    }
}

/// `key_provider: "customer"` through an app callback that returns the document (for apps that
/// already have an authenticated channel to their backend).
public final class CallbackKeyProvider: MediaKeyProvider, @unchecked Sendable {
    public typealias Fetch = @Sendable (_ sessionId: String, _ token: String, _ knownEpoch: UInt64?) async throws -> MediaKeyDocument
    private let fetch: Fetch
    public init(_ fetch: @escaping Fetch) { self.fetch = fetch }
    public func fetchKeys(sessionId: String, token: String, knownEpoch: UInt64?) async throws -> MediaKeyDocument {
        try await fetch(sessionId, token, knownEpoch)
    }
}

/// `key_provider: "mls"` with a local MLS group the app runs (the browser SDK's
/// `MlsGroupKeySource`): base keys come from the MLS exporter (RFC 9605 section 5.2), the sender
/// index is the leaf index. This SDK ships no MLS library; an RFC 9420 implementation holding the
/// room group's epoch derives the same keys as the room's agents.
public protocol MlsGroupKeySource: AnyObject, Sendable {
    /// The raw MLS epoch, its exporter secret, the previous epoch if still live, the leaf index and
    /// the sender slot assigned to this client.
    func exporterSecrets() async throws -> (leafIndex: UInt16, senderSlot: UInt16, current: (epoch: UInt64, secret: Data), previous: (epoch: UInt64, secret: Data)?)
}

public final class MLSKeyProvider: MediaKeyProvider, @unchecked Sendable {
    private let group: MlsGroupKeySource
    private let epochOffset: UInt64
    private let refreshAfterMs: Int

    /// `epochOffset` is the group's offset: Beam's key epoch is `raw MLS epoch + 1 + epochOffset`
    /// (the channel authorization epoch), not the raw MLS epoch.
    public init(group: MlsGroupKeySource, epochOffset: UInt64, refreshAfterMs: Int = 30_000) {
        self.group = group
        self.epochOffset = epochOffset
        self.refreshAfterMs = refreshAfterMs
    }

    public func beamEpoch(rawEpoch: UInt64) -> UInt64 { rawEpoch &+ 1 &+ epochOffset }

    public func fetchKeys(sessionId: String, token: String, knownEpoch: UInt64?) async throws -> MediaKeyDocument {
        let state = try await group.exporterSecrets()
        var keys = [MediaKeyDocument.EpochKey(epoch: beamEpoch(rawEpoch: state.current.epoch),
                                              baseKey: SFrame.baseKeyFromMls(exporterSecret: state.current.secret))]
        if let previous = state.previous {
            keys.append(MediaKeyDocument.EpochKey(epoch: beamEpoch(rawEpoch: previous.epoch),
                                                  baseKey: SFrame.baseKeyFromMls(exporterSecret: previous.secret)))
        }
        return MediaKeyDocument(sessionId: sessionId, senderIndex: state.leafIndex, senderSlot: state.senderSlot,
                                currentEpoch: beamEpoch(rawEpoch: state.current.epoch), keys: keys, refreshAfterMs: refreshAfterMs)
    }
}

// MARK: Factories named as in the browser SDK

/// E2EE keys from the customer backend (`key_provider: "customer"`): POST `url` with the media
/// token as Bearer and `{"session_id", "known_epoch"}`.
public func customerKeyProvider(url: URL, headers: [String: String] = [:], session: URLSession = .shared) -> MediaKeyProvider {
    CustomerBackendKeyProvider(url: url, headers: headers, session: session)
}

/// E2EE keys from the customer backend through an app callback returning the document.
public func customerKeyProvider(fetchKeys: @escaping CallbackKeyProvider.Fetch) -> MediaKeyProvider {
    CallbackKeyProvider(fetchKeys)
}

/// E2EE keys from any `beam-media-keys/v1` source (a Web Agent gateway, a Studio link, an app
/// channel), for `key_provider: "mls"` sessions whose keys are handed over as documents.
public func gatewayKeyProvider(fetchKeys: @escaping CallbackKeyProvider.Fetch) -> MediaKeyProvider {
    CallbackKeyProvider(fetchKeys)
}

/// E2EE keys from a local MLS group (`key_provider: "mls"`).
public func mlsKeyProvider(group: MlsGroupKeySource, epochOffset: UInt64) -> MediaKeyProvider {
    MLSKeyProvider(group: group, epochOffset: epochOffset)
}

/// The keys of one e2ee session: epoch installation and rotation timings of section 7.5, the
/// sender pair of the first document kept for the life of the encryptors, refresh at
/// `refresh_after_ms` and after every `participant_left`.
///
/// It is the session's key context and owns its receive state (section 7.5 "Receiver lifetime",
/// S40): `receivers` holds one bounded receiver per codec, shared by every receive slot of every
/// connection of the session and kept across reconnects, so a frame received before a reconnect is
/// refused as a replay after it. A new session (a new key ring) starts fresh receivers.
public final class MediaKeyRing: @unchecked Sendable {
    public let sessionId: String
    /// The session's receivers: hand `receivers.receiver(for:)` to every receive slot.
    public let receivers: SFrameSessionReceivers
    private let provider: MediaKeyProvider
    private var token: String
    private let lock = NSLock()
    private var senderPair: (index: UInt16, slot: UInt16)?
    /// Epoch the senders use, and when the newest installed epoch becomes the sending one.
    private var sendingEpoch: (epoch: UInt64, key: Data)?
    private var pendingSend: (epoch: UInt64, key: Data, at: Date)?
    private var held: [UInt64: (key: Data, installedAt: Date)] = [:]
    /// Highest `current_epoch` installed; an older document (a late answer of an earlier refresh)
    /// is ignored, so the sender never switches back to an older epoch.
    private var latestEpoch: UInt64?
    private var attached: [WeakReceiver] = []
    private var refreshTask: Task<Void, Never>?
    private var closed = false
    /// Called after each refresh failure (the SDK keeps the keys it has and retries).
    public var onError: (@Sendable (Error) -> Void)?

    private struct WeakReceiver { weak var receiver: SFrameReceiver? }

    public init(sessionId: String, token: String, provider: MediaKeyProvider) {
        self.sessionId = sessionId
        receivers = SFrameSessionReceivers(sessionId: sessionId)
        self.token = token
        self.provider = provider
    }

    deinit { refreshTask?.cancel() }

    /// Fetches the first document; senders can start once this returns.
    public func start() async throws {
        try await refresh()
    }

    public func updateToken(_ token: String) {
        lock.lock()
        self.token = token
        lock.unlock()
    }

    /// Track numbers handed to encryptors of this sender pair, never reused (section 7.3).
    private var usedTracks: Set<UInt32> = []
    private var nextTrack: UInt32 = 4

    /// The SFrame instance of a new encryptor (one per outbound track, never shared): the first
    /// encryptor of camera, microphone, screen and screen_audio takes the spec's track number 0-3,
    /// every other one (custom and music included) the next number from 4 upward. Nil once the 24-bit space is exhausted. Same
    /// scheme as the Go and Python server participants.
    public func allocateInstance(source: TrackSource) -> UInt32? {
        lock.locked {
            var track: UInt32
            if source != .custom, source != .music, !usedTracks.contains(source.trackNumber) {
                track = source.trackNumber
            } else {
                while usedTracks.contains(nextTrack) { nextTrack += 1 }
                guard nextTrack < 1 << 24 else { return nil }
                track = nextTrack
                nextTrack += 1
            }
            usedTracks.insert(track)
            return SFrame.instance(forTrack: track)
        }
    }

    /// The sender index and slot of this SDK instance (from its first document).
    public var sender: (index: UInt16, slot: UInt16)? {
        lock.lock()
        defer { lock.unlock() }
        return senderPair
    }

    /// The epoch and base key to encrypt with now (switching 1,000 ms after a new epoch arrived).
    public func currentSendingKey(now: Date = Date()) -> (epoch: UInt64, key: Data)? {
        lock.lock()
        defer { lock.unlock() }
        if let pending = pendingSend, now >= pending.at {
            sendingEpoch = (pending.epoch, pending.key)
            pendingSend = nil
        }
        return sendingEpoch
    }

    /// Registers an extra receiver of your own: it gets every held epoch now and every new one when
    /// installed. The SDK's receive slots use `receivers` instead (kept across reconnects).
    public func attach(_ receiver: SFrameReceiver) {
        lock.lock()
        attached.removeAll { $0.receiver == nil }
        attached.append(WeakReceiver(receiver: receiver))
        let keys = held
        lock.unlock()
        for (epoch, entry) in keys { receiver.setEpoch(epoch, baseKey: entry.key) }
    }

    /// Re-fetches the keys (the customer backend bumps `current_epoch` on membership changes).
    public func participantLeft() {
        Task { [weak self] in try? await self?.refresh() }
    }

    public func close() {
        lock.lock()
        closed = true
        refreshTask?.cancel()
        refreshTask = nil
        lock.unlock()
    }

    public func refresh() async throws {
        let (token, known) = lock.locked { (self.token, held.keys.max()) }
        let document: MediaKeyDocument
        do {
            document = try await provider.fetchKeys(sessionId: sessionId, token: token, knownEpoch: known)
        } catch {
            onError?(error)
            scheduleRefresh(afterMs: 5_000)
            throw error
        }
        install(document)
        scheduleRefresh(afterMs: document.refreshAfterMs)
    }

    func install(_ document: MediaKeyDocument, now: Date = Date()) {
        lock.lock()
        if let latest = latestEpoch, document.currentEpoch < latest {
            lock.unlock()
            return
        }
        latestEpoch = document.currentEpoch
        if senderPair == nil { senderPair = (document.senderIndex, document.senderSlot) }
        var added: [(UInt64, Data)] = []
        for key in document.keys {
            if let existing = held[key.epoch], existing.key == key.baseKey { continue }
            held[key.epoch] = (key.baseKey, now)
            added.append((key.epoch, key.baseKey))
        }
        if let current = document.currentKey {
            if sendingEpoch == nil {
                // The first document: nothing was sent yet, so no receiver can lag behind.
                sendingEpoch = (current.epoch, current.baseKey)
            } else if sendingEpoch!.epoch != current.epoch || sendingEpoch!.key != current.baseKey {
                pendingSend = (current.epoch, current.baseKey, now.addingTimeInterval(Double(SFrame.senderSwitchDelayMs) / 1000))
            }
        }
        let live = attached.compactMap(\.receiver)
        lock.unlock()
        // A re-installed epoch (a document fetched again after a reconnect) changes nothing; a
        // removed one stays removed.
        for (epoch, key) in added { receivers.setEpoch(epoch, baseKey: key) }
        for receiver in live {
            for (epoch, key) in added { receiver.setEpoch(epoch, baseKey: key) }
        }
        if !added.isEmpty { scheduleGrace(newest: document.currentEpoch) }
    }

    /// Drops epochs older than the newest one 5,000 ms after it was installed (section 7.5).
    private func scheduleGrace(newest: UInt64) {
        Task { [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(SFrame.previousEpochGraceMs) * 1_000_000)
            guard let self else { return }
            let (stale, live) = self.lock.locked { () -> ([UInt64], [SFrameReceiver]) in
                let stale = self.held.keys.filter { $0 < newest }
                for epoch in stale { self.held.removeValue(forKey: epoch) }
                return (stale, self.attached.compactMap(\.receiver))
            }
            for epoch in stale { self.receivers.removeEpoch(epoch) }
            for receiver in live { for epoch in stale { receiver.removeEpoch(epoch) } }
        }
    }

    private func scheduleRefresh(afterMs: Int) {
        lock.lock()
        defer { lock.unlock() }
        if closed { return }
        refreshTask?.cancel()
        refreshTask = Task { [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(max(afterMs, 1_000)) * 1_000_000)
            if Task.isCancelled { return }
            try? await self?.refresh()
        }
    }
}
