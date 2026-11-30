import AVFoundation
import BeamMediaCore
import Foundation

public enum PlayerState: String, Sendable {
    case loading, playing, paused, buffering, ended, error, closed
}

/// Player events (the browser SDK's `state.changed`, `edge.changed`, `rendition.changed`,
/// `integrity.failed`, `error`, `closed`).
public enum PlayerEvent: Sendable {
    case stateChanged(PlayerState)
    case edgeChanged(region: String, rank: Int)
    case renditionChanged(renditionId: String, bitrateBps: Int?, height: Int?)
    case integrityFailed(code: String, uri: String)
    case error(BeamMediaError)
    case closed(reason: String)
}

/// LL-HLS playback of broadcasts, HLS outputs and recordings (docs/media-delivery.md section 12)
/// through AVPlayer. Joins declare `client.platform: "ios"`; `protected` sessions stop with
/// `protected_unsupported` (AVPlayer has no EME ClearKey; FairPlay is a later version). Objects
/// reach AVPlayer through `VerifyingHLSProxy`, which checks signed manifests and hashes, fails
/// over between edges and renews playback credentials.
@MainActor
public final class Player {
    public let avPlayer: AVPlayer
    public private(set) var state: PlayerState = .loading
    public private(set) var rendition: String?
    private let proxy: VerifyingHLSProxy
    private let beacons: BeaconReporter
    private var listeners: [UUID: AsyncStream<PlayerEvent>.Continuation] = [:]
    private var observers: [NSObjectProtocol] = []
    private var observations: [NSKeyValueObservation] = []
    /// Observers of the current AVPlayerItem (replaced with the item on a restart).
    private var itemObservers: [NSObjectProtocol] = []
    private var itemObservations: [NSKeyValueObservation] = []
    /// The proxy's multivariant playlist URL (a restart creates a new item on it).
    private let url: URL
    /// Consecutive automatic restarts after a failed item, reset once playing again.
    private var restarts = 0
    private var restartTask: Task<Void, Never>?
    /// Whether the viewer wants playback (play() or the player's own controls), kept across a restart.
    private var playIntent = false
    /// The rendition pinned with setRendition, re-applied to a replacement item.
    private var pinnedRendition: String?
    private var stallStart: Date?
    private var stalls = 0
    private var stallMs: Int64 = 0
    private var lastDropped: Int64 = 0
    private var refreshTask: Task<Void, Never>?

    /// Joins a broadcast or a recording (`mrec_…`) and prepares playback.
    public static func load(_ token: TokenSource, options: MediaOptions) async throws -> Player {
        let value = try await token.resolve(.initial)
        let receiptKey = ReceiptKey()
        let response = try await options.directory(receiptKey).join(token: value, transport: .hls, rttHints: options.rttHints)
        return try await load(tokenSource: token, token: value, options: options, join: response, receiptKey: receiptKey)
    }

    static func load(tokenSource: TokenSource, token: String, options: MediaOptions, join: JoinResponse, receiptKey: ReceiptKey) async throws -> Player {
        let beacons = BeaconReporter(beacon: join.beacon, token: token, session: options.urlSession)
        if join.protection.isProtected || join.protection.segmentEncryption != nil {
            // The directory answers 409 for platform ios; stop locally with the same code.
            if let edge = join.hls?.edges.first {
                var beacon = QoEBeacon(sessionId: join.sessionId, nodeId: edge.nodeId, transport: "hls", periodStartMs: nowMs(), periodEndMs: nowMs())
                beacon.errors = [.init(code: "protected_unsupported", count: 1)]
                await beacons.send(beacon)
            }
            throw BeamMediaError.protectedUnsupported
        }
        guard join.hls != nil else { throw BeamMediaError.invalidResponse("join response without hls endpoints") }
        let directory = options.directory(receiptKey)
        let box = TokenBox(token: token, source: tokenSource)
        let proxy = VerifyingHLSProxy(join: join, token: token, receiptKey: receiptKey) { exclude in
            // With exclusions, one try: a topology that only lacks the excluded nodes is not waited out
            // (the proxy then asks for the full ranking).
            let timeout: TimeInterval? = exclude.isEmpty ? nil : 0
            do {
                return try await directory.join(token: box.token, transport: .hls, rttHints: options.rttHints, excludeNodeIds: exclude, timeout: timeout)
            } catch BeamMediaError.token(.expired, _) {
                guard let fresh = try await box.refresh() else { throw BeamMediaError.token(.expired, detail: nil) }
                return try await directory.join(token: fresh, transport: .hls, rttHints: options.rttHints, excludeNodeIds: exclude, timeout: timeout)
            }
        }
        box.onRefresh = { [weak proxy, weak beacons] fresh in
            proxy?.updateToken(fresh)
            beacons?.updateToken(fresh)
        }
        let url = try await proxy.start()
        return Player(url: url, proxy: proxy, beacons: beacons)
    }

    private init(url: URL, proxy: VerifyingHLSProxy, beacons: BeaconReporter) {
        self.proxy = proxy
        self.beacons = beacons
        self.url = url
        let item = AVPlayerItem(url: url)
        item.automaticallyPreservesTimeOffsetFromLive = true
        avPlayer = AVPlayer(playerItem: item)
        avPlayer.automaticallyWaitsToMinimizeStalling = true
        proxy.onEvent = { [weak self] event in
            Task { @MainActor in self?.proxyEvent(event) }
        }
        observe(item)
        observePlayer()
        beacons.start { [weak self] start, end in await self?.sampleBeacon(start: start, end: end) }
        scheduleJoinRefresh()
    }

    // MARK: Properties

    public var join: JoinResponse { proxy.joinResponse }
    public var sessionId: String { join.sessionId }
    public var protection: MediaProtection { join.protection }
    /// Variants of the multivariant playlist (known once it loaded).
    public var renditions: [VerifyingHLSProxy.Rendition] { proxy.renditions }
    /// Distance to the live edge (program date time), nil for VOD or before playback.
    public var latencyMs: Int? {
        guard let date = avPlayer.currentItem?.currentDate() else { return nil }
        return max(0, Int(Date().timeIntervalSince(date) * 1000))
    }

    public func events() -> AsyncStream<PlayerEvent> {
        AsyncStream { continuation in
            let id = UUID()
            listeners[id] = continuation
            continuation.onTermination = { [weak self] _ in Task { @MainActor in self?.listeners.removeValue(forKey: id) } }
        }
    }

    private func emit(_ event: PlayerEvent) {
        for continuation in listeners.values { continuation.yield(event) }
    }

    private func setState(_ newState: PlayerState) {
        guard state != newState, state != .closed else { return }
        state = newState
        emit(.stateChanged(newState))
    }

    // MARK: Control

    public func play() {
        playIntent = true
        avPlayer.play()
    }

    public func pause() {
        playIntent = false
        avPlayer.pause()
    }

    /// Pins a rendition (`"auto"` or nil lets AVPlayer adapt).
    public func setRendition(_ renditionId: String?) {
        pinnedRendition = renditionId == "auto" ? nil : renditionId
        if let item = avPlayer.currentItem { applyRendition(to: item) }
    }

    private func applyRendition(to item: AVPlayerItem) {
        guard let renditionId = pinnedRendition, let target = renditions.first(where: { $0.renditionId == renditionId }) else {
            item.preferredPeakBitRate = 0
            item.preferredMaximumResolution = .zero
            return
        }
        item.preferredPeakBitRate = Double(target.bandwidth) * 1.05
        if let width = target.width, let height = target.height {
            item.preferredMaximumResolution = CGSize(width: width, height: height)
        }
    }

    /// Stops playback, the proxy and the beacons (a last beacon covers the final period).
    public func destroy() async {
        guard state != .closed else { return }
        avPlayer.pause()
        avPlayer.replaceCurrentItem(with: nil)
        refreshTask?.cancel()
        restartTask?.cancel()
        beacons.stop()
        let end = Self.nowMs()
        if let beacon = sampleBeacon(start: end - 1, end: end) { await beacons.send(beacon) }
        proxy.stop()
        for observer in observers + itemObservers { NotificationCenter.default.removeObserver(observer) }
        observers.removeAll()
        itemObservers.removeAll()
        observations.removeAll()
        itemObservations.removeAll()
        setState(.closed)
        emit(.closed(reason: "destroyed"))
        for continuation in listeners.values { continuation.finish() }
        listeners.removeAll()
    }

    // MARK: Internals

    private func proxyEvent(_ event: VerifyingHLSProxy.Event) {
        switch event {
        case let .edgeChanged(region, rank): emit(.edgeChanged(region: region, rank: rank))
        case let .renditionChanged(id):
            rendition = id
            let info = renditions.first { $0.renditionId == id }
            emit(.renditionChanged(renditionId: id, bitrateBps: info?.bandwidth, height: info?.height))
        case let .integrityFailed(code, uri): emit(.integrityFailed(code: code, uri: uri))
        }
    }

    /// Re-joins at the join's expiry to follow the directory's ranking, without interrupting. A
    /// failed re-join backs off (doubling up to 5 min); a token that cannot be renewed stops the
    /// refreshes (playback continues on the current credentials) with one error event.
    private func scheduleJoinRefresh(failures: Int = 0) {
        refreshTask?.cancel()
        let delay = failures == 0 ? max(10, join.expiresAt.timeIntervalSinceNow) : min(300, 10 * pow(2, Double(failures - 1)))
        refreshTask = Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(delay * 1_000_000_000))
            guard let self, !Task.isCancelled, self.state != .closed else { return }
            do {
                try await self.proxy.rejoinNow()
                self.scheduleJoinRefresh()
            } catch let error as BeamMediaError where error.isUnauthorized {
                self.emit(.error(error))
            } catch let error as BeamMediaError {
                if failures == 0 { self.emit(.error(error)) }
                self.scheduleJoinRefresh(failures: failures + 1)
            } catch {
                self.scheduleJoinRefresh(failures: failures + 1)
            }
        }
    }

    /// A failed AVPlayerItem stops audio and video for good: after a network failure the item is
    /// replaced by a new one on the same proxy URL (AVPlayer starts it at the live edge), backing off 2 s
    /// doubling to 30 s until playback resumes.
    /// A failed item: final when the proxy met a terminal error (token refused, session ended or
    /// unknown, token revoked), then `error` and state `.error`; otherwise a restart, which is not an
    /// error for the app (state `.buffering`, no `error` event).
    private func itemFailed(_ message: String) {
        guard state != .closed else { return }
        if let terminal = proxy.lastTerminalError {
            restartTask?.cancel()
            restartTask = nil
            setState(.error)
            emit(.error(terminal))
            return
        }
        setState(.buffering)
        scheduleRestart()
    }

    private func scheduleRestart() {
        guard state != .closed, restartTask == nil else { return }
        let delay = min(30, 2 * pow(2, Double(min(restarts, 4))))
        restarts += 1
        // A recording resumes where it was; a live session at the live edge (AVPlayer's default).
        let resumeAt: CMTime? = proxy.isVOD ? avPlayer.currentTime() : nil
        restartTask = Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(delay * 1_000_000_000))
            guard let self, !Task.isCancelled, self.state != .closed else { return }
            self.restartTask = nil
            if let terminal = self.proxy.lastTerminalError {
                self.setState(.error)
                self.emit(.error(terminal))
                return
            }
            for observer in self.itemObservers { NotificationCenter.default.removeObserver(observer) }
            self.itemObservers.removeAll()
            self.itemObservations.removeAll()
            let item = AVPlayerItem(url: self.url)
            item.automaticallyPreservesTimeOffsetFromLive = true
            self.applyRendition(to: item)
            self.observe(item)
            // The new item's access log starts again.
            self.lastDropped = 0
            self.avPlayer.replaceCurrentItem(with: item)
            if let resumeAt, resumeAt.isValid, resumeAt.seconds > 0 {
                item.seek(to: resumeAt, completionHandler: nil)
            }
            if self.playIntent { self.avPlayer.play() }
        }
    }

    private func observe(_ item: AVPlayerItem) {
        let center = NotificationCenter.default
        itemObservers.append(center.addObserver(forName: .AVPlayerItemPlaybackStalled, object: item, queue: .main) { [weak self] _ in
            Task { @MainActor in
                guard let self else { return }
                self.stalls += 1
                self.stallStart = Date()
                self.setState(.buffering)
            }
        })
        itemObservers.append(center.addObserver(forName: .AVPlayerItemDidPlayToEndTime, object: item, queue: .main) { [weak self] _ in
            Task { @MainActor in self?.setState(.ended) }
        })
        itemObservers.append(center.addObserver(forName: .AVPlayerItemFailedToPlayToEndTime, object: item, queue: .main) { [weak self] note in
            let message = (note.userInfo?[AVPlayerItemFailedToPlayToEndTimeErrorKey] as? Error).map { "\($0)" } ?? "playback failed"
            Task { @MainActor in self?.itemFailed(message) }
        })
        itemObservations.append(item.observe(\.status) { [weak self] item, _ in
            let failed = item.status == .failed
            let message = item.error.map { "\($0)" } ?? "item failed"
            Task { @MainActor in
                guard failed else { return }
                self?.itemFailed(message)
            }
        })
    }

    private func observePlayer() {
        observations.append(avPlayer.observe(\.timeControlStatus) { [weak self] player, _ in
            let status = player.timeControlStatus
            Task { @MainActor in
                guard let self else { return }
                switch status {
                case .playing:
                    self.restarts = 0
                    self.playIntent = true
                    self.endStall()
                    self.setState(.playing)
                case .paused:
                    // A pause by the viewer (not the stop of a failed item, which is restarted).
                    if self.restartTask == nil && self.state != .buffering && self.state != .error { self.playIntent = false }
                    if self.restartTask == nil && self.state != .ended && self.state != .error { self.setState(.paused) }
                case .waitingToPlayAtSpecifiedRate:
                    self.setState(.buffering)
                @unknown default: break
                }
            }
        })
    }

    private func endStall() {
        guard let start = stallStart else { return }
        stallMs += Int64(Date().timeIntervalSince(start) * 1000)
        stallStart = nil
    }

    private func sampleBeacon(start: Int64, end: Int64) -> QoEBeacon? {
        let stats = proxy.takeStats()
        guard let nodeId = stats.nodeId ?? join.hls?.edges.first?.nodeId else { return nil }
        var beacon = QoEBeacon(sessionId: join.sessionId, nodeId: nodeId, transport: "hls", periodStartMs: start, periodEndMs: end)
        beacon.bytesReceived = stats.bytesReceived
        beacon.mediaMs = avPlayer.timeControlStatus == .playing ? end - start : 0
        beacon.stalls = stalls
        beacon.stallMs = stallMs
        stalls = 0
        stallMs = 0
        if let event = avPlayer.currentItem?.accessLog()?.events.last {
            beacon.bitrateBps = event.indicatedBitrate > 0 ? Int64(event.indicatedBitrate) : nil
            let dropped = Int64(max(event.numberOfDroppedVideoFrames, 0))
            beacon.framesDropped = max(0, dropped - lastDropped)
            lastDropped = dropped
        }
        beacon.latencyMs = latencyMs
        beacon.renditionId = stats.renditionId
        beacon.edgeSwitches = stats.edgeSwitches
        beacon.errors = stats.errors.map { QoEBeacon.ErrorCount(code: $0.key, count: $0.value) }
        return beacon
    }

    static func nowMs() -> Int64 { Int64(Date().timeIntervalSince1970 * 1000) }
}

/// The current token of a player, refreshed through a `TokenSource` function when it expires.
final class TokenBox: @unchecked Sendable {
    private let lock = NSLock()
    private var value: String
    private let source: TokenSource
    var onRefresh: (@Sendable (String) -> Void)?

    init(token: String, source: TokenSource) {
        value = token
        self.source = source
    }

    var token: String {
        lock.lock()
        defer { lock.unlock() }
        return value
    }

    func refresh() async throws -> String? {
        guard source.canRefresh else { return nil }
        let fresh = try await source.resolve(.expired)
        lock.locked { value = fresh }
        onRefresh?(fresh)
        return fresh
    }
}
