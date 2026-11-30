import BeamMediaCore
import BeamWebRTCCrypto
import Foundation
import WebRTC
#if os(iOS)
import ReplayKit
#endif

/// End-to-end encryption options: the session's key provider (section 7.6).
public struct E2EEOptions: Sendable {
    public var keyProvider: MediaKeyProvider
    public init(keyProvider: MediaKeyProvider) { self.keyProvider = keyProvider }
}

/// What arrives without asking: every track, audio only, or nothing.
public enum AutoSubscribe: String, Sendable {
    case all, audio, none
}

/// Options of `connect`, `Call.join`, `Stage.join` and `Player.load`.
public struct MediaOptions: Sendable {
    /// `BEAM_MEDIA_DIRECTORY_URL` of the environment (configuration; the SDK has no default).
    public var directoryURL: URL
    /// Required for `e2ee` sessions.
    public var e2ee: E2EEOptions?
    public var autoSubscribe: AutoSubscribe = .all
    /// Receive slots of the WHEP connection (section 8.5 default: 3 video, 8 audio).
    public var videoSlots = 3
    public var audioSlots = 8
    /// Gives up reconnecting after this long (`closed: connection_failed`).
    public var reconnectTimeout: TimeInterval = 60
    /// `topology_pending`, `no_capacity` and `rate_limited` are retried this long.
    public var joinTimeout: TimeInterval = 30
    /// Client RTT hints per region, if the app measured some.
    public var rttHints: [RTTHint] = []
    public var urlSession: URLSession = .shared

    public init(directoryURL: URL, e2ee: E2EEOptions? = nil) {
        self.directoryURL = directoryURL
        self.e2ee = e2ee
    }

    func directory(_ receiptKey: ReceiptKey) -> MediaDirectory {
        let directory = MediaDirectory(baseURL: directoryURL, session: urlSession)
        directory.joinTimeout = joinTimeout
        directory.receiptKey = receiptKey
        return directory
    }
}

public enum SessionState: String, Sendable {
    case connecting, connected, reconnecting, closed
}

public enum CloseReason: String, Sendable {
    case left, kicked, replaced
    case tokenRevoked = "token_revoked"
    case tokenExpired = "token_expired"
    case sessionEnded = "session_ended"
    case connectionFailed = "connection_failed"
    case error
}

/// Events of a call or stage (the browser SDK's event names in Swift form: `state.changed` is
/// `.stateChanged`, `track.subscribed` is `.trackSubscribed`, …).
public enum MediaSessionEvent: @unchecked Sendable {
    case stateChanged(SessionState)
    case reconnecting(reason: String)
    case reconnected(migrated: Bool)
    case closed(reason: CloseReason, error: BeamMediaError?)
    case participantJoined(Participant)
    case participantUpdated(Participant)
    /// A participant's activities changed (S65), also on join when it has some: show a consent badge.
    case activitiesChanged(Participant, previous: [ParticipantActivity])
    case participantLeft(Participant, reason: String)
    case trackPublished(TrackInfo)
    case trackUnpublished(TrackInfo)
    case trackMuted(TrackInfo)
    case trackSubscribed(RemoteTrack)
    case trackUnsubscribed(RemoteTrack)
    case layerChanged(trackId: String, spatial: Int, temporal: Int, reason: String)
    case speakersChanged([ActiveSpeaker], dominantId: String?)
    case listenersChanged(count: Int)
    case localPublished(source: TrackSource, track: RTCMediaStreamTrack?)
    case localUnpublished(source: TrackSource)
    /// Frames dropped by the decryptors since the last report, by reason.
    case e2eeErrors([String: Int])
    case error(BeamMediaError)
}

/// A subscribed remote track bound to one receive slot.
@MainActor
public final class RemoteTrack {
    public let info: TrackInfo
    public let mid: String
    /// The libwebrtc track (RTCVideoTrack or RTCAudioTrack).
    public let rtcTrack: RTCMediaStreamTrack
    weak var session: RealtimeSession?
    private var renderers: [RTCVideoRenderer] = []

    init(info: TrackInfo, mid: String, rtcTrack: RTCMediaStreamTrack, session: RealtimeSession) {
        self.info = info
        self.mid = mid
        self.rtcTrack = rtcTrack
        self.session = session
    }

    public var trackId: String { info.trackId }
    public var videoTrack: RTCVideoTrack? { rtcTrack as? RTCVideoTrack }
    public var audioTrack: RTCAudioTrack? { rtcTrack as? RTCAudioTrack }

    /// Renders the video into a renderer (RTCMTLVideoView); with `size` (pixels), asks the node
    /// for the layer that fits the tile.
    public func attach(_ renderer: RTCVideoRenderer, size: CGSize? = nil) {
        videoTrack?.add(renderer)
        renderers.append(renderer)
        if let size { Task { try? await setSize(width: Int(size.width), height: Int(size.height)) } }
    }

    /// Stops rendering into one renderer, or into all of them; with no renderer left, asks for the
    /// lowest layer (an off-screen tile).
    public func detach(_ renderer: RTCVideoRenderer? = nil) {
        let removed = renderer.map { target in renderers.filter { $0 === target } } ?? renderers
        for item in removed { videoTrack?.remove(item) }
        renderers.removeAll { item in removed.contains { $0 === item } }
        if renderers.isEmpty, info.kind == .video { Task { try? await setLayer(spatial: 0, temporal: nil) } }
    }

    /// The rendered tile size in pixels: the node picks the layer.
    public func setSize(width: Int, height: Int) async throws {
        try await session?.rebind(self, maxSpatial: nil, maxTemporal: nil, width: width, height: height)
    }

    /// Caps the layer explicitly (spatial 0–2, temporal 0–3).
    public func setLayer(spatial: Int?, temporal: Int?) async throws {
        try await session?.rebind(self, maxSpatial: spatial, maxTemporal: temporal, width: nil, height: nil)
    }
}

/// One published group (one WHIP resource): camera + microphone, screen, or a custom track.
@MainActor
final class Publication {
    enum Group { case cameraMicrophone, screen, custom(String) }
    let group: Group
    /// Reserved send slots by source; a nil track keeps the slot without sending.
    var tracks: [TrackSource: RTCMediaStreamTrack?]
    var link: PeerLink?
    var resource: WhipClient.Resource?
    var receipts: RtcReceipts?
    var transceivers: [TrackSource: RTCRtpTransceiver] = [:]
    var cryptors: [BeamFrameCryptor] = []
    var stop: (() async -> Void)?
    var disconnectTask: Task<Void, Never>?
    /// A recovery (ICE restart or new resource) is running.
    var recovering = false

    init(group: Group, tracks: [TrackSource: RTCMediaStreamTrack?]) {
        self.group = group
        self.tracks = tracks
    }

    var sources: [TrackSource] { Array(tracks.keys) }
    var isCameraMicrophone: Bool {
        if case .cameraMicrophone = group { return true }
        return false
    }
}

/// The real-time lane shared by `Call` and `Stage` (docs/media-delivery.md sections 7, 8):
/// directory join, one WHEP connection with receive slots and the `beam.events.v1` channel (kept
/// by publishers too, so they get `migrate`), WHIP resources for what this client publishes,
/// SFrame E2EE through libwebrtc's frame encryptor/decryptor, ICE restart then directory re-join
/// skipping the failed node.
@MainActor
public class RealtimeSession {
    public private(set) var state: SessionState = .connecting
    public private(set) var token: String
    public private(set) var claims: MediaTokenClaims
    public let options: MediaOptions
    public private(set) var join: JoinResponse
    public private(set) var localParticipant: Participant?
    public private(set) var participants: [String: Participant] = [:]
    public private(set) var tracks: [String: TrackInfo] = [:]
    public private(set) var subscribedTracks: [String: RemoteTrack] = [:]
    public private(set) var listenerCount = 0
    public private(set) var activeSpeakers: [ActiveSpeaker] = []
    public private(set) var dominantSpeaker: String?

    let tokenSource: TokenSource
    let directory: MediaDirectory
    let whip: WhipClient
    /// The session's receipt key, kept across its re-joins (S68).
    let receiptKey: ReceiptKey
    var keyRing: MediaKeyRing?

    private var listeners: [UUID: AsyncStream<MediaSessionEvent>.Continuation] = [:]
    private var subscriber: SubscriberConnection?
    private var publications: [Publication] = []
    /// One SFrame encryptor per outbound track for the life of the session, each with its own
    /// instance (so its own KID): counters survive reconnects and re-publication, so a (KID, CTR)
    /// is never reused (section 7.3). Custom tracks are keyed by their track id as well.
    private var encryptors: [EncryptorKey: SFrameEncryptTransformer] = [:]
    private struct EncryptorKey: Hashable {
        let source: TrackSource
        let video: Bool
        let trackId: String?
    }
    private var muted: Set<TrackSource> = []
    /// Explicit subscriptions, restored by identity and source after a reconnect.
    private var wanted: [String: Want] = [:]
    private var reconnectTask: Task<Void, Never>?
    /// Failed placements (S56): node ids with the topology epoch they failed in.
    private var excludedNodes = NodeExclusions()
    /// The `topology_epoch` of the join the current subscriber came from.
    private var subscriberEpoch = 0
    private var beacons: BeaconReporter?
    private var lastStats = StatsSnapshot()
    private var iceFailures = 0

    private struct Want {
        var identity: String
        var source: TrackSource
        var maxSpatial: Int?
        var maxTemporal: Int?
        var width: Int?
        var height: Int?
    }

    init(tokenSource: TokenSource, token: String, options: MediaOptions, join: JoinResponse, receiptKey: ReceiptKey) throws {
        self.tokenSource = tokenSource
        self.token = token
        claims = try MediaToken.parseUnverified(token)
        self.options = options
        self.join = join
        self.receiptKey = receiptKey
        directory = options.directory(receiptKey)
        whip = WhipClient(session: options.urlSession)
    }

    // MARK: Properties

    public var sessionId: String { join.sessionId }
    public var protection: MediaProtection { join.protection }
    public var isE2EE: Bool { join.protection.isE2EE }
    public var canPublish: Bool { claims.role.includes(.publish) }
    public var remoteParticipants: [Participant] {
        participants.values.filter { $0.participantId != localParticipant?.participantId }.sorted { $0.joinedAtMs < $1.joinedAtMs }
    }
    /// What this client sends, by source.
    public var localTracks: [TrackSource: RTCMediaStreamTrack] {
        var out: [TrackSource: RTCMediaStreamTrack] = [:]
        for publication in publications {
            for (source, track) in publication.tracks { if let track { out[source] = track } }
        }
        return out
    }

    /// A stream of the session's events (each call returns an independent stream).
    public func events() -> AsyncStream<MediaSessionEvent> {
        AsyncStream { continuation in
            let id = UUID()
            listeners[id] = continuation
            continuation.onTermination = { [weak self] _ in Task { @MainActor in self?.listeners.removeValue(forKey: id) } }
        }
    }

    func emit(_ event: MediaSessionEvent) {
        for continuation in listeners.values { continuation.yield(event) }
    }

    private func setState(_ newState: SessionState) {
        guard state != newState else { return }
        state = newState
        emit(.stateChanged(newState))
    }

    // MARK: Connect

    func start() async throws {
        guard join.rtc != nil else { throw BeamMediaError.invalidResponse("join response without rtc endpoints") }
        if isE2EE {
            guard join.protection.frameScheme == SFrame.scheme else {
                throw BeamMediaError.invalidResponse("unsupported frame scheme \(join.protection.frameScheme ?? "null")")
            }
            guard let provider = options.e2ee?.keyProvider else { throw BeamMediaError.e2eeKeyProviderRequired }
            let ring = MediaKeyRing(sessionId: join.sessionId, token: token, provider: provider)
            keyRing = ring
            do {
                try await ring.start()
            } catch {
                ring.close()
                throw error
            }
        }
        let connection: SubscriberConnection
        do {
            connection = try await openSubscriber()
        } catch {
            // Nothing keeps running for a session that never connected (key refreshes included).
            keyRing?.close()
            throw error
        }
        install(connection)
        setState(.connected)
        startBeacons()
    }

    private func iceServers(for endpoint: URL) async -> [IceServerInfo] {
        var servers = join.rtc?.iceServers ?? []
        // TURN credentials come from the node itself (section 8.5).
        if let ice = try? await whip.ice(endpoint: endpoint, token: token) { servers += ice.iceServers }
        return servers
    }

    /// Opens a WHEP connection on the best endpoint not excluded, falling through the ranking.
    private func openSubscriber() async throws -> SubscriberConnection {
        // A newer epoch than the exclusions' means the nodes they name may run elsewhere now (S56).
        excludedNodes.observe(join.topologyEpoch)
        let endpoints = (join.rtc?.subscribe ?? []).sorted { $0.rank < $1.rank }
        var lastError: Error = BeamMediaError.service(code: "no_capacity", status: 503, detail: "no WHEP endpoint", retryAfterMs: nil)
        for endpoint in endpoints where !excludedNodes.contains(endpoint.nodeId) {
            do {
                let connection = try await openSubscriber(to: endpoint)
                subscriberEpoch = join.topologyEpoch
                return connection
            } catch let error as BeamMediaError where error.shouldRejoin {
                lastError = error
                excludedNodes.add(endpoint.nodeId, epoch: join.topologyEpoch)
            }
        }
        throw lastError
    }

    private func openSubscriber(to endpoint: JoinEndpoint) async throws -> SubscriberConnection {
        let link = try PeerLink(iceServers: await iceServers(for: endpoint.url), requireFrameEncryption: isE2EE)
        // Every receive slot asks for stereo Opus, so `music` tracks play in stereo (S64).
        link.offerTransform = OpusSDP.stereoReceive
        let config = RTCDataChannelConfiguration()
        config.isOrdered = true
        guard let channel = link.pc.dataChannel(forLabel: MediaEvents.channelLabel, configuration: config) else {
            link.close()
            throw BeamMediaError.transport("could not open \(MediaEvents.channelLabel)")
        }
        let connection = SubscriberConnection(link: link, events: EventDataChannel(channel: channel), nodeId: endpoint.nodeId, endpoint: endpoint.url)
        // Events of a connection are handled only while it is the current one.
        connection.events.state.onEvent = { [weak self, weak connection] event in
            Task { @MainActor in
                guard let self, let connection else { return }
                if connection.welcome == nil, case .welcome = event {
                    connection.welcome = event
                    connection.resumeWelcome(nil)
                    return
                }
                if self.subscriber === connection {
                    self.handle(event)
                } else if !connection.installed, connection.welcome != nil {
                    // Between the welcome and the switch to this connection: replayed by install.
                    connection.buffered.append(event)
                }
            }
        }
        connection.events.state.onGap = { [weak self, weak connection] _, _ in
            Task { @MainActor in
                if let connection, self?.subscriber === connection { self?.scheduleReconnect(reason: "event sequence gap", rejoin: true) }
            }
        }
        addSlots(kind: .video, count: options.videoSlots, to: connection)
        addSlots(kind: .audio, count: options.audioSlots, to: connection)
        link.onIceState = { [weak self, weak connection] state in
            Task { @MainActor in if let connection { self?.iceStateChanged(state, connection: connection) } }
        }
        do {
            let offer = try await link.makeOffer()
            let grant = receiptGrant()
            let resource = try await whip.post(endpoint: endpoint.url, offer: offer, token: token, receiptGrant: grant)
            connection.receipts = bindReceipts(grant, endpoint: endpoint, resource: resource, link: link, inbound: true)
            try await link.setAnswer(resource.answer)
            connection.resource = resource
            connection.indexSlots()
            try await connection.waitForWelcome(timeout: 10)
            return connection
        } catch {
            connection.close()
            if let resource = connection.resource { await whip.delete(resource: resource, token: token) }
            throw error
        }
    }

    /// Makes a connection the current one; the old one closes after (make before break).
    private func install(_ connection: SubscriberConnection) {
        let old = subscriber
        subscriber = connection
        for remote in subscribedTracks.values { emit(.trackUnsubscribed(remote)) }
        subscribedTracks.removeAll()
        connection.installed = true
        if let welcome = connection.welcome { handle(welcome) }
        let buffered = connection.buffered
        connection.buffered.removeAll()
        for event in buffered { handle(event) }
        if let old {
            old.close()
            if let resource = old.resource { Task { await whip.delete(resource: resource, token: token) } }
        }
    }

    // MARK: Delivery receipts (S68)

    /// The grant of the current join for the current token; nil: the directory offers none.
    private func receiptGrant() -> ReceiptGrant? { receiptKey.grant(of: join)?.presented(with: token) }

    /// Starts signing for a connection whose node bound the grant.
    private func bindReceipts(_ grant: ReceiptGrant?, endpoint: JoinEndpoint, resource: WhipClient.Resource, link: PeerLink,
                              inbound: Bool) -> RtcReceipts? {
        guard let grant, let connection = resource.receiptConnection else { return nil }
        let whip = whip
        let opened = token
        let receipts = RtcReceipts(
            key: receiptKey, grant: grant, node: endpoint.nodeId, connection: connection, inbound: inbound, clock: link.connectedClock,
            stats: { [weak link] in await link?.mediaStreams(inbound: inbound) ?? [] },
            send: { [weak self] receipt in
                // Over the event channel on that node, else to the resource (section 8.5).
                if let events = await self?.eventChannel(on: endpoint) {
                    try await events.command(.receipt(receipt))
                } else {
                    try await whip.postReceipt(resource: resource, token: opened, receipt: receipt)
                }
            })
        receipts.start()
        return receipts
    }

    /// The open event channel on the node serving `endpoint`: a node re-placed under its id is another host (S56).
    private func eventChannel(on endpoint: JoinEndpoint) -> EventChannelState? {
        guard let subscriber, subscriber.nodeId == endpoint.nodeId, subscriber.endpoint.host == endpoint.url.host,
              subscriber.endpoint.port == endpoint.url.port, subscriber.events.channel.readyState == .open else { return nil }
        return subscriber.events.state
    }

    /// The last receipts of a leave, before the resources are deleted: for a moment at most.
    private func signLast() async {
        let all = publications.compactMap(\.receipts) + [subscriber?.receipts].compactMap { $0 }
        await withTaskGroup(of: Void.self) { group in
            for receipts in all { group.addTask { await receipts.finish() } }
        }
    }

    private func addSlots(kind: RTCRtpMediaType, count: Int, to connection: SubscriberConnection) {
        let initConfig = RTCRtpTransceiverInit()
        initConfig.direction = .recvOnly
        for _ in 0..<max(count, 0) {
            guard let transceiver = connection.link.pc.addTransceiver(of: kind, init: initConfig) else { continue }
            if isE2EE {
                let mediaKind = kind == .audio ? kRTCMediaStreamTrackKindAudio : kRTCMediaStreamTrackKindVideo
                try? transceiver.setCodecPreferences(PeerFactory.shared.e2eeReceiveCodecs(kind: mediaKind), error: ())
                if let keyRing {
                    let transformer = SFrameDecryptTransformer(keyRing: keyRing)
                    if let cryptor = BeamFrameCryptor.attachDecryptor(toReceiver: transceiver.receiver, transformer: transformer) {
                        connection.decryptors.append(transformer)
                        connection.cryptors.append(cryptor)
                    }
                }
            }
            connection.pending.append(transceiver)
        }
    }

    // MARK: Events

    func handle(_ event: ServerEvent) {
        switch event {
        case let .welcome(participantId, _, _, _, _, _, list, trackList, listeners, _):
            let previous = participants
            let previousTracks = tracks
            participants = Dictionary(list.map { ($0.participantId, $0) }, uniquingKeysWith: { $1 })
            tracks = Dictionary(trackList.map { ($0.trackId, $0) }, uniquingKeysWith: { $1 })
            localParticipant = participants[participantId] ?? localParticipant
            listenerCount = listeners
            for participant in list where previous[participant.participantId] == nil { emit(.participantJoined(participant)) }
            for participant in list { activitiesChanged(participant, previous: previous[participant.participantId]?.activities ?? []) }
            for (id, participant) in previous where participants[id] == nil { emit(.participantLeft(participant, reason: "moved")) }
            // A reconnect's snapshot announces only what changed.
            for track in trackList where previousTracks[track.trackId] == nil { emit(.trackPublished(track)) }
            for (id, track) in previousTracks where tracks[id] == nil { emit(.trackUnpublished(track)) }
            emit(.listenersChanged(count: listeners))
            restoreSubscriptions()
        case .snapshot:
            break // assembled into welcome by EventChannelState
        case let .listenerCount(count):
            listenerCount = count
            emit(.listenersChanged(count: count))
        case let .participantJoined(participant):
            let previous = participants[participant.participantId]
            participants[participant.participantId] = participant
            emit(.participantJoined(participant))
            activitiesChanged(participant, previous: previous?.activities ?? [])
        case let .participantLeft(participantId, reason):
            let participant = participants.removeValue(forKey: participantId)
            for (id, track) in tracks where track.participantId == participantId { tracks.removeValue(forKey: id) }
            if let participant { emit(.participantLeft(participant, reason: reason)) }
            // Customer provider: the backend bumps the epoch on membership changes (section 7.5).
            keyRing?.participantLeft()
        case let .participantUpdated(participant):
            let previous = participants[participant.participantId]
            participants[participant.participantId] = participant
            if participant.participantId == localParticipant?.participantId { localParticipant = participant }
            emit(.participantUpdated(participant))
            activitiesChanged(participant, previous: previous?.activities ?? [])
        case let .trackPublished(track):
            tracks[track.trackId] = track
            emit(.trackPublished(track))
            autoSubscribe(track)
        case let .trackUnpublished(trackId, _):
            if let track = tracks.removeValue(forKey: trackId) { emit(.trackUnpublished(track)) }
            wanted.removeValue(forKey: trackId)
        case let .trackMuted(trackId, _, isMuted):
            tracks[trackId]?.muted = isMuted
            if let track = tracks[trackId] { emit(.trackMuted(track)) }
        case let .activeSpeakers(speakers, dominantId):
            activeSpeakers = speakers
            dominantSpeaker = dominantId
            emit(.speakersChanged(speakers, dominantId: dominantId))
        case let .slotAssigned(mid, trackId, _):
            guard let connection = subscriber else { return }
            connection.indexSlots()
            guard let transceiver = connection.slots[mid], let info = tracks[trackId], let rtcTrack = transceiver.receiver.track else { return }
            if let previous = connection.slotTrack[mid], previous != trackId, let remote = subscribedTracks.removeValue(forKey: previous) {
                emit(.trackUnsubscribed(remote))
            }
            connection.slotTrack[mid] = trackId
            let remote = RemoteTrack(info: info, mid: mid, rtcTrack: rtcTrack, session: self)
            subscribedTracks[trackId] = remote
            emit(.trackSubscribed(remote))
        case let .slotReleased(mid):
            if let trackId = subscriber?.slotTrack.removeValue(forKey: mid), let remote = subscribedTracks.removeValue(forKey: trackId) {
                emit(.trackUnsubscribed(remote))
            }
        case let .layerChanged(trackId, _, layer, reason):
            emit(.layerChanged(trackId: trackId, spatial: layer.spatial, temporal: layer.temporal, reason: reason))
        case let .migrate(_, afterMs):
            // A random part of the window spreads the re-joins of a draining node.
            let delay = UInt64.random(in: 0...UInt64(max(afterMs, 0)))
            Task { @MainActor [weak self] in
                try? await Task.sleep(nanoseconds: delay * 1_000_000)
                self?.scheduleReconnect(reason: "migrate", rejoin: true, migrated: true)
            }
        case let .kicked(reason):
            Task { await self.close(reason: .kicked, error: .service(code: "kicked", status: 403, detail: reason, retryAfterMs: nil)) }
        case let .connectionClosed(reason, connectionId):
            switch ClosedConnection(id: connectionId, eventConnection: subscriber?.receipts?.connection, publications: publications.map { $0.receipts?.connection }) {
            case .eventConnection: break
            case let .publication(index): return republish(publications[index])
            case .unknown: return
            }
            switch reason {
            case "draining": scheduleReconnect(reason: "draining", rejoin: true, migrated: true)
            // The node ended a connection for its receipts (S68): joins again, the node is not at fault.
            case "receipt_missing", "receipt_mismatch": scheduleReconnect(reason: reason, rejoin: true, migrated: true, excludeCurrent: false)
            case "replaced": Task { await self.close(reason: .replaced, error: nil) }
            case "kicked": Task { await self.close(reason: .kicked, error: nil) }
            default: Task { await self.close(reason: .tokenRevoked, error: .token(.revoked, detail: reason)) }
            }
        case .answer, .ack, .error, .unknown:
            break
        }
    }

    private func autoSubscribe(_ track: TrackInfo) {
        guard track.participantId != localParticipant?.participantId, subscribedTracks[track.trackId] == nil else { return }
        if wanted[track.trackId] == nil {
            switch options.autoSubscribe {
            case .all: break
            case .audio: if track.kind != .audio { return }
            case .none: return
            }
        }
        Task { try? await self.sendSubscribe(trackId: track.trackId) }
    }

    /// After a (re)connect: tracks again, explicit subscriptions matched by identity and source.
    private func restoreSubscriptions() {
        var restored: [String: Want] = [:]
        for (_, want) in wanted {
            guard let track = tracks.values.first(where: { participants[$0.participantId]?.identity == want.identity && $0.source == want.source })
            else { continue }
            restored[track.trackId] = want
        }
        wanted = restored
        for track in tracks.values { autoSubscribe(track) }
    }

    // MARK: Subscriptions

    /// Receives a track explicitly; `width`/`height` are the tile size (the node picks the layer).
    public func subscribe(trackId: String, width: Int? = nil, height: Int? = nil, maxSpatial: Int? = nil, maxTemporal: Int? = nil) async throws {
        guard let info = tracks[trackId], let identity = participants[info.participantId]?.identity else {
            throw BeamMediaError.service(code: "not_found", status: 404, detail: trackId, retryAfterMs: nil)
        }
        wanted[trackId] = Want(identity: identity, source: info.source, maxSpatial: maxSpatial, maxTemporal: maxTemporal, width: width, height: height)
        try await sendSubscribe(trackId: trackId)
    }

    public func unsubscribe(trackId: String) async throws {
        wanted.removeValue(forKey: trackId)
        try await command(.unsubscribe(trackId: trackId))
    }

    private func sendSubscribe(trackId: String) async throws {
        guard let info = tracks[trackId], let connection = subscriber else { throw BeamMediaError.closed }
        connection.indexSlots()
        let kind: RTCRtpMediaType = info.kind == .video ? .video : .audio
        var mid = connection.freeSlot(kind: kind)
        if mid == nil {
            try await renegotiate(connection, adding: kind, count: info.kind == .video ? 2 : 4)
            mid = connection.freeSlot(kind: kind)
        }
        guard let mid else { throw BeamMediaError.service(code: "no_slot", status: 409, detail: nil, retryAfterMs: nil) }
        connection.reserved.insert(mid)
        defer { connection.reserved.remove(mid) }
        let want = wanted[trackId]
        try await command(.subscribe(trackId: trackId, mid: mid, maxSpatial: want?.maxSpatial, maxTemporal: want?.maxTemporal,
                                     width: want?.width, height: want?.height))
    }

    /// Re-sends `subscribe` on the track's own slot with a new size or layer cap.
    func rebind(_ remote: RemoteTrack, maxSpatial: Int?, maxTemporal: Int?, width: Int?, height: Int?) async throws {
        if let identity = participants[remote.info.participantId]?.identity {
            wanted[remote.trackId] = Want(identity: identity, source: remote.info.source, maxSpatial: maxSpatial, maxTemporal: maxTemporal,
                                          width: width, height: height)
        }
        try await command(.subscribe(trackId: remote.trackId, mid: remote.mid, maxSpatial: maxSpatial, maxTemporal: maxTemporal,
                                     width: width, height: height))
    }

    /// More receive slots: a new offer over the event channel, answered by `answer` (S10).
    private func renegotiate(_ connection: SubscriberConnection, adding kind: RTCRtpMediaType, count: Int) async throws {
        addSlots(kind: kind, count: count, to: connection)
        let offer = try await connection.link.makeOffer(gatherTimeout: 0.25)
        let reply = try await connection.events.state.command(.offer(sdp: offer))
        guard case let .answer(_, sdp) = reply else { throw BeamMediaError.invalidResponse("renegotiation without answer") }
        try await connection.link.setAnswer(sdp)
        connection.indexSlots()
    }

    @discardableResult
    private func command(_ command: ClientCommand) async throws -> ServerEvent {
        guard let connection = subscriber else { throw BeamMediaError.closed }
        do {
            return try await connection.events.state.command(command)
        } catch let error as EventCommandError {
            throw BeamMediaError.service(code: error.code, status: 0, detail: error.detail, retryAfterMs: nil)
        }
    }

    // MARK: Publishing (section 8.5)

    /// The front camera at 720p, VP8 simulcast q/h/f (L1T3). Shares one WHIP resource with the
    /// microphone: publishing the second one later fills its reserved slot.
    @discardableResult
    public func publishCamera() async throws -> RTCVideoTrack {
        try MediaToken.authorize(claims, role: .publish, trackSource: TrackSource.camera.rawValue)
        let factory = PeerFactory.shared.factory
        let source = factory.videoSource()
        let capturer = RTCCameraVideoCapturer(delegate: source)
        try await startCapture(capturer)
        let track = factory.videoTrack(with: source, trackId: "camera-\(UUID().uuidString)")
        try await publishInCameraGroup(.camera, track: track, stop: { await capturer.stopCapture() })
        return track
    }

    @discardableResult
    public func publishMicrophone() async throws -> RTCAudioTrack {
        try MediaToken.authorize(claims, role: .publish, trackSource: TrackSource.microphone.rawValue)
        let factory = PeerFactory.shared.factory
        let source = factory.audioSource(with: RTCMediaConstraints(mandatoryConstraints: nil, optionalConstraints: nil))
        let track = factory.audioTrack(with: source, trackId: "microphone-\(UUID().uuidString)")
        try await publishInCameraGroup(.microphone, track: track, stop: nil)
        return track
    }

    private func publishInCameraGroup(_ source: TrackSource, track: RTCMediaStreamTrack, stop: (() async -> Void)?) async throws {
        if let group = publications.first(where: { $0.isCameraMicrophone }), let transceiver = group.transceivers[source] {
            transceiver.sender.track = track
            track.isEnabled = !muted.contains(source)
            group.tracks[source] = .some(track)
            let previous = group.stop
            group.stop = {
                await previous?()
                await stop?()
            }
            emit(.localPublished(source: source, track: track))
            return
        }
        // Both slots are reserved (when the token allows both) so the other source joins later
        // without renegotiation.
        var slots: [TrackSource: RTCMediaStreamTrack?] = [source: .some(track)]
        let other: TrackSource = source == .camera ? .microphone : .camera
        if (try? MediaToken.authorize(claims, role: .publish, trackSource: other.rawValue)) != nil { slots[other] = .some(nil) }
        let publication = Publication(group: .cameraMicrophone, tracks: slots)
        publication.stop = stop
        try await connect(publication)
        publications.append(publication)
        emit(.localPublished(source: source, track: track))
    }

    /// The screen. iOS: in-app capture through ReplayKit (this app's screen; a Broadcast Upload
    /// Extension can feed `publishTrack` instead). Screen audio is not captured in-app.
    @discardableResult
    public func publishScreen() async throws -> RTCVideoTrack {
        try MediaToken.authorize(claims, role: .publish, trackSource: TrackSource.screen.rawValue)
        #if os(iOS)
        let factory = PeerFactory.shared.factory
        let source = factory.videoSource(forScreenCast: true)
        let capturer = RTCVideoCapturer(delegate: source)
        let recorder = RPScreenRecorder.shared()
        try await recorder.startCapture { buffer, type, error in
            guard error == nil, type == .video, let pixels = CMSampleBufferGetImageBuffer(buffer) else { return }
            let time = CMTimeGetSeconds(CMSampleBufferGetPresentationTimeStamp(buffer))
            let frame = RTCVideoFrame(buffer: RTCCVPixelBuffer(pixelBuffer: pixels), rotation: ._0, timeStampNs: Int64(time * 1_000_000_000))
            source.capturer(capturer, didCapture: frame)
        }
        let track = factory.videoTrack(with: source, trackId: "screen-\(UUID().uuidString)")
        let publication = Publication(group: .screen, tracks: [.screen: .some(track)])
        publication.stop = { recorder.stopCapture(handler: nil) }
        try await connect(publication)
        publications.append(publication)
        emit(.localPublished(source: .screen, track: track))
        return track
        #else
        throw BeamMediaError.unsupported("screen capture: pass a screen track to publishTrack")
        #endif
    }

    /// Publishes any track the app produced (a Broadcast Upload Extension, a synthetic source)
    /// as its own WHIP resource.
    public func publishTrack(_ track: RTCMediaStreamTrack, source: TrackSource = .custom) async throws {
        try MediaToken.authorize(claims, role: .publish, trackSource: source.rawValue)
        let publication = Publication(group: .custom(track.trackId), tracks: [source: .some(track)])
        try await connect(publication)
        publications.append(publication)
        emit(.localPublished(source: source, track: track))
    }

    /// Stops publishing a source. Camera or microphone alone frees its slot; the group's WHIP
    /// resource ends when neither is sent.
    public func unpublish(_ source: TrackSource) async {
        guard let publication = publications.first(where: { $0.tracks[source] != nil }) else { return }
        if publication.isCameraMicrophone, publication.tracks.values.compactMap({ $0 }).count > 1 {
            publication.transceivers[source]?.sender.track = nil
            publication.tracks[source] = .some(nil)
            emit(.localUnpublished(source: source))
            return
        }
        publications.removeAll { $0 === publication }
        await publication.receipts?.finish()
        await closePublication(publication, deleteResource: true)
        await publication.stop?()
        for item in publication.sources where (publication.tracks[item] ?? nil) != nil || item == source {
            emit(.localUnpublished(source: item))
        }
    }

    private func startCapture(_ capturer: RTCCameraVideoCapturer) async throws {
        let devices = RTCCameraVideoCapturer.captureDevices()
        guard let device = devices.first(where: { $0.position == .front }) ?? devices.first else {
            throw BeamMediaError.unsupported("no camera")
        }
        let formats = RTCCameraVideoCapturer.supportedFormats(for: device)
        let format = formats.min { a, b in
            let da = CMVideoFormatDescriptionGetDimensions(a.formatDescription)
            let db = CMVideoFormatDescriptionGetDimensions(b.formatDescription)
            return abs(Int(da.width) - 1280) + abs(Int(da.height) - 720) < abs(Int(db.width) - 1280) + abs(Int(db.height) - 720)
        }
        guard let format else { throw BeamMediaError.unsupported("no camera format") }
        let fps = Int(format.videoSupportedFrameRateRanges.map(\.maxFrameRate).max() ?? 30)
        try await capturer.startCapture(with: device, format: format, fps: min(fps, 30))
    }

    /// One WHIP resource for a publication: send slots, codecs, frame encryptors, `Beam-Track-Sources`.
    private func connect(_ publication: Publication) async throws {
        guard let endpoint = join.rtc?.publish.sorted(by: { $0.rank < $1.rank }).first else {
            throw BeamMediaError.token(.roleForbidden, detail: "no publish endpoint for this token")
        }
        let link = try PeerLink(iceServers: await iceServers(for: endpoint.url), requireFrameEncryption: isE2EE)
        publication.link = link
        publication.transceivers.removeAll()
        publication.cryptors.removeAll()
        // Audio first, then video: a stable mid order for Beam-Track-Sources.
        // Audio or video from the track itself (a custom track may be either); a reserved slot
        // without a track takes its source's kind.
        func isVideo(_ source: TrackSource) -> Bool {
            if let track = publication.tracks[source] ?? nil { return track.kind == kRTCMediaStreamTrackKindVideo }
            return !Self.isAudio(source)
        }
        let ordered = publication.tracks.keys.sorted { !isVideo($0) && isVideo($1) }
        for source in ordered {
            let initConfig = RTCRtpTransceiverInit()
            initConfig.direction = .sendOnly
            initConfig.streamIds = ["beam-\(source.rawValue)"]
            let video = isVideo(source)
            if video {
                initConfig.sendEncodings = [("q", 4.0, 150_000), ("h", 2.0, 500_000), ("f", 1.0, 1_500_000)].map { rid, scale, bitrate in
                    let encoding = RTCRtpEncodingParameters()
                    encoding.rid = rid
                    encoding.scaleResolutionDownBy = NSNumber(value: scale)
                    encoding.maxBitrateBps = NSNumber(value: bitrate)
                    encoding.scalabilityMode = "L1T3"
                    return encoding
                }
            }
            let transceiver: RTCRtpTransceiver?
            if let track = publication.tracks[source] ?? nil {
                transceiver = link.pc.addTransceiver(with: track, init: initConfig)
            } else {
                transceiver = link.pc.addTransceiver(of: video ? .video : .audio, init: initConfig)
            }
            guard let transceiver else { throw BeamMediaError.transport("could not add the \(source.rawValue) slot") }
            if isE2EE {
                let kind = video ? kRTCMediaStreamTrackKindVideo : kRTCMediaStreamTrackKindAudio
                try? transceiver.setCodecPreferences(PeerFactory.shared.e2eeCodecs(kind: kind), error: ())
                guard let transformer = encryptor(for: source, video: video, publication: publication),
                      let cryptor = BeamFrameCryptor.attachEncryptor(toSender: transceiver.sender, transformer: transformer) else {
                    throw BeamMediaError.e2eeUnsupported
                }
                publication.cryptors.append(cryptor)
            }
            if muted.contains(source) { (publication.tracks[source] ?? nil)?.isEnabled = false }
            publication.transceivers[source] = transceiver
        }
        link.onIceState = { [weak self, weak publication] state in
            Task { @MainActor in
                guard let self, let publication else { return }
                self.publisherIceStateChanged(state, publication: publication)
            }
        }
        let offer = try await link.makeOffer()
        let mids = ordered.compactMap { source in publication.transceivers[source].map { (mid: $0.mid, source: source) } }
        let grant = receiptGrant()
        let resource = try await whip.post(endpoint: endpoint.url, offer: offer, token: token, trackSources: mids, receiptGrant: grant)
        publication.receipts?.stop()
        publication.receipts = bindReceipts(grant, endpoint: endpoint, resource: resource, link: link, inbound: false)
        try await link.setAnswer(resource.answer)
        publication.resource = resource
    }

    private static func isAudio(_ source: TrackSource) -> Bool { source == .microphone || source == .screenAudio || source == .music }

    private func encryptor(for source: TrackSource, video: Bool, publication: Publication) -> SFrameEncryptTransformer? {
        var trackId: String?
        if case let .custom(id) = publication.group { trackId = id }
        let key = EncryptorKey(source: source, video: video, trackId: trackId)
        if let existing = encryptors[key] { return existing }
        guard let keyRing, let created = SFrameEncryptTransformer(source: source, codec: video ? .vp8 : .opus, keyRing: keyRing) else { return nil }
        encryptors[key] = created
        return created
    }

    private func closePublication(_ publication: Publication, deleteResource: Bool) async {
        for cryptor in publication.cryptors { cryptor.detach() }
        publication.cryptors.removeAll()
        publication.receipts?.stop()
        publication.receipts = nil
        if deleteResource, let resource = publication.resource { await whip.delete(resource: resource, token: token) }
        publication.link?.close()
        publication.link = nil
        publication.resource = nil
    }

    /// Mutes or unmutes one of this client's sources (track disabled, and `mute` sent so
    /// subscribers get `track_muted`).
    public func mute(_ source: TrackSource, _ isMuted: Bool) async throws {
        if isMuted { muted.insert(source) } else { muted.remove(source) }
        for publication in publications { (publication.tracks[source] ?? nil)?.isEnabled = !isMuted }
        let own = tracks.values.filter { $0.participantId == localParticipant?.participantId && $0.source == source }
        for track in own { try await command(.mute(trackId: track.trackId, muted: isMuted)) }
    }

    public func isMuted(_ source: TrackSource) -> Bool { muted.contains(source) }

    // MARK: Activities (S65)

    /// Shows what this participant does with the media, for the others' consent badges: replaces
    /// the previous set (empty clears it). `recording` and `transcribing` are for bot participants
    /// only: the node refuses them for anyone else (`forbidden`).
    public func setActivities(_ activities: [ParticipantActivity]) async throws {
        guard let normalized = ParticipantActivity.normalized(activities) else {
            throw BeamMediaError.service(code: "invalid_request", status: 0,
                                         detail: "at most \(ParticipantActivity.maxCount) activities", retryAfterMs: nil)
        }
        try await command(.setActivities(normalized))
    }

    private func activitiesChanged(_ participant: Participant, previous: [ParticipantActivity]) {
        if Set(participant.activities) != Set(previous) { emit(.activitiesChanged(participant, previous: previous)) }
    }

    // MARK: Moderation (admin tokens)

    public func kick(_ participantId: String, reason: String? = nil) async throws {
        try MediaToken.authorize(claims, role: .admin, trackSource: nil)
        try await command(.kick(participantId: participantId, reason: reason))
    }

    public func muteParticipant(_ participantId: String, trackId: String? = nil) async throws {
        try MediaToken.authorize(claims, role: .admin, trackSource: nil)
        try await command(.muteParticipant(participantId: participantId, trackId: trackId))
    }

    // MARK: Reconnect (sections 8.4, 8.6)

    private func iceStateChanged(_ state: RTCIceConnectionState, connection: SubscriberConnection) {
        guard connection === subscriber else { return }
        switch state {
        case .failed:
            iceFailures += 1
            scheduleReconnect(reason: "ice_failed", rejoin: false)
        case .disconnected:
            connection.disconnectTask?.cancel()
            connection.disconnectTask = Task { @MainActor [weak self, weak connection] in
                try? await Task.sleep(nanoseconds: 3_000_000_000)
                if Task.isCancelled { return }
                if connection?.link.pc.iceConnectionState == .disconnected { self?.scheduleReconnect(reason: "ice_disconnected", rejoin: false) }
            }
        case .connected, .completed:
            connection.disconnectTask?.cancel()
        default:
            break
        }
    }

    private func publisherIceStateChanged(_ state: RTCIceConnectionState, publication: Publication) {
        guard self.state != .closed else { return }
        switch state {
        case .disconnected:
            // Like the subscriber: disconnected for 3 s counts as failed.
            publication.disconnectTask?.cancel()
            publication.disconnectTask = Task { @MainActor [weak self, weak publication] in
                try? await Task.sleep(nanoseconds: 3_000_000_000)
                guard !Task.isCancelled, let self, let publication, publication.link?.pc.iceConnectionState == .disconnected else { return }
                self.recoverPublication(publication)
            }
            return
        case .connected, .completed:
            publication.disconnectTask?.cancel()
            return
        case .failed:
            publication.disconnectTask?.cancel()
            recoverPublication(publication)
        default:
            return
        }
    }

    /// ICE restart of a WHIP resource, else a fresh resource with the same tracks and encryptors.
    /// At most one recovery per publication at a time (the 3 s timer and FAILED may both fire).
    private func recoverPublication(_ publication: Publication) {
        guard !publication.recovering, state != .closed else { return }
        publication.recovering = true
        Task { @MainActor in
            defer { publication.recovering = false }
            do {
                guard let link = publication.link, let resource = publication.resource else { return }
                try await link.restartIce(resource: resource, client: whip, token: token)
            } catch {
                // A fresh resource carrying the same tracks (and the same encryptors).
                await closePublication(publication, deleteResource: true)
                try? await connect(publication)
            }
        }
    }

    /// Opens a publication its node closed for its receipts (S68) again, alone: a new join, which excludes
    /// nothing (the node answered), and a fresh resource with the same tracks and encryptors.
    private func republish(_ publication: Publication) {
        // A running reconnect opens every publication again.
        guard !publication.recovering, reconnectTask == nil, state != .closed else { return }
        publication.recovering = true
        Task { @MainActor in
            defer { publication.recovering = false }
            do {
                let fresh = try await directory.join(token: token, transport: .rtc, rttHints: options.rttHints)
                guard reconnectTask == nil, state != .closed, publications.contains(where: { $0 === publication }) else { return }
                join = fresh
                await closePublication(publication, deleteResource: true)
                try await connect(publication)
                // Unpublished or left meanwhile: the new resource goes too.
                if state == .closed || !publications.contains(where: { $0 === publication }) {
                    await closePublication(publication, deleteResource: true)
                }
            } catch {
                if publications.contains(where: { $0 === publication }) {
                    scheduleReconnect(reason: "receipt_missing", rejoin: true, migrated: true, excludeCurrent: false)
                }
            }
        }
    }

    /// Forces a reconnect now (a new directory join, new connections).
    public func reconnect() {
        scheduleReconnect(reason: "manual", rejoin: true)
    }

    /// ICE restart first (same token, same node); otherwise a directory re-join excluding the
    /// failed node, a new WHEP connection made before the old one closes, new WHIP resources with
    /// the same tracks. Gives up after `reconnectTimeout` with `closed: connection_failed`.
    /// `excludeCurrent` false: the current node did not fail.
    func scheduleReconnect(reason: String, rejoin: Bool, migrated: Bool = false, excludeCurrent: Bool = true) {
        guard reconnectTask == nil, state != .closed else { return }
        setState(.reconnecting)
        emit(.reconnecting(reason: reason))
        reconnectTask = Task { @MainActor in
            defer { reconnectTask = nil }
            if !rejoin, let connection = subscriber, let resource = connection.resource {
                do {
                    try await connection.link.restartIce(resource: resource, client: whip, token: token)
                    setState(.connected)
                    emit(.reconnected(migrated: false))
                    return
                } catch {}
            }
            let deadline = Date().addingTimeInterval(options.reconnectTimeout)
            var attempt = 0
            while state != .closed, Date() < deadline {
                attempt += 1
                do {
                    try await rejoinAndReconnect(excludeCurrent: excludeCurrent)
                    setState(.connected)
                    emit(.reconnected(migrated: migrated))
                    return
                } catch let BeamMediaError.token(code, detail) {
                    guard code == .expired, tokenSource.canRefresh, let fresh = try? await tokenSource.resolve(.expired) else {
                        await close(reason: code == .expired ? .tokenExpired : .tokenRevoked, error: .token(code, detail: detail))
                        return
                    }
                    updateToken(fresh)
                    continue
                } catch let BeamMediaError.service(code, status, detail, retry) where code == "session_ended" || code == "session_not_found" {
                    await close(reason: .sessionEnded, error: .service(code: code, status: status, detail: detail, retryAfterMs: retry))
                    return
                } catch {
                    emit(.error(error as? BeamMediaError ?? .connectionFailed("\(error)")))
                }
                try? await Task.sleep(nanoseconds: UInt64(min(250 * (1 << min(attempt, 5)), 5_000)) * 1_000_000)
            }
            await close(reason: .connectionFailed, error: .connectionFailed(reason))
        }
    }

    private func rejoinAndReconnect(excludeCurrent: Bool) async throws {
        if excludeCurrent, let current = subscriber {
            let ice = current.link.pc.iceConnectionState
            excludedNodes.addFailed(current.nodeId, epoch: subscriberEpoch, connected: ice == .connected || ice == .completed)
        }
        if tokenSource.canRefresh, Int64(Date().timeIntervalSince1970) + 30 >= claims.exp, let fresh = try? await tokenSource.resolve(.rejoin) {
            updateToken(fresh)
        }
        join = try await directory.join(token: token, transport: .rtc, rttHints: options.rttHints, excludeNodeIds: excludedNodes.nodes,
                                        excludeEpoch: excludedNodes.epoch)
        let connection = try await openSubscriber()
        excludedNodes.removeAll()
        install(connection)
        for publication in publications {
            await closePublication(publication, deleteResource: true)
            try await connect(publication)
        }
    }

    /// Switches to a token of the same identity with another role (stage promotion, section 8.5):
    /// the WHEP connection and participant stay, publish endpoints come from a join with it.
    func adoptToken(_ newToken: String) async throws {
        let newClaims = try MediaToken.parseUnverified(newToken)
        guard newClaims.identity == claims.identity, newClaims.session == claims.session else {
            throw BeamMediaError.token(.claimsInvalid, detail: "a promotion token must keep the identity and session")
        }
        let fresh = try await directory.join(token: newToken, transport: .rtc, rttHints: options.rttHints)
        join.rtc?.publish = fresh.rtc?.publish ?? []
        join.role = fresh.role
        // Connections opened from now on present the new token, with its grant.
        join.receipts = fresh.receipts
        claims = newClaims
        updateToken(newToken)
    }

    /// Replaces the token (for example before it expires); later joins and keys use it.
    public func updateToken(_ token: String) {
        self.token = token
        if let parsed = try? MediaToken.parseUnverified(token), parsed.identity == claims.identity { claims = parsed }
        keyRing?.updateToken(token)
        beacons?.updateToken(token)
    }

    // MARK: Beacons (section 9.7) and e2ee errors

    private struct StatsSnapshot {
        var bytes: Int64 = 0
        var framesDecoded: Int64 = 0
        var framesDropped: Int64 = 0
        var packetsLost: Int64 = 0
        var packetsReceived: Int64 = 0
    }

    private func startBeacons() {
        let reporter = BeaconReporter(beacon: join.beacon, token: token, session: options.urlSession)
        beacons = reporter
        reporter.start { [weak self] start, end in
            await self?.sampleBeacon(start: start, end: end)
        }
    }

    private func sampleBeacon(start: Int64, end: Int64) async -> QoEBeacon? {
        guard let connection = subscriber else { return nil }
        let report = await withCheckedContinuation { (continuation: CheckedContinuation<RTCStatisticsReport, Never>) in
            connection.link.pc.statistics { continuation.resume(returning: $0) }
        }
        var now = StatsSnapshot()
        var rtt: Double?
        var jitter: Double?
        for stats in report.statistics.values {
            let values = stats.values
            func int(_ key: String) -> Int64 { (values[key] as? NSNumber)?.int64Value ?? 0 }
            switch stats.type {
            case "inbound-rtp":
                now.bytes += int("bytesReceived")
                now.framesDecoded += int("framesDecoded")
                now.framesDropped += int("framesDropped")
                now.packetsLost += int("packetsLost")
                now.packetsReceived += int("packetsReceived")
                if let value = (values["jitter"] as? NSNumber)?.doubleValue { jitter = max(jitter ?? 0, value) }
            case "candidate-pair":
                if (values["nominated"] as? NSNumber)?.boolValue == true, let value = (values["currentRoundTripTime"] as? NSNumber)?.doubleValue {
                    rtt = value
                }
            default: break
            }
        }
        // Counters restart with each new connection.
        let previous = now.bytes < lastStats.bytes ? StatsSnapshot() : lastStats
        lastStats = now
        var beacon = QoEBeacon(sessionId: join.sessionId, nodeId: connection.nodeId, transport: "rtc", periodStartMs: start, periodEndMs: end)
        beacon.bytesReceived = max(0, now.bytes - previous.bytes)
        beacon.mediaMs = end - start
        beacon.rttMs = rtt.map { Int($0 * 1000) }
        beacon.jitterMs = jitter.map { Int($0 * 1000) }
        let lost = max(0, now.packetsLost - previous.packetsLost)
        let received = max(0, now.packetsReceived - previous.packetsReceived)
        beacon.packetLossPpm = lost + received > 0 ? Int(lost * 1_000_000 / (lost + received)) : nil
        beacon.framesDecoded = max(0, now.framesDecoded - previous.framesDecoded)
        beacon.framesDropped = max(0, now.framesDropped - previous.framesDropped)
        beacon.bitrateBps = end > start ? beacon.bytesReceived * 8_000 / (end - start) : nil
        var reasons: [String: Int] = [:]
        for decryptor in connection.decryptors {
            for (reason, count) in decryptor.takeReasons() { reasons[reason, default: 0] += count }
        }
        // kid_limit (the receiver's KIDs and tombstones are full, section 7.5) has its own code, and
        // so has replay: a frame seen already (the session's receivers outlive connections, so the
        // overlap of the old and the new connection during a reconnect delivers some frames twice)
        // is never a decrypt failure.
        let kidLimit = reasons[SFrameErrorCode.kidLimit.rawValue] ?? 0
        let replay = reasons[SFrameErrorCode.replay.rawValue] ?? 0
        let dropped = reasons.values.reduce(0, +) - kidLimit - replay
        if dropped > 0 {
            beacon.errors.append(.init(code: "sframe_decrypt_failed", count: dropped))
        }
        if kidLimit > 0 {
            beacon.errors.append(.init(code: "sframe_kid_limit", count: kidLimit))
        }
        if replay > 0 {
            beacon.errors.append(.init(code: "sframe_replay", count: replay))
        }
        if !reasons.isEmpty { emit(.e2eeErrors(reasons)) }
        if iceFailures > 0 {
            beacon.errors.append(.init(code: "ice_failed", count: iceFailures))
            iceFailures = 0
        }
        return beacon
    }

    // MARK: Leave

    /// Leaves the session: WHIP and WHEP resources deleted, captures, keys and beacons stopped.
    public func leave() async {
        if state != .closed { await signLast() }
        await close(reason: .left, error: nil)
    }

    func close(reason: CloseReason, error: BeamMediaError?) async {
        guard state != .closed else { return }
        setState(.closed)
        reconnectTask?.cancel()
        beacons?.stop()
        keyRing?.close()
        for publication in publications {
            await closePublication(publication, deleteResource: true)
            await publication.stop?()
        }
        publications.removeAll()
        if let connection = subscriber {
            connection.close()
            if let resource = connection.resource { await whip.delete(resource: resource, token: token) }
        }
        subscriber = nil
        for remote in subscribedTracks.values { emit(.trackUnsubscribed(remote)) }
        subscribedTracks.removeAll()
        if let error { emit(.error(error)) }
        emit(.closed(reason: reason, error: error))
        for continuation in listeners.values { continuation.finish() }
        listeners.removeAll()
    }
}

/// One WHEP connection: peer connection, event channel, receive slots and decryptors.
@MainActor
final class SubscriberConnection {
    let link: PeerLink
    let events: EventDataChannel
    let nodeId: String
    /// The WHEP endpoint URL: its host names the Worker serving the node (S56).
    let endpoint: URL
    var resource: WhipClient.Resource?
    var receipts: RtcReceipts?
    var pending: [RTCRtpTransceiver] = []
    var slots: [String: RTCRtpTransceiver] = [:]
    var slotTrack: [String: String] = [:]
    var reserved: Set<String> = []
    var decryptors: [SFrameDecryptTransformer] = []
    var cryptors: [BeamFrameCryptor] = []
    var welcome: ServerEvent?
    var installed = false
    var buffered: [ServerEvent] = []
    var disconnectTask: Task<Void, Never>?
    private var welcomeWaiter: CheckedContinuation<Void, Error>?

    init(link: PeerLink, events: EventDataChannel, nodeId: String, endpoint: URL) {
        self.link = link
        self.events = events
        self.nodeId = nodeId
        self.endpoint = endpoint
    }

    /// Mids exist once the local description is set.
    func indexSlots() {
        for transceiver in pending where !transceiver.mid.isEmpty { slots[transceiver.mid] = transceiver }
        pending.removeAll { !$0.mid.isEmpty }
    }

    func freeSlot(kind: RTCRtpMediaType) -> String? {
        slots.filter { $0.value.mediaType == kind && slotTrack[$0.key] == nil && !reserved.contains($0.key) }.keys.sorted().first
    }

    func waitForWelcome(timeout: TimeInterval) async throws {
        if welcome != nil { return }
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            welcomeWaiter = continuation
            Task { @MainActor [weak self] in
                try? await Task.sleep(nanoseconds: UInt64(timeout * 1_000_000_000))
                self?.resumeWelcome(BeamMediaError.timeout("no welcome on \(MediaEvents.channelLabel)"))
            }
        }
    }

    func resumeWelcome(_ error: Error?) {
        guard let waiter = welcomeWaiter else { return }
        welcomeWaiter = nil
        if let error { waiter.resume(throwing: error) } else { waiter.resume() }
    }

    func close() {
        receipts?.stop()
        disconnectTask?.cancel()
        for cryptor in cryptors { cryptor.detach() }
        events.state.failAll(BeamMediaError.closed)
        link.close()
        resumeWelcome(BeamMediaError.closed)
    }
}
