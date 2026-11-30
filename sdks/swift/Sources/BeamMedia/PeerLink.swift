import BeamMediaCore
import Foundation
import WebRTC

/// The shared libwebrtc factory: VP8 simulcast-capable encoders, default decoders.
final class PeerFactory: @unchecked Sendable {
    static let shared = PeerFactory()
    let factory: RTCPeerConnectionFactory

    private init() {
        RTCInitializeSSL()
        let encoders = RTCVideoEncoderFactorySimulcast(primary: RTCDefaultVideoEncoderFactory(), fallback: RTCDefaultVideoEncoderFactory())
        factory = RTCPeerConnectionFactory(encoderFactory: encoders, decoderFactory: RTCDefaultVideoDecoderFactory())
    }

    /// Codec capabilities kept in e2ee sessions: Opus audio, VP8 video (section 7.4), plus RTX.
    func e2eeCodecs(kind: String) -> [RTCRtpCodecCapability] {
        let keep: Set<String> = kind == kRTCMediaStreamTrackKindAudio ? ["opus"] : ["vp8", "rtx"]
        return factory.rtpSenderCapabilities(forKind: kind).codecs.filter { keep.contains($0.name.lowercased()) }
    }

    func e2eeReceiveCodecs(kind: String) -> [RTCRtpCodecCapability] {
        let keep: Set<String> = kind == kRTCMediaStreamTrackKindAudio ? ["opus"] : ["vp8", "rtx"]
        return factory.rtpReceiverCapabilities(forKind: kind).codecs.filter { keep.contains($0.name.lowercased()) }
    }
}

/// One RTCPeerConnection used for a WHIP or WHEP resource: offer with gathered candidates (no
/// trickle on the first POST), answer, ICE restart through a PATCH fragment, state callbacks.
final class PeerLink: NSObject, RTCPeerConnectionDelegate, @unchecked Sendable {
    let pc: RTCPeerConnection
    private let lock = NSLock()
    private var gatheringWaiters: [CheckedContinuation<Void, Never>] = []
    private var gatheringComplete = false
    private(set) var remoteAnswer: String?

    /// Rewrites every local offer before it is set (stereo receive slots, S64).
    var offerTransform: ((String) -> String)?
    var onIceState: ((RTCIceConnectionState) -> Void)?
    /// The time this connection was connected, for its receipts (S68).
    let connectedClock = ConnectedClock()
    var onDataChannel: ((RTCDataChannel) -> Void)?

    init(iceServers: [IceServerInfo], requireFrameEncryption: Bool) throws {
        let config = RTCConfiguration()
        config.sdpSemantics = .unifiedPlan
        config.bundlePolicy = .maxBundle
        config.rtcpMuxPolicy = .require
        config.continualGatheringPolicy = .gatherOnce
        config.iceServers = iceServers.map { server in
            RTCIceServer(urlStrings: server.urls, username: server.username, credential: server.credential)
        }
        config.cryptoOptions = RTCCryptoOptions(srtpEnableGcmCryptoSuites: true, srtpPreferGcmCryptoSuites: true,
                                                srtpEnableAes128Sha1_32CryptoCipher: false, srtpEnableAes128Sha1_80CryptoCipher: true,
                                                srtpEnableEncryptedRtpHeaderExtensions: false,
                                                sframeRequireFrameEncryption: requireFrameEncryption)
        let constraints = RTCMediaConstraints(mandatoryConstraints: nil, optionalConstraints: nil)
        let proxy = DelegateProxy()
        guard let pc = PeerFactory.shared.factory.peerConnection(with: config, constraints: constraints, delegate: proxy) else {
            throw BeamMediaError.transport("could not create a peer connection")
        }
        self.pc = pc
        super.init()
        proxy.target = self
        self.proxy = proxy
    }

    private var proxy: DelegateProxy?

    /// Creates the offer, sets it locally, waits for candidate gathering (bounded) and returns
    /// the local SDP with its candidates.
    func makeOffer(iceRestart: Bool = false, gatherTimeout: TimeInterval = 3) async throws -> String {
        lock.locked { gatheringComplete = false }
        let constraints = RTCMediaConstraints(mandatoryConstraints: iceRestart ? ["IceRestart": "true"] : nil, optionalConstraints: nil)
        var offer = try await pc.offer(for: constraints)
        if let offerTransform { offer = RTCSessionDescription(type: .offer, sdp: offerTransform(offer.sdp)) }
        try await pc.setLocalDescription(offer)
        await waitForGathering(timeout: gatherTimeout)
        return pc.localDescription?.sdp ?? offer.sdp
    }

    func setAnswer(_ sdp: String) async throws {
        try await pc.setRemoteDescription(RTCSessionDescription(type: .answer, sdp: sdp))
        remoteAnswer = sdp
    }

    /// ICE restart over WHIP/WHEP (section 8.6): new local credentials sent as a PATCH fragment,
    /// the node's fragment applied to the previous answer.
    func restartIce(resource: WhipClient.Resource, client: WhipClient, token: String) async throws {
        guard let previous = remoteAnswer else { throw BeamMediaError.transport("no answer to restart") }
        pc.restartIce()
        let offer = try await makeOffer(iceRestart: true)
        guard let credentials = SDPFragment.credentials(in: offer) else { throw BeamMediaError.transport("offer without ICE credentials") }
        let candidates = SDPFragment.lines(offer).filter { $0.hasPrefix("a=candidate:") }
        let fragment = SDPFragment.make(credentials: credentials, mid: SDPFragment.firstMid(in: offer), candidates: candidates, endOfCandidates: true)
        guard let answerFragment = try await client.patch(resource: resource, fragment: fragment, token: token, iceRestart: true) else {
            throw BeamMediaError.transport("ICE restart answered without a fragment")
        }
        try await setAnswer(SDPFragment.apply(fragment: answerFragment, to: previous))
    }

    func close() {
        pc.close()
        proxy?.target = nil
    }

    /// The RTP streams of the connection's statistics, as a receipt counts them (11.7): what it received
    /// (`inbound`) or sent.
    func mediaStreams(inbound: Bool) async -> [RtcStreamReading] {
        let report = await withCheckedContinuation { (continuation: CheckedContinuation<RTCStatisticsReport, Never>) in
            pc.statistics { continuation.resume(returning: $0) }
        }
        let suffix = inbound ? "Received" : "Sent"
        return report.statistics.values.filter { $0.type == (inbound ? "inbound-rtp" : "outbound-rtp") }.map { stats in
            func int(_ key: String) -> Int64? { (stats.values[key] as? NSNumber)?.int64Value }
            return RtcStreamReading(
                // The SSRC too: a slot's statistics may keep their id across a new stream.
                id: "\(stats.id) \(int("ssrc") ?? 0)", bytes: int("bytes\(suffix)") ?? 0,
                // Without header bytes, at least the fixed header of every packet.
                headerBytes: int("headerBytes\(suffix)") ?? 12 * (int("packets\(suffix)") ?? 0),
                retransmittedBytes: int("retransmittedBytes\(suffix)") ?? 0, fecBytes: int("fecBytes\(suffix)") ?? 0)
        }
    }

    private func waitForGathering(timeout: TimeInterval) async {
        await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
            lock.lock()
            if gatheringComplete || pc.iceGatheringState == .complete {
                lock.unlock()
                continuation.resume()
                return
            }
            gatheringWaiters.append(continuation)
            lock.unlock()
            DispatchQueue.global().asyncAfter(deadline: .now() + timeout) { [weak self] in self?.finishGathering() }
        }
    }

    private func finishGathering() {
        lock.lock()
        gatheringComplete = true
        let waiters = gatheringWaiters
        gatheringWaiters.removeAll()
        lock.unlock()
        for waiter in waiters { waiter.resume() }
    }

    // MARK: RTCPeerConnectionDelegate (through DelegateProxy, which breaks the retain cycle)

    func peerConnection(_ peerConnection: RTCPeerConnection, didChange stateChanged: RTCSignalingState) {}
    func peerConnection(_ peerConnection: RTCPeerConnection, didAdd stream: RTCMediaStream) {}
    func peerConnection(_ peerConnection: RTCPeerConnection, didRemove stream: RTCMediaStream) {}
    func peerConnectionShouldNegotiate(_ peerConnection: RTCPeerConnection) {}
    func peerConnection(_ peerConnection: RTCPeerConnection, didChange newState: RTCIceConnectionState) { onIceState?(newState) }
    func peerConnection(_ peerConnection: RTCPeerConnection, didChange newState: RTCIceGatheringState) {
        if newState == .complete { finishGathering() }
    }
    func peerConnection(_ peerConnection: RTCPeerConnection, didChange newState: RTCPeerConnectionState) { connectedClock.set(newState == .connected) }
    func peerConnection(_ peerConnection: RTCPeerConnection, didGenerate candidate: RTCIceCandidate) {}
    func peerConnection(_ peerConnection: RTCPeerConnection, didRemove candidates: [RTCIceCandidate]) {}
    func peerConnection(_ peerConnection: RTCPeerConnection, didOpen dataChannel: RTCDataChannel) { onDataChannel?(dataChannel) }
}

private final class DelegateProxy: NSObject, RTCPeerConnectionDelegate {
    weak var target: PeerLink?
    func peerConnection(_ p: RTCPeerConnection, didChange s: RTCSignalingState) { target?.peerConnection(p, didChange: s) }
    func peerConnection(_ p: RTCPeerConnection, didAdd s: RTCMediaStream) {}
    func peerConnection(_ p: RTCPeerConnection, didRemove s: RTCMediaStream) {}
    func peerConnectionShouldNegotiate(_ p: RTCPeerConnection) {}
    func peerConnection(_ p: RTCPeerConnection, didChange s: RTCIceConnectionState) { target?.peerConnection(p, didChange: s) }
    func peerConnection(_ p: RTCPeerConnection, didChange s: RTCIceGatheringState) { target?.peerConnection(p, didChange: s) }
    func peerConnection(_ p: RTCPeerConnection, didChange s: RTCPeerConnectionState) { target?.peerConnection(p, didChange: s) }
    func peerConnection(_ p: RTCPeerConnection, didGenerate c: RTCIceCandidate) {}
    func peerConnection(_ p: RTCPeerConnection, didRemove c: [RTCIceCandidate]) {}
    func peerConnection(_ p: RTCPeerConnection, didOpen d: RTCDataChannel) { target?.peerConnection(p, didOpen: d) }
}

/// Bridges an RTCDataChannel to an EventChannelState.
final class EventDataChannel: NSObject, RTCDataChannelDelegate, @unchecked Sendable {
    let channel: RTCDataChannel
    let state: EventChannelState
    var onOpen: (() -> Void)?
    var onClose: (() -> Void)?

    init(channel: RTCDataChannel) {
        self.channel = channel
        state = EventChannelState(send: { [weak channel] text in
            guard let channel, channel.readyState == .open else { return false }
            return channel.sendData(RTCDataBuffer(data: Data(text.utf8), isBinary: false))
        })
        super.init()
        channel.delegate = self
    }

    func dataChannelDidChangeState(_ dataChannel: RTCDataChannel) {
        switch dataChannel.readyState {
        case .open: onOpen?()
        case .closed:
            state.failAll(BeamMediaError.transport("event channel closed"))
            onClose?()
        default: break
        }
    }

    func dataChannel(_ dataChannel: RTCDataChannel, didReceiveMessageWith buffer: RTCDataBuffer) {
        guard !buffer.isBinary, let text = String(data: buffer.data, encoding: .utf8) else { return }
        state.receive(text)
    }
}
