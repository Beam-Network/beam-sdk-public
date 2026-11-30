package network.beam.media

import android.content.Context
import android.os.SystemClock
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeoutOrNull
import network.beam.media.contracts.BeamMediaException
import network.beam.media.contracts.ConnectedClock
import network.beam.media.contracts.EventChannelState
import network.beam.media.contracts.IceServerInfo
import network.beam.media.contracts.RtcStreamReading
import network.beam.media.contracts.SdpFragment
import network.beam.media.contracts.WhipClient
import org.webrtc.CryptoOptions
import org.webrtc.DataChannel
import org.webrtc.DefaultVideoDecoderFactory
import org.webrtc.DefaultVideoEncoderFactory
import org.webrtc.EglBase
import org.webrtc.IceCandidate
import org.webrtc.MediaConstraints
import org.webrtc.MediaStream
import org.webrtc.MediaStreamTrack
import org.webrtc.PeerConnection
import org.webrtc.PeerConnectionFactory
import org.webrtc.RTCStatsReport
import org.webrtc.RtpCapabilities
import org.webrtc.SdpObserver
import org.webrtc.SessionDescription
import java.nio.ByteBuffer
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/** The shared libwebrtc factory (VP8 simulcast through libvpx's simulcast encoder) and EGL context. */
object PeerFactory {
    @Volatile private var instance: PeerConnectionFactory? = null
    /** The EGL context to initialise renderers with (`SurfaceViewRenderer.init(eglBase.eglBaseContext, null)`). */
    val eglBase: EglBase by lazy { EglBase.create() }

    fun get(context: Context): PeerConnectionFactory = instance ?: synchronized(this) {
        instance ?: run {
            PeerConnectionFactory.initialize(PeerConnectionFactory.InitializationOptions.builder(context.applicationContext).createInitializationOptions())
            PeerConnectionFactory.builder()
                .setVideoEncoderFactory(DefaultVideoEncoderFactory(eglBase.eglBaseContext, true, true))
                .setVideoDecoderFactory(DefaultVideoDecoderFactory(eglBase.eglBaseContext))
                .createPeerConnectionFactory()
                .also { instance = it }
        }
    }

    /** Codecs kept in e2ee sessions: Opus audio, VP8 video (section 7.4), plus RTX. */
    fun e2eeCodecs(factory: PeerConnectionFactory, type: MediaStreamTrack.MediaType, send: Boolean): List<RtpCapabilities.CodecCapability> {
        val keep = if (type == MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO) setOf("opus") else setOf("vp8", "rtx")
        val capabilities = if (send) factory.getRtpSenderCapabilities(type) else factory.getRtpReceiverCapabilities(type)
        return capabilities.codecs.filter { it.name.lowercase() in keep }
    }
}

/** One RTCPeerConnection for a WHIP or WHEP resource: offer with gathered candidates, answer, ICE restart. */
class PeerLink(factory: PeerConnectionFactory, iceServers: List<IceServerInfo>, requireFrameEncryption: Boolean) {
    private var gathering = CompletableDeferred<Unit>()
    var remoteAnswer: String? = null
        private set
    var onIceState: ((PeerConnection.IceConnectionState) -> Unit)? = null
    /** The time this connection was connected, for its receipts (S68); the clock runs while the device sleeps. */
    val connectedClock = ConnectedClock { SystemClock.elapsedRealtime() }
    /** Rewrites every local offer before it is set (stereo receive slots, S64). */
    var offerTransform: ((String) -> String)? = null

    private val observer = object : PeerConnection.Observer {
        override fun onSignalingChange(state: PeerConnection.SignalingState) {}
        override fun onIceConnectionChange(state: PeerConnection.IceConnectionState) { onIceState?.invoke(state) }
        override fun onConnectionChange(state: PeerConnection.PeerConnectionState) { connectedClock.set(state == PeerConnection.PeerConnectionState.CONNECTED) }
        override fun onIceConnectionReceivingChange(receiving: Boolean) {}
        override fun onIceGatheringChange(state: PeerConnection.IceGatheringState) {
            if (state == PeerConnection.IceGatheringState.COMPLETE) gathering.complete(Unit)
        }
        override fun onIceCandidate(candidate: IceCandidate) {}
        override fun onIceCandidatesRemoved(candidates: Array<out IceCandidate>) {}
        override fun onAddStream(stream: MediaStream) {}
        override fun onRemoveStream(stream: MediaStream) {}
        override fun onDataChannel(channel: DataChannel) {}
        override fun onRenegotiationNeeded() {}
    }

    val pc: PeerConnection

    init {
        val config = PeerConnection.RTCConfiguration(iceServers.map { server ->
            val builder = PeerConnection.IceServer.builder(server.urls)
            server.username?.let { builder.setUsername(it) }
            server.credential?.let { builder.setPassword(it) }
            builder.createIceServer()
        })
        config.sdpSemantics = PeerConnection.SdpSemantics.UNIFIED_PLAN
        config.bundlePolicy = PeerConnection.BundlePolicy.MAXBUNDLE
        config.rtcpMuxPolicy = PeerConnection.RtcpMuxPolicy.REQUIRE
        config.continualGatheringPolicy = PeerConnection.ContinualGatheringPolicy.GATHER_ONCE
        config.cryptoOptions = CryptoOptions.builder()
            .setEnableGcmCryptoSuites(true)
            .setEnableAes128Sha1_32CryptoCipher(false)
            .setEnableEncryptedRtpHeaderExtensions(false)
            .setRequireFrameEncryption(requireFrameEncryption)
            .createCryptoOptions()
        pc = factory.createPeerConnection(config, observer) ?: throw BeamMediaException.Network("could not create a peer connection")
    }

    /** Creates the offer, sets it locally, waits for gathering (bounded) and returns the local SDP. */
    suspend fun makeOffer(iceRestart: Boolean = false, gatherTimeoutMs: Long = 3_000): String {
        gathering = CompletableDeferred()
        val constraints = MediaConstraints().apply { if (iceRestart) mandatory.add(MediaConstraints.KeyValuePair("IceRestart", "true")) }
        val offer = suspendCancellableCoroutine<SessionDescription> { continuation ->
            pc.createOffer(object : SdpObserver {
                override fun onCreateSuccess(sdp: SessionDescription) = continuation.resume(sdp)
                override fun onCreateFailure(error: String?) = continuation.resumeWithException(BeamMediaException.Network("createOffer: $error"))
                override fun onSetSuccess() {}
                override fun onSetFailure(error: String?) {}
            }, constraints)
        }
        val description = offerTransform?.let { SessionDescription(SessionDescription.Type.OFFER, it(offer.description)) } ?: offer
        setDescription(description, local = true)
        withTimeoutOrNull(gatherTimeoutMs) { gathering.await() }
        return pc.localDescription?.description ?: offer.description
    }

    suspend fun setAnswer(sdp: String) {
        setDescription(SessionDescription(SessionDescription.Type.ANSWER, sdp), local = false)
        remoteAnswer = sdp
    }

    private suspend fun setDescription(description: SessionDescription, local: Boolean) = suspendCancellableCoroutine<Unit> { continuation ->
        val callback = object : SdpObserver {
            override fun onCreateSuccess(sdp: SessionDescription) {}
            override fun onCreateFailure(error: String?) {}
            override fun onSetSuccess() = continuation.resume(Unit)
            override fun onSetFailure(error: String?) = continuation.resumeWithException(BeamMediaException.Network("setDescription: $error"))
        }
        if (local) pc.setLocalDescription(callback, description) else pc.setRemoteDescription(callback, description)
    }

    /** ICE restart over WHIP/WHEP (section 8.6): PATCH with new credentials, node fragment applied. */
    suspend fun restartIce(resource: WhipClient.Resource, client: WhipClient, token: String) {
        val previous = remoteAnswer ?: throw BeamMediaException.Network("no answer to restart")
        pc.restartIce()
        val offer = makeOffer(iceRestart = true)
        val credentials = SdpFragment.credentials(offer) ?: throw BeamMediaException.Network("offer without ICE credentials")
        val candidates = SdpFragment.lines(offer).filter { it.startsWith("a=candidate:") }
        val fragment = SdpFragment.make(credentials, SdpFragment.firstMid(offer), candidates, endOfCandidates = true)
        val answer = client.patch(resource, fragment, token, iceRestart = true) ?: throw BeamMediaException.Network("ICE restart without a fragment")
        setAnswer(SdpFragment.apply(answer, previous))
    }

    suspend fun stats(): RTCStatsReport = suspendCancellableCoroutine { continuation -> pc.getStats { continuation.resume(it) } }

    /** The RTP streams of the statistics, as a receipt counts them (11.7): what it received ([inbound]) or sent. */
    suspend fun mediaStreams(inbound: Boolean): List<RtcStreamReading> {
        val type = if (inbound) "inbound-rtp" else "outbound-rtp"
        val suffix = if (inbound) "Received" else "Sent"
        return stats().statsMap.values.filter { it.type == type }.map { stats ->
            fun long(key: String) = (stats.members[key] as? Number)?.toLong()
            RtcStreamReading(
                // The SSRC too: a slot's statistics may keep their id across a new stream.
                id = "${stats.id} ${long("ssrc")}", bytes = long("bytes$suffix") ?: 0,
                // Without header bytes, at least the fixed header of every packet.
                headerBytes = long("headerBytes$suffix") ?: (12 * (long("packets$suffix") ?: 0)),
                retransmittedBytes = long("retransmittedBytes$suffix") ?: 0, fecBytes = long("fecBytes$suffix") ?: 0,
            )
        }
    }

    fun close() {
        pc.close()
        pc.dispose()
    }
}

/** Bridges a DataChannel to an EventChannelState. */
class EventDataChannel(val channel: DataChannel) {
    val state = EventChannelState { text ->
        channel.state() == DataChannel.State.OPEN && channel.send(DataChannel.Buffer(ByteBuffer.wrap(text.toByteArray(Charsets.UTF_8)), false))
    }

    init {
        channel.registerObserver(object : DataChannel.Observer {
            override fun onBufferedAmountChange(previousAmount: Long) {}
            override fun onStateChange() {
                if (channel.state() == DataChannel.State.CLOSED) state.failAll(BeamMediaException.Network("event channel closed"))
            }
            override fun onMessage(buffer: DataChannel.Buffer) {
                if (buffer.binary) return
                val bytes = ByteArray(buffer.data.remaining())
                buffer.data.get(bytes)
                state.receive(String(bytes, Charsets.UTF_8))
            }
        })
    }

    fun close() {
        channel.unregisterObserver()
        channel.close()
    }
}
