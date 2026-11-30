package network.beam.media

import android.content.Context
import android.content.Intent
import android.media.projection.MediaProjection
import android.os.SystemClock
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import network.beam.media.contracts.ActiveSpeaker
import network.beam.media.contracts.BeaconReporter
import network.beam.media.contracts.BeamMediaException
import network.beam.media.contracts.ClientCommand
import network.beam.media.contracts.ClosedConnection
import network.beam.media.contracts.EventCommandException
import network.beam.media.contracts.IceServerInfo
import network.beam.media.contracts.JoinEndpoint
import network.beam.media.contracts.JoinResponse
import network.beam.media.contracts.MediaDirectory
import network.beam.media.contracts.MediaEvents
import network.beam.media.contracts.MediaKeyRing
import network.beam.media.contracts.MediaProtection
import network.beam.media.contracts.MediaToken
import network.beam.media.contracts.MediaTokenClaims
import network.beam.media.contracts.MediaTokenErrorCode
import network.beam.media.contracts.MediaTokenRole
import network.beam.media.contracts.MediaTransport
import network.beam.media.contracts.NodeExclusions
import network.beam.media.contracts.OpusSdp
import network.beam.media.contracts.Participant
import network.beam.media.contracts.ParticipantActivity
import network.beam.media.contracts.QoeBeacon
import network.beam.media.contracts.ReceiptGrant
import network.beam.media.contracts.ReceiptKey
import network.beam.media.contracts.RtcReceipts
import network.beam.media.contracts.SFrame
import network.beam.media.contracts.SFrameCodec
import network.beam.media.contracts.SFrameErrorCode
import network.beam.media.contracts.ServerEvent
import network.beam.media.contracts.TokenRequestReason
import network.beam.media.contracts.TokenSource
import network.beam.media.contracts.TrackInfo
import network.beam.media.contracts.TrackSource
import network.beam.media.contracts.WhipClient
import org.webrtc.Camera2Enumerator
import org.webrtc.CameraVideoCapturer
import org.webrtc.DataChannel
import org.webrtc.MediaConstraints
import org.webrtc.MediaStreamTrack
import org.webrtc.PeerConnection
import org.webrtc.RtpParameters
import org.webrtc.RtpTransceiver
import org.webrtc.ScreenCapturerAndroid
import org.webrtc.SurfaceTextureHelper
import org.webrtc.VideoCapturer
import org.webrtc.VideoSink
import org.webrtc.VideoTrack

enum class SessionState { CONNECTING, CONNECTED, RECONNECTING, CLOSED }

enum class CloseReason(val wire: String) {
    LEFT("left"), KICKED("kicked"), REPLACED("replaced"), TOKEN_REVOKED("token_revoked"), TOKEN_EXPIRED("token_expired"),
    SESSION_ENDED("session_ended"), CONNECTION_FAILED("connection_failed"), ERROR("error")
}

/** Session events (the browser SDK's names: `state.changed` is [StateChanged], `track.subscribed` is [TrackSubscribed], …). */
sealed class MediaSessionEvent {
    data class StateChanged(val state: SessionState) : MediaSessionEvent()
    data class Reconnecting(val reason: String) : MediaSessionEvent()
    data class Reconnected(val migrated: Boolean) : MediaSessionEvent()
    data class Closed(val reason: CloseReason, val error: BeamMediaException?) : MediaSessionEvent()
    data class ParticipantJoined(val participant: Participant) : MediaSessionEvent()
    data class ParticipantUpdated(val participant: Participant) : MediaSessionEvent()
    /** A participant's activities changed (S65), also on join when it has some: show a consent badge. */
    data class ActivitiesChanged(val participant: Participant, val previous: List<ParticipantActivity>) : MediaSessionEvent()
    data class ParticipantLeft(val participant: Participant, val reason: String) : MediaSessionEvent()
    data class TrackPublished(val track: TrackInfo) : MediaSessionEvent()
    data class TrackUnpublished(val track: TrackInfo) : MediaSessionEvent()
    data class TrackMuted(val track: TrackInfo) : MediaSessionEvent()
    data class TrackSubscribed(val track: RemoteTrack) : MediaSessionEvent()
    data class TrackUnsubscribed(val track: RemoteTrack) : MediaSessionEvent()
    data class LayerChanged(val trackId: String, val spatial: Int, val temporal: Int, val reason: String) : MediaSessionEvent()
    data class SpeakersChanged(val speakers: List<ActiveSpeaker>, val dominantId: String?) : MediaSessionEvent()
    data class ListenersChanged(val count: Int) : MediaSessionEvent()
    data class LocalPublished(val source: TrackSource, val track: MediaStreamTrack?) : MediaSessionEvent()
    data class LocalUnpublished(val source: TrackSource) : MediaSessionEvent()
    /** Frames dropped by the decryptors since the last report, by reason. */
    data class E2eeErrors(val reasons: Map<String, Int>) : MediaSessionEvent()
    data class Error(val error: BeamMediaException) : MediaSessionEvent()
}

/** A subscribed remote track bound to one receive slot. */
class RemoteTrack internal constructor(val info: TrackInfo, val mid: String, val rtcTrack: MediaStreamTrack, private val session: RealtimeSession) {
    private val sinks = mutableListOf<VideoSink>()
    val trackId: String get() = info.trackId
    val videoTrack: VideoTrack? get() = rtcTrack as? VideoTrack

    /** Renders into a sink (SurfaceViewRenderer initialised with PeerFactory.eglBase); with a size, asks for the fitting layer. */
    fun attach(sink: VideoSink, width: Int? = null, height: Int? = null) {
        videoTrack?.addSink(sink)
        sinks += sink
        if (width != null && height != null) session.launchCommand { setSize(width, height) }
    }

    /** Stops rendering into one sink or all; with none left, asks for the lowest layer. */
    fun detach(sink: VideoSink? = null) {
        val removed = if (sink == null) sinks.toList() else sinks.filter { it === sink }
        removed.forEach { videoTrack?.removeSink(it) }
        sinks.removeAll(removed)
        if (sinks.isEmpty() && info.isVideo) session.launchCommand { setLayer(0, null) }
    }

    /** The rendered tile size in pixels: the node picks the layer. */
    suspend fun setSize(width: Int, height: Int) = session.rebind(this, null, null, width, height)

    /** Caps the layer explicitly (spatial 0–2, temporal 0–3). */
    suspend fun setLayer(spatial: Int?, temporal: Int?) = session.rebind(this, spatial, temporal, null, null)
}

internal class Publication(val group: Group, val tracks: MutableMap<TrackSource, MediaStreamTrack?>) {
    enum class Group { CAMERA_MICROPHONE, SCREEN, CUSTOM }
    var link: PeerLink? = null
    var resource: WhipClient.Resource? = null
    var receipts: RtcReceipts? = null
    val transceivers = HashMap<TrackSource, RtpTransceiver>()
    val encryptors = ArrayList<BeamFrameEncryptor>()
    var stop: (() -> Unit)? = null
    var disconnectJob: Job? = null
    /** A recovery (ICE restart or new resource) is running. */
    var recovering = false
    /** Custom publications: the track id, part of the encryptor key. */
    var customId: String? = null
}

/** [endpoint]: the WHEP endpoint URL, whose host names the Worker serving the node (S56). */
internal class SubscriberConnection(val link: PeerLink, val events: EventDataChannel, val nodeId: String, val endpoint: String) {
    var resource: WhipClient.Resource? = null
    var receipts: RtcReceipts? = null
    val pending = ArrayList<RtpTransceiver>()
    val slots = HashMap<String, RtpTransceiver>()
    val slotTrack = HashMap<String, String>()
    val reserved = HashSet<String>()
    val decryptTransformers = ArrayList<SFrameDecryptTransformer>()
    val decryptors = ArrayList<BeamFrameDecryptor>()
    val welcome = CompletableDeferred<ServerEvent.Welcome>()
    var welcomeEvent: ServerEvent.Welcome? = null
    var installed = false
    val buffered = ArrayList<ServerEvent>()
    var disconnectJob: Job? = null

    fun indexSlots() {
        val ready = pending.filter { !it.mid.isNullOrEmpty() }
        ready.forEach { slots[it.mid] = it }
        pending.removeAll(ready.toSet())
    }

    fun freeSlot(type: MediaStreamTrack.MediaType): String? =
        slots.filter { it.value.mediaType == type && it.key !in slotTrack && it.key !in reserved }.keys.sorted().firstOrNull()

    fun close() {
        receipts?.stop()
        disconnectJob?.cancel()
        decryptors.forEach { it.dispose() }
        events.state.failAll(BeamMediaException.Closed())
        events.close()
        link.close()
        welcome.completeExceptionally(BeamMediaException.Closed())
    }
}

/**
 * The real-time lane shared by [Call] and [Stage] (docs/media-delivery.md sections 7, 8): directory
 * join, one WHEP connection with receive slots and the `beam.events.v1` channel (kept by publishers
 * too, so they get `migrate`), WHIP resources for what this client publishes, SFrame E2EE through
 * libwebrtc's frame encryptor/decryptor, ICE restart then directory re-join skipping the failed node.
 * State lives on the main thread.
 */
open class RealtimeSession internal constructor(
    private val tokenSource: TokenSource,
    token: String,
    val options: MediaOptions,
    join: JoinResponse,
    /** The session's receipt key, kept across its re-joins (S68). */
    private val receiptKey: ReceiptKey,
) {
    var state = SessionState.CONNECTING
        private set
    var token: String = token
        private set
    var claims: MediaTokenClaims = MediaToken.parseUnverified(token)
        private set
    var join: JoinResponse = join
        private set
    var localParticipant: Participant? = null
        private set
    val participants = LinkedHashMap<String, Participant>()
    val tracks = LinkedHashMap<String, TrackInfo>()
    val subscribedTracks = LinkedHashMap<String, RemoteTrack>()
    var listenerCount = 0
        private set
    var activeSpeakers: List<ActiveSpeaker> = emptyList()
        private set
    var dominantSpeaker: String? = null
        private set

    private val _events = MutableSharedFlow<MediaSessionEvent>(extraBufferCapacity = 256)
    /** The session's events, in order. */
    val events: SharedFlow<MediaSessionEvent> = _events

    internal val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    private val factory = PeerFactory.get(options.context)
    private val directory = options.directory(receiptKey)
    private val whip = WhipClient(options.http)
    private var keyRing: MediaKeyRing? = null
    private var subscriber: SubscriberConnection? = null
    private val publications = ArrayList<Publication>()
    /** One SFrame encryptor per source for the session's life: counters survive reconnects (section 7.3). */
    /**
     * One SFrame encryptor per outbound track for the session's life, each with its own instance
     * (so its own KID); counters survive reconnects and re-publication. Key: source, video, and the
     * track id of custom publications.
     */
    private data class EncryptorKey(val source: TrackSource, val video: Boolean, val customId: String?)
    private val encryptTransformers = HashMap<EncryptorKey, SFrameEncryptTransformer>()
    private val muted = HashSet<TrackSource>()
    private data class Want(val identity: String, val source: TrackSource, val maxSpatial: Int?, val maxTemporal: Int?, val width: Int?, val height: Int?)
    private val wanted = HashMap<String, Want>()
    private var reconnectJob: Job? = null
    /** Failed placements (S56): node ids with the topology epoch they failed in. */
    private val excludedNodes = NodeExclusions()
    /** The `topology_epoch` of the join the current subscriber came from. */
    private var subscriberEpoch = 0L
    private var beacons: BeaconReporter? = null
    private var lastBytes = 0L
    private var lastFramesDecoded = 0L
    private var lastFramesDropped = 0L
    private var lastLost = 0L
    private var lastReceived = 0L
    private var iceFailures = 0

    val sessionId: String get() = join.sessionId
    val protection: MediaProtection get() = join.protection
    val isE2ee: Boolean get() = join.protection.isE2ee
    val canPublish: Boolean get() = claims.role.includes(MediaTokenRole.PUBLISH)
    val remoteParticipants: List<Participant> get() = participants.values.filter { it.participantId != localParticipant?.participantId }
    val localTracks: Map<TrackSource, MediaStreamTrack>
        get() = publications.flatMap { publication -> publication.tracks.mapNotNull { (source, track) -> track?.let { source to it } } }.toMap()

    private fun emit(event: MediaSessionEvent) { _events.tryEmit(event) }

    private fun setState(newState: SessionState) {
        if (state == newState) return
        state = newState
        emit(MediaSessionEvent.StateChanged(newState))
    }

    internal fun launchCommand(block: suspend () -> Unit) { scope.launch { runCatching { block() } } }

    // ---- Connect ----

    internal suspend fun start() = withContext(Dispatchers.Main.immediate) {
        if (join.rtc == null) throw BeamMediaException.InvalidResponse("join response without rtc endpoints")
        if (isE2ee) {
            if (join.protection.frameScheme != SFrame.SCHEME) throw BeamMediaException.InvalidResponse("unsupported frame scheme ${join.protection.frameScheme}")
            val provider = options.e2ee?.keyProvider ?: throw BeamMediaException.E2eeKeyProviderRequired()
            val ring = MediaKeyRing(join.sessionId, token, provider)
            keyRing = ring
            try {
                ring.start()
            } catch (error: Exception) {
                ring.close()
                throw error
            }
        }
        val connection = try {
            openSubscriber()
        } catch (error: Exception) {
            // Nothing keeps running for a session that never connected (key refreshes included).
            keyRing?.close()
            scope.cancel()
            throw error
        }
        install(connection)
        setState(SessionState.CONNECTED)
        startBeacons()
    }

    private suspend fun iceServers(endpoint: String): List<IceServerInfo> {
        val servers = ArrayList(join.rtc?.iceServers ?: emptyList())
        // TURN credentials come from the node itself (section 8.5).
        runCatching { whip.ice(endpoint, token) }.getOrNull()?.let { servers += it.iceServers }
        return servers
    }

    private suspend fun openSubscriber(): SubscriberConnection {
        var lastError: Exception = BeamMediaException.Service("no_capacity", 503, "no WHEP endpoint", null)
        // A newer epoch than the exclusions' means the nodes they name may run elsewhere now (S56).
        excludedNodes.observe(join.topologyEpoch)
        for (endpoint in (join.rtc?.subscribe ?: emptyList()).sortedBy { it.rank }) {
            if (endpoint.nodeId in excludedNodes) continue
            try {
                val connection = openSubscriber(endpoint)
                subscriberEpoch = join.topologyEpoch
                return connection
            } catch (error: BeamMediaException) {
                if (!error.shouldRejoin) throw error
                lastError = error
                excludedNodes.add(endpoint.nodeId, join.topologyEpoch)
            }
        }
        throw lastError
    }

    private suspend fun openSubscriber(endpoint: JoinEndpoint): SubscriberConnection {
        val link = PeerLink(factory, iceServers(endpoint.url), isE2ee)
        // Every receive slot asks for stereo Opus, so `music` tracks play in stereo (S64).
        link.offerTransform = OpusSdp::stereoReceive
        val channel = link.pc.createDataChannel(MediaEvents.CHANNEL_LABEL, DataChannel.Init().apply { ordered = true })
            ?: run { link.close(); throw BeamMediaException.Network("could not open ${MediaEvents.CHANNEL_LABEL}") }
        val connection = SubscriberConnection(link, EventDataChannel(channel), endpoint.nodeId, endpoint.url)
        // Events of a connection are handled only while it is the current one.
        connection.events.state.onEvent = { event ->
            scope.launch {
                if (event is ServerEvent.Welcome && connection.welcomeEvent == null) {
                    connection.welcomeEvent = event
                    connection.welcome.complete(event)
                } else if (subscriber === connection) {
                    handle(event)
                } else if (!connection.installed && connection.welcomeEvent != null) {
                    // Between the welcome and the switch to this connection: replayed by install.
                    connection.buffered += event
                }
            }
        }
        connection.events.state.onGap = { _, _ -> scope.launch { if (subscriber === connection) scheduleReconnect("event sequence gap", rejoin = true) } }
        addSlots(MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO, options.videoSlots, connection)
        addSlots(MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO, options.audioSlots, connection)
        link.onIceState = { iceState -> scope.launch { iceStateChanged(iceState, connection) } }
        try {
            val offer = link.makeOffer()
            val grant = receiptGrant()
            val resource = whip.post(endpoint.url, offer, token, receiptGrant = grant)
            connection.receipts = bindReceipts(grant, endpoint, resource, link, inbound = true)
            link.setAnswer(resource.answer)
            connection.resource = resource
            connection.indexSlots()
            withTimeout(10_000) { connection.welcome.await() }
            return connection
        } catch (error: Exception) {
            connection.close()
            connection.resource?.let { whip.delete(it, token) }
            throw if (error is kotlinx.coroutines.TimeoutCancellationException) BeamMediaException.Timeout("no welcome") else error
        }
    }

    /** Makes a connection the current one; the old one closes after (make before break). */
    private fun install(connection: SubscriberConnection) {
        val old = subscriber
        subscriber = connection
        subscribedTracks.values.forEach { emit(MediaSessionEvent.TrackUnsubscribed(it)) }
        subscribedTracks.clear()
        connection.installed = true
        connection.welcomeEvent?.let { handle(it) }
        val buffered = connection.buffered.toList()
        connection.buffered.clear()
        buffered.forEach { handle(it) }
        if (old != null) {
            old.close()
            old.resource?.let { resource -> scope.launch { whip.delete(resource, token) } }
        }
    }

    // ---- Delivery receipts (S68) ----

    /** The grant of the current join for the current token; null: the directory offers none. */
    private fun receiptGrant(): ReceiptGrant? = receiptKey.grantOf(join)?.presentedWith(token)

    /** Starts signing for a connection whose node bound the grant. */
    private fun bindReceipts(grant: ReceiptGrant?, endpoint: JoinEndpoint, resource: WhipClient.Resource, link: PeerLink, inbound: Boolean): RtcReceipts? {
        val connection = resource.receiptConnection
        if (grant == null || connection == null) return null
        val opened = token
        val receipts = RtcReceipts(receiptKey, grant, endpoint.nodeId, connection, inbound, link.connectedClock, stats = { link.mediaStreams(inbound) }, send = { receipt ->
            // Over the event channel on that node, else to the resource (section 8.5).
            val events = eventChannelOn(endpoint)
            if (events != null) events.state.command(ClientCommand.Receipt(receipt)) else whip.postReceipt(resource, opened, receipt)
        }, now = { SystemClock.elapsedRealtime() })
        receipts.start(scope)
        return receipts
    }

    /** The open event channel on the node serving [endpoint]: a node re-placed under its id is another host (S56). */
    private fun eventChannelOn(endpoint: JoinEndpoint): EventDataChannel? = subscriber?.takeIf {
        it.nodeId == endpoint.nodeId && hostOf(it.endpoint) == hostOf(endpoint.url) && it.events.channel.state() == DataChannel.State.OPEN
    }?.events

    private fun hostOf(url: String) = url.substringAfter("://").substringBefore('/')

    /** The last receipts of a leave, before the resources are deleted: together and for a moment at most. */
    private suspend fun signLast() = coroutineScope {
        for (receipts in publications.mapNotNull { it.receipts } + listOfNotNull(subscriber?.receipts)) launch { receipts.finish() }
    }

    private fun addSlots(type: MediaStreamTrack.MediaType, count: Int, connection: SubscriberConnection) {
        repeat(maxOf(count, 0)) {
            val transceiver = connection.link.pc.addTransceiver(type, RtpTransceiver.RtpTransceiverInit(RtpTransceiver.RtpTransceiverDirection.RECV_ONLY))
                ?: return@repeat
            if (isE2ee) {
                runCatching { transceiver.setCodecPreferences(PeerFactory.e2eeCodecs(factory, type, send = false)) }
                keyRing?.let { ring ->
                    val transformer = SFrameDecryptTransformer(ring)
                    val decryptor = BeamFrameDecryptor(transformer)
                    transceiver.receiver.setFrameDecryptor(decryptor)
                    connection.decryptTransformers += transformer
                    connection.decryptors += decryptor
                }
            }
            connection.pending += transceiver
        }
    }

    // ---- Events ----

    private fun handle(event: ServerEvent) {
        when (event) {
            is ServerEvent.Welcome -> {
                val previous = HashMap(participants)
                val previousTracks = HashMap(tracks)
                participants.clear()
                event.participants.forEach { participants[it.participantId] = it }
                tracks.clear()
                event.tracks.forEach { tracks[it.trackId] = it }
                localParticipant = participants[event.participantId] ?: localParticipant
                listenerCount = event.listeners
                event.participants.filter { it.participantId !in previous }.forEach { emit(MediaSessionEvent.ParticipantJoined(it)) }
                event.participants.forEach { activitiesChanged(it, previous[it.participantId]?.activities ?: emptyList()) }
                previous.filter { it.key !in participants }.forEach { emit(MediaSessionEvent.ParticipantLeft(it.value, "moved")) }
                // A reconnect's snapshot announces only what changed.
                event.tracks.filter { it.trackId !in previousTracks }.forEach { emit(MediaSessionEvent.TrackPublished(it)) }
                previousTracks.filter { it.key !in tracks }.forEach { emit(MediaSessionEvent.TrackUnpublished(it.value)) }
                emit(MediaSessionEvent.ListenersChanged(event.listeners))
                restoreSubscriptions()
            }
            is ServerEvent.Snapshot -> Unit // assembled into Welcome by EventChannelState
            is ServerEvent.ListenerCount -> {
                listenerCount = event.listeners
                emit(MediaSessionEvent.ListenersChanged(event.listeners))
            }
            is ServerEvent.ParticipantJoined -> {
                val previous = participants.put(event.participant.participantId, event.participant)
                emit(MediaSessionEvent.ParticipantJoined(event.participant))
                activitiesChanged(event.participant, previous?.activities ?: emptyList())
            }
            is ServerEvent.ParticipantLeft -> {
                val participant = participants.remove(event.participantId)
                tracks.values.removeAll { it.participantId == event.participantId }
                participant?.let { emit(MediaSessionEvent.ParticipantLeft(it, event.reason)) }
                // Customer provider: the backend bumps the epoch on membership changes (section 7.5).
                keyRing?.participantLeft()
            }
            is ServerEvent.ParticipantUpdated -> {
                val previous = participants.put(event.participant.participantId, event.participant)
                if (event.participant.participantId == localParticipant?.participantId) localParticipant = event.participant
                emit(MediaSessionEvent.ParticipantUpdated(event.participant))
                activitiesChanged(event.participant, previous?.activities ?: emptyList())
            }
            is ServerEvent.TrackPublished -> {
                tracks[event.track.trackId] = event.track
                emit(MediaSessionEvent.TrackPublished(event.track))
                autoSubscribe(event.track)
            }
            is ServerEvent.TrackUnpublished -> {
                tracks.remove(event.trackId)?.let { emit(MediaSessionEvent.TrackUnpublished(it)) }
                wanted.remove(event.trackId)
            }
            is ServerEvent.TrackMuted -> {
                tracks[event.trackId]?.let { tracks[event.trackId] = it.copy(muted = event.muted) }
                tracks[event.trackId]?.let { emit(MediaSessionEvent.TrackMuted(it)) }
            }
            is ServerEvent.ActiveSpeakers -> {
                activeSpeakers = event.speakers
                dominantSpeaker = event.dominantId
                emit(MediaSessionEvent.SpeakersChanged(event.speakers, event.dominantId))
            }
            is ServerEvent.SlotAssigned -> {
                val connection = subscriber ?: return
                connection.indexSlots()
                val transceiver = connection.slots[event.mid] ?: return
                val info = tracks[event.trackId] ?: return
                val rtcTrack = transceiver.receiver.track() ?: return
                connection.slotTrack[event.mid]?.takeIf { it != event.trackId }?.let { previous ->
                    subscribedTracks.remove(previous)?.let { emit(MediaSessionEvent.TrackUnsubscribed(it)) }
                }
                connection.slotTrack[event.mid] = event.trackId
                val remote = RemoteTrack(info, event.mid, rtcTrack, this)
                subscribedTracks[event.trackId] = remote
                emit(MediaSessionEvent.TrackSubscribed(remote))
            }
            is ServerEvent.SlotReleased -> {
                val trackId = subscriber?.slotTrack?.remove(event.mid) ?: return
                subscribedTracks.remove(trackId)?.let { emit(MediaSessionEvent.TrackUnsubscribed(it)) }
            }
            is ServerEvent.LayerChanged -> emit(MediaSessionEvent.LayerChanged(event.trackId, event.spatial, event.temporal, event.reason))
            is ServerEvent.Migrate -> scope.launch {
                // A random part of the window spreads the re-joins of a draining node.
                delay((0..maxOf(event.afterMs, 0L)).random())
                scheduleReconnect("migrate", rejoin = true, migrated = true)
            }
            is ServerEvent.Kicked -> scope.launch { close(CloseReason.KICKED, BeamMediaException.Service("kicked", 403, event.reason, null)) }
            is ServerEvent.ConnectionClosed -> when (val closed = closedConnection(event.connectionId)) {
                is ClosedConnection.Publication -> republish(publications[closed.index])
                ClosedConnection.Unknown -> Unit
                ClosedConnection.EventConnection -> when (event.reason) {
                    "draining" -> scheduleReconnect("draining", rejoin = true, migrated = true)
                    // The node ended a connection for its receipts (S68): joins again, the node is not at fault.
                    "receipt_missing", "receipt_mismatch" -> scheduleReconnect(event.reason, rejoin = true, migrated = true, excludeCurrent = false)
                    "replaced" -> scope.launch { close(CloseReason.REPLACED, null) }
                    "kicked" -> scope.launch { close(CloseReason.KICKED, null) }
                    else -> scope.launch { close(CloseReason.TOKEN_REVOKED, BeamMediaException.Token(MediaTokenErrorCode.REVOKED, event.reason)) }
                }
            }
            is ServerEvent.Answer, is ServerEvent.Ack, is ServerEvent.Error, is ServerEvent.Unknown -> Unit
        }
    }

    private fun autoSubscribe(track: TrackInfo) {
        if (track.participantId == localParticipant?.participantId || track.trackId in subscribedTracks) return
        if (track.trackId !in wanted) {
            when (options.autoSubscribe) {
                AutoSubscribe.ALL -> Unit
                AutoSubscribe.AUDIO -> if (track.isVideo) return
                AutoSubscribe.NONE -> return
            }
        }
        launchCommand { sendSubscribe(track.trackId) }
    }

    /** After a (re)connect: tracks again, explicit subscriptions matched by identity and source. */
    private fun restoreSubscriptions() {
        val restored = HashMap<String, Want>()
        for (want in wanted.values) {
            val track = tracks.values.firstOrNull { participants[it.participantId]?.identity == want.identity && it.source == want.source } ?: continue
            restored[track.trackId] = want
        }
        wanted.clear()
        wanted.putAll(restored)
        tracks.values.toList().forEach(::autoSubscribe)
    }

    // ---- Subscriptions ----

    /** Receives a track explicitly; width/height are the tile size (the node picks the layer). */
    suspend fun subscribe(trackId: String, width: Int? = null, height: Int? = null, maxSpatial: Int? = null, maxTemporal: Int? = null) =
        withContext(Dispatchers.Main.immediate) {
            val info = tracks[trackId] ?: throw BeamMediaException.Service("not_found", 404, trackId, null)
            val identity = participants[info.participantId]?.identity ?: throw BeamMediaException.Service("not_found", 404, trackId, null)
            wanted[trackId] = Want(identity, info.source, maxSpatial, maxTemporal, width, height)
            sendSubscribe(trackId)
        }

    suspend fun unsubscribe(trackId: String) = withContext(Dispatchers.Main.immediate) {
        wanted.remove(trackId)
        command(ClientCommand.Unsubscribe(trackId))
        Unit
    }

    private suspend fun sendSubscribe(trackId: String) {
        val info = tracks[trackId] ?: throw BeamMediaException.Closed()
        val connection = subscriber ?: throw BeamMediaException.Closed()
        connection.indexSlots()
        val type = if (info.isVideo) MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO else MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO
        var mid = connection.freeSlot(type)
        if (mid == null) {
            renegotiate(connection, type, if (info.isVideo) 2 else 4)
            mid = connection.freeSlot(type)
        }
        if (mid == null) throw BeamMediaException.Service("no_slot", 409, null, null)
        connection.reserved += mid
        try {
            val want = wanted[trackId]
            command(ClientCommand.Subscribe(trackId, mid, want?.maxSpatial, want?.maxTemporal, want?.width, want?.height))
        } finally {
            connection.reserved -= mid
        }
    }

    internal suspend fun rebind(remote: RemoteTrack, maxSpatial: Int?, maxTemporal: Int?, width: Int?, height: Int?) = withContext(Dispatchers.Main.immediate) {
        participants[remote.info.participantId]?.identity?.let { wanted[remote.trackId] = Want(it, remote.info.source, maxSpatial, maxTemporal, width, height) }
        command(ClientCommand.Subscribe(remote.trackId, remote.mid, maxSpatial, maxTemporal, width, height))
        Unit
    }

    /** More receive slots: a new offer over the event channel, answered by `answer` (S10). */
    private suspend fun renegotiate(connection: SubscriberConnection, type: MediaStreamTrack.MediaType, count: Int) {
        addSlots(type, count, connection)
        val offer = connection.link.makeOffer(gatherTimeoutMs = 250)
        val reply = connection.events.state.command(ClientCommand.Offer(offer))
        val answer = reply as? ServerEvent.Answer ?: throw BeamMediaException.InvalidResponse("renegotiation without answer")
        connection.link.setAnswer(answer.sdp)
        connection.indexSlots()
    }

    private suspend fun command(command: ClientCommand): ServerEvent {
        val connection = subscriber ?: throw BeamMediaException.Closed()
        return try {
            connection.events.state.command(command)
        } catch (error: EventCommandException) {
            throw BeamMediaException.Service(error.code, 0, error.detail, null)
        }
    }

    // ---- Publishing (section 8.5) ----

    /** The front camera at 720p, VP8 simulcast q/h/f (L1T3); shares one WHIP resource with the microphone. */
    suspend fun publishCamera(): VideoTrack = withContext(Dispatchers.Main.immediate) {
        MediaToken.authorize(claims, MediaTokenRole.PUBLISH, TrackSource.CAMERA.wire)
        val enumerator = Camera2Enumerator(options.context)
        val device = enumerator.deviceNames.firstOrNull { enumerator.isFrontFacing(it) } ?: enumerator.deviceNames.firstOrNull()
            ?: throw BeamMediaException.Unsupported("no camera")
        val capturer: CameraVideoCapturer = enumerator.createCapturer(device, null)
        val track = startCapture(capturer, screencast = false, 1280, 720, 30, "camera")
        publishInCameraGroup(TrackSource.CAMERA, track) { runCatching { capturer.stopCapture() }; capturer.dispose() }
        track
    }

    suspend fun publishMicrophone(): MediaStreamTrack = withContext(Dispatchers.Main.immediate) {
        MediaToken.authorize(claims, MediaTokenRole.PUBLISH, TrackSource.MICROPHONE.wire)
        val source = factory.createAudioSource(MediaConstraints())
        val track = factory.createAudioTrack("microphone-${System.nanoTime()}", source)
        publishInCameraGroup(TrackSource.MICROPHONE, track) { source.dispose() }
        track
    }

    /**
     * The screen through MediaProjection: pass the permission result Intent of
     * `MediaProjectionManager.createScreenCaptureIntent()`. Android 10+ also requires the app to run a
     * foreground service of type `mediaProjection` while capturing.
     */
    suspend fun publishScreen(permissionResultData: Intent): VideoTrack = withContext(Dispatchers.Main.immediate) {
        MediaToken.authorize(claims, MediaTokenRole.PUBLISH, TrackSource.SCREEN.wire)
        val capturer = ScreenCapturerAndroid(permissionResultData, object : MediaProjection.Callback() {
            override fun onStop() { launchCommand { unpublish(TrackSource.SCREEN) } }
        })
        val metrics = options.context.resources.displayMetrics
        val track = startCapture(capturer, screencast = true, metrics.widthPixels, metrics.heightPixels, 15, "screen")
        val publication = Publication(Publication.Group.SCREEN, mutableMapOf<TrackSource, MediaStreamTrack?>(TrackSource.SCREEN to track))
        publication.stop = { runCatching { capturer.stopCapture() }; capturer.dispose() }
        connect(publication)
        publications += publication
        emit(MediaSessionEvent.LocalPublished(TrackSource.SCREEN, track))
        track
    }

    /** Publishes any track the app produced as its own WHIP resource. */
    suspend fun publishTrack(track: MediaStreamTrack, source: TrackSource = TrackSource.CUSTOM) = withContext(Dispatchers.Main.immediate) {
        MediaToken.authorize(claims, MediaTokenRole.PUBLISH, source.wire)
        val publication = Publication(Publication.Group.CUSTOM, mutableMapOf<TrackSource, MediaStreamTrack?>(source to track))
        publication.customId = track.id()
        connect(publication)
        publications += publication
        emit(MediaSessionEvent.LocalPublished(source, track))
    }

    private fun startCapture(capturer: VideoCapturer, screencast: Boolean, width: Int, height: Int, fps: Int, name: String): VideoTrack {
        val helper = SurfaceTextureHelper.create("beam-$name", PeerFactory.eglBase.eglBaseContext)
        val source = factory.createVideoSource(screencast)
        capturer.initialize(helper, options.context, source.capturerObserver)
        capturer.startCapture(width, height, fps)
        return factory.createVideoTrack("$name-${System.nanoTime()}", source)
    }

    private suspend fun publishInCameraGroup(source: TrackSource, track: MediaStreamTrack, stop: () -> Unit) {
        val group = publications.firstOrNull { it.group == Publication.Group.CAMERA_MICROPHONE }
        val transceiver = group?.transceivers?.get(source)
        if (group != null && transceiver != null) {
            // Without a link the group is being opened again, with the tracks it then has (a closed sender throws).
            if (group.link != null) transceiver.sender.setTrack(track, false)
            track.setEnabled(source !in muted)
            group.tracks[source] = track
            val previous = group.stop
            group.stop = { previous?.invoke(); stop() }
            emit(MediaSessionEvent.LocalPublished(source, track))
            return
        }
        // Both slots are reserved (when the token allows both) so the other joins without renegotiation.
        val slots = mutableMapOf<TrackSource, MediaStreamTrack?>(source to track)
        val other = if (source == TrackSource.CAMERA) TrackSource.MICROPHONE else TrackSource.CAMERA
        if (runCatching { MediaToken.authorize(claims, MediaTokenRole.PUBLISH, other.wire) }.isSuccess) slots[other] = null
        val publication = Publication(Publication.Group.CAMERA_MICROPHONE, slots)
        publication.stop = stop
        connect(publication)
        publications += publication
        emit(MediaSessionEvent.LocalPublished(source, track))
    }

    /** Stops publishing a source; camera or microphone alone frees its slot. */
    suspend fun unpublish(source: TrackSource) = withContext(Dispatchers.Main.immediate) {
        val publication = publications.firstOrNull { source in it.tracks } ?: return@withContext
        if (publication.group == Publication.Group.CAMERA_MICROPHONE && publication.tracks.values.count { it != null } > 1) {
            if (publication.link != null) publication.transceivers[source]?.sender?.setTrack(null, false)
            publication.tracks[source] = null
            emit(MediaSessionEvent.LocalUnpublished(source))
            return@withContext
        }
        publications -= publication
        publication.receipts?.finish()
        closePublication(publication, deleteResource = true)
        publication.stop?.invoke()
        publication.tracks.keys.forEach { emit(MediaSessionEvent.LocalUnpublished(it)) }
    }

    private fun isAudio(source: TrackSource) = source == TrackSource.MICROPHONE || source == TrackSource.SCREEN_AUDIO || source == TrackSource.MUSIC

    /** One WHIP resource: send slots, codecs, frame encryptors and `Beam-Track-Sources`. */
    private suspend fun connect(publication: Publication) {
        val endpoint = join.rtc?.publish?.minByOrNull { it.rank }
            ?: throw BeamMediaException.Token(MediaTokenErrorCode.ROLE_FORBIDDEN, "no publish endpoint for this token")
        val link = PeerLink(factory, iceServers(endpoint.url), isE2ee)
        publication.link = link
        publication.transceivers.clear()
        publication.encryptors.clear()
        // Audio or video from the track itself (a custom track may be either); a reserved slot takes
        // its source's kind. Audio first, then video: a stable mid order for Beam-Track-Sources.
        fun isVideo(source: TrackSource): Boolean =
            publication.tracks[source]?.let { it.kind() == MediaStreamTrack.VIDEO_TRACK_KIND } ?: !isAudio(source)
        val ordered = publication.tracks.keys.sortedBy { if (isVideo(it)) 1 else 0 }
        for (source in ordered) {
            val video = isVideo(source)
            val type = if (video) MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO else MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO
            val encodings = if (video) listOf("q" to 4.0 to 150_000, "h" to 2.0 to 500_000, "f" to 1.0 to 1_500_000).map { (pair, bitrate) ->
                RtpParameters.Encoding(pair.first, true, pair.second).apply {
                    maxBitrateBps = bitrate
                    scalabilityMode = "L1T3"
                }
            } else emptyList()
            val init = RtpTransceiver.RtpTransceiverInit(RtpTransceiver.RtpTransceiverDirection.SEND_ONLY, listOf("beam-${source.wire}"), encodings)
            val track = publication.tracks[source]
            val transceiver = (if (track != null) link.pc.addTransceiver(track, init) else link.pc.addTransceiver(type, init))
                ?: throw BeamMediaException.Network("could not add the ${source.wire} slot")
            if (isE2ee) {
                runCatching { transceiver.setCodecPreferences(PeerFactory.e2eeCodecs(factory, type, send = true)) }
                val ring = keyRing ?: throw BeamMediaException.E2eeKeyProviderRequired()
                val transformer = encryptTransformers.getOrPut(EncryptorKey(source, video, publication.customId)) {
                    SFrameEncryptTransformer(source, if (video) SFrameCodec.VP8 else SFrameCodec.OPUS, ring)
                }
                val encryptor = BeamFrameEncryptor(transformer)
                transceiver.sender.setFrameEncryptor(encryptor)
                publication.encryptors += encryptor
            }
            if (source in muted) track?.setEnabled(false)
            publication.transceivers[source] = transceiver
        }
        link.onIceState = { iceState -> scope.launch { publisherIceStateChanged(iceState, publication) } }

        val offer = link.makeOffer()
        val mids = ordered.mapNotNull { source -> publication.transceivers[source]?.let { it.mid to source } }
        val grant = receiptGrant()
        val resource = whip.post(endpoint.url, offer, token, mids, grant)
        publication.receipts?.stop()
        publication.receipts = bindReceipts(grant, endpoint, resource, link, inbound = false)
        link.setAnswer(resource.answer)
        publication.resource = resource
    }

    private suspend fun closePublication(publication: Publication, deleteResource: Boolean) {
        publication.encryptors.forEach { it.dispose() }
        publication.encryptors.clear()
        publication.receipts?.stop()
        publication.receipts = null
        if (deleteResource) publication.resource?.let { whip.delete(it, token) }
        publication.link?.close()
        publication.link = null
        publication.resource = null
    }

    /** Mutes or unmutes a source (track disabled, `mute` sent so subscribers get `track_muted`). */
    suspend fun mute(source: TrackSource, isMuted: Boolean) = withContext(Dispatchers.Main.immediate) {
        if (isMuted) muted += source else muted -= source
        publications.forEach { it.tracks[source]?.setEnabled(!isMuted) }
        tracks.values.filter { it.participantId == localParticipant?.participantId && it.source == source }
            .forEach { command(ClientCommand.Mute(it.trackId, isMuted)) }
    }

    fun isMuted(source: TrackSource): Boolean = source in muted

    // ---- Activities (S65) ----

    /**
     * Shows what this participant does with the media, for the others' consent badges: replaces the previous set
     * (empty clears it). `RECORDING` and `TRANSCRIBING` are for bot participants only: the node refuses them for anyone
     * else (`forbidden`).
     */
    suspend fun setActivities(activities: Collection<ParticipantActivity>) = withContext(Dispatchers.Main.immediate) {
        val normalized = ParticipantActivity.normalized(activities)
            ?: throw BeamMediaException.Service("invalid_request", 0, "at most ${ParticipantActivity.MAX_COUNT} activities", null)
        command(ClientCommand.SetActivities(normalized))
        Unit
    }

    private fun activitiesChanged(participant: Participant, previous: List<ParticipantActivity>) {
        if (participant.activities.toSet() != previous.toSet()) emit(MediaSessionEvent.ActivitiesChanged(participant, previous))
    }

    // ---- Moderation ----

    suspend fun kick(participantId: String, reason: String? = null) = withContext(Dispatchers.Main.immediate) {
        MediaToken.authorize(claims, MediaTokenRole.ADMIN, null)
        command(ClientCommand.Kick(participantId, reason))
        Unit
    }

    suspend fun muteParticipant(participantId: String, trackId: String? = null) = withContext(Dispatchers.Main.immediate) {
        MediaToken.authorize(claims, MediaTokenRole.ADMIN, null)
        command(ClientCommand.MuteParticipant(participantId, trackId))
        Unit
    }

    // ---- Reconnect (sections 8.4, 8.6) ----

    private fun iceStateChanged(iceState: PeerConnection.IceConnectionState, connection: SubscriberConnection) {
        if (connection !== subscriber) return
        when (iceState) {
            PeerConnection.IceConnectionState.FAILED -> {
                iceFailures++
                scheduleReconnect("ice_failed", rejoin = false)
            }
            PeerConnection.IceConnectionState.DISCONNECTED -> {
                connection.disconnectJob?.cancel()
                connection.disconnectJob = scope.launch {
                    delay(3_000)
                    if (connection.link.pc.iceConnectionState() == PeerConnection.IceConnectionState.DISCONNECTED) scheduleReconnect("ice_disconnected", rejoin = false)
                }
            }
            PeerConnection.IceConnectionState.CONNECTED, PeerConnection.IceConnectionState.COMPLETED -> connection.disconnectJob?.cancel()
            else -> Unit
        }
    }

    private fun publisherIceStateChanged(iceState: PeerConnection.IceConnectionState, publication: Publication) {
        if (state == SessionState.CLOSED) return
        when (iceState) {
            PeerConnection.IceConnectionState.DISCONNECTED -> {
                // Like the subscriber: disconnected for 3 s counts as failed.
                publication.disconnectJob?.cancel()
                publication.disconnectJob = scope.launch {
                    delay(3_000)
                    if (publication.link?.pc?.iceConnectionState() == PeerConnection.IceConnectionState.DISCONNECTED) startRecovery(publication)
                }
            }
            PeerConnection.IceConnectionState.CONNECTED, PeerConnection.IceConnectionState.COMPLETED -> publication.disconnectJob?.cancel()
            PeerConnection.IceConnectionState.FAILED -> {
                publication.disconnectJob?.cancel()
                startRecovery(publication)
            }
            else -> Unit
        }
    }

    /**
     * Runs a recovery as its own job (never inside the disconnect timer, whose cancellation must not
     * stop a recovery halfway), at most one per publication at a time: the 3 s timer and FAILED may
     * both fire. State lives on the main thread, so the flag needs no lock.
     */
    private fun startRecovery(publication: Publication) {
        if (publication.recovering || state == SessionState.CLOSED) return
        publication.recovering = true
        scope.launch {
            try {
                recoverPublication(publication)
            } finally {
                publication.recovering = false
            }
        }
    }

    /** ICE restart of a WHIP resource, else a fresh resource with the same tracks and encryptors. */
    private suspend fun recoverPublication(publication: Publication) {
        if (state == SessionState.CLOSED) return
        try {
            val link = publication.link ?: return
            val resource = publication.resource ?: return
            link.restartIce(resource, whip, token)
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Exception) {
            // A fresh resource with the same tracks and the same encryptors.
            closePublication(publication, deleteResource = true)
            try {
                connect(publication)
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (error: Exception) {
                emit(MediaSessionEvent.Error(error as? BeamMediaException ?: BeamMediaException.ConnectionFailed(error.message ?: "republish failed")))
            }
        }
    }

    private fun closedConnection(id: String?) =
        ClosedConnection.of(id, subscriber?.receipts?.connection, publications.map { it.receipts?.connection })

    /**
     * Opens a publication its node closed for its receipts (S68) again, alone: a new join, which excludes
     * nothing (the node answered), and a fresh resource with the same tracks and encryptors.
     */
    private fun republish(publication: Publication) {
        // A running reconnect opens every publication again.
        if (publication.recovering || reconnectJob?.isActive == true || state == SessionState.CLOSED) return
        publication.recovering = true
        scope.launch {
            try {
                val fresh = directory.join(token, MediaTransport.RTC, options.rttHints)
                if (reconnectJob?.isActive == true || state == SessionState.CLOSED || publication !in publications) return@launch
                join = fresh
                closePublication(publication, deleteResource = true)
                connect(publication)
                // Unpublished or left meanwhile: the new resource goes too.
                if (state == SessionState.CLOSED || publication !in publications) closePublication(publication, deleteResource = true)
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (error: Exception) {
                if (publication in publications) scheduleReconnect("receipt_missing", rejoin = true, migrated = true, excludeCurrent = false)
            } finally {
                publication.recovering = false
            }
        }
    }

    /** Forces a reconnect now (new directory join, new connections). */
    fun reconnect() = scope.launch { scheduleReconnect("manual", rejoin = true) }

    /**
     * ICE restart first (same token, same node); otherwise a directory re-join excluding the failed
     * node, a new WHEP connection before the old one closes, new WHIP resources with the same tracks.
     * Gives up after `reconnectTimeoutMs` with `closed: connection_failed`. [excludeCurrent] false: the current node did not fail.
     */
    internal fun scheduleReconnect(reason: String, rejoin: Boolean, migrated: Boolean = false, excludeCurrent: Boolean = true) {
        if (reconnectJob?.isActive == true || state == SessionState.CLOSED) return
        setState(SessionState.RECONNECTING)
        emit(MediaSessionEvent.Reconnecting(reason))
        reconnectJob = scope.launch {
            val connection = subscriber
            val resource = connection?.resource
            if (!rejoin && connection != null && resource != null) {
                try {
                    connection.link.restartIce(resource, whip, token)
                    setState(SessionState.CONNECTED)
                    emit(MediaSessionEvent.Reconnected(false))
                    return@launch
                } catch (error: Exception) {
                    // fall through to a re-join
                }
            }
            val deadline = System.currentTimeMillis() + options.reconnectTimeoutMs
            var attempt = 0
            while (state != SessionState.CLOSED && System.currentTimeMillis() < deadline) {
                attempt++
                try {
                    rejoinAndReconnect(excludeCurrent)
                    setState(SessionState.CONNECTED)
                    emit(MediaSessionEvent.Reconnected(migrated))
                    return@launch
                } catch (error: BeamMediaException.Token) {
                    val fresh = if (error.tokenCode == MediaTokenErrorCode.EXPIRED && tokenSource.canRefresh) {
                        runCatching { tokenSource.resolve(TokenRequestReason.EXPIRED) }.getOrNull()
                    } else null
                    if (fresh == null) {
                        close(if (error.tokenCode == MediaTokenErrorCode.EXPIRED) CloseReason.TOKEN_EXPIRED else CloseReason.TOKEN_REVOKED, error)
                        return@launch
                    }
                    updateToken(fresh)
                    continue
                } catch (error: BeamMediaException.Service) {
                    if (error.serviceCode == "session_ended" || error.serviceCode == "session_not_found") {
                        close(CloseReason.SESSION_ENDED, error)
                        return@launch
                    }
                    emit(MediaSessionEvent.Error(error))
                } catch (error: BeamMediaException) {
                    emit(MediaSessionEvent.Error(error))
                }
                delay(minOf(250L shl minOf(attempt, 5), 5_000L))
            }
            close(CloseReason.CONNECTION_FAILED, BeamMediaException.ConnectionFailed(reason))
        }
    }

    private suspend fun rejoinAndReconnect(excludeCurrent: Boolean) {
        if (excludeCurrent) subscriber?.let { current ->
            val ice = current.link.pc.iceConnectionState()
            excludedNodes.addFailed(current.nodeId, subscriberEpoch,
                connected = ice == PeerConnection.IceConnectionState.CONNECTED || ice == PeerConnection.IceConnectionState.COMPLETED)
        }
        if (tokenSource.canRefresh && System.currentTimeMillis() / 1000 + 30 >= claims.exp) {
            runCatching { tokenSource.resolve(TokenRequestReason.REJOIN) }.getOrNull()?.let { updateToken(it) }
        }
        join = directory.join(token, MediaTransport.RTC, options.rttHints, excludedNodes.nodes, excludeEpoch = excludedNodes.epoch)
        val connection = openSubscriber()
        excludedNodes.clear()
        install(connection)
        for (publication in publications.toList()) {
            closePublication(publication, deleteResource = true)
            connect(publication)
        }
    }

    /** Stage promotion (section 8.5): same identity, new role; WHEP and participant stay. */
    internal suspend fun adoptToken(newToken: String) = withContext(Dispatchers.Main.immediate) {
        val newClaims = MediaToken.parseUnverified(newToken)
        if (newClaims.identity != claims.identity || newClaims.session != claims.session) {
            throw BeamMediaException.Token(MediaTokenErrorCode.CLAIMS_INVALID, "a promotion token must keep the identity and session")
        }
        val fresh = directory.join(newToken, MediaTransport.RTC, options.rttHints)
        // Connections opened from now on present the new token, with its grant.
        join = join.copy(rtc = join.rtc?.copy(publish = fresh.rtc?.publish ?: emptyList()), role = fresh.role, receipts = fresh.receipts)
        claims = newClaims
        updateToken(newToken)
    }

    /** Replaces the token (for example before it expires). */
    fun updateToken(newToken: String) {
        token = newToken
        runCatching { MediaToken.parseUnverified(newToken) }.getOrNull()?.takeIf { it.identity == claims.identity }?.let { claims = it }
        keyRing?.updateToken(newToken)
        beacons?.token = newToken
    }

    // ---- Beacons (section 9.7) ----

    private fun startBeacons() {
        val reporter = BeaconReporter(join.beacon, token, options.http)
        beacons = reporter
        reporter.start { start, end -> withContext(Dispatchers.Main.immediate) { sampleBeacon(start, end) } }
    }

    private suspend fun sampleBeacon(start: Long, end: Long): QoeBeacon? {
        val connection = subscriber ?: return null
        val report = connection.link.stats()
        var bytes = 0L; var decoded = 0L; var dropped = 0L; var lost = 0L; var received = 0L
        var rtt: Double? = null; var jitter: Double? = null
        for (stats in report.statsMap.values) {
            fun long(key: String) = (stats.members[key] as? Number)?.toLong() ?: 0L
            when (stats.type) {
                "inbound-rtp" -> {
                    bytes += long("bytesReceived"); decoded += long("framesDecoded"); dropped += long("framesDropped")
                    lost += long("packetsLost"); received += long("packetsReceived")
                    (stats.members["jitter"] as? Number)?.toDouble()?.let { jitter = maxOf(jitter ?: 0.0, it) }
                }
                "candidate-pair" -> if (stats.members["nominated"] == true) (stats.members["currentRoundTripTime"] as? Number)?.toDouble()?.let { rtt = it }
            }
        }
        // Counters restart with each new connection.
        if (bytes < lastBytes) { lastBytes = 0; lastFramesDecoded = 0; lastFramesDropped = 0; lastLost = 0; lastReceived = 0 }
        val beacon = QoeBeacon(join.sessionId, connection.nodeId, "rtc", start, end)
        beacon.bytesReceived = bytes - lastBytes
        beacon.mediaMs = end - start
        beacon.rttMs = rtt?.let { (it * 1000).toInt() }
        beacon.jitterMs = jitter?.let { (it * 1000).toInt() }
        val periodLost = maxOf(0, lost - lastLost)
        val periodReceived = maxOf(0, received - lastReceived)
        beacon.packetLossPpm = if (periodLost + periodReceived > 0) (periodLost * 1_000_000 / (periodLost + periodReceived)).toInt() else null
        beacon.framesDecoded = maxOf(0, decoded - lastFramesDecoded)
        beacon.framesDropped = maxOf(0, dropped - lastFramesDropped)
        beacon.bitrateBps = if (end > start) beacon.bytesReceived * 8_000 / (end - start) else null
        lastBytes = bytes; lastFramesDecoded = decoded; lastFramesDropped = dropped; lastLost = lost; lastReceived = received
        val reasons = HashMap<String, Int>()
        connection.decryptTransformers.forEach { t -> t.takeReasons().forEach { (reason, count) -> reasons[reason] = (reasons[reason] ?: 0) + count } }
        // kid_limit (the receiver's KIDs and tombstones are full, section 7.5) has its own code, and
        // so has replay: a frame seen already (the session's receivers outlive connections, so the
        // overlap of the old and the new connection during a reconnect delivers some frames twice)
        // is never a decrypt failure.
        val kidLimit = reasons[SFrameErrorCode.KID_LIMIT.wire] ?: 0
        val replay = reasons[SFrameErrorCode.REPLAY.wire] ?: 0
        val droppedFrames = reasons.values.sum() - kidLimit - replay
        if (droppedFrames > 0) beacon.errors["sframe_decrypt_failed"] = droppedFrames
        if (kidLimit > 0) beacon.errors["sframe_kid_limit"] = kidLimit
        if (replay > 0) beacon.errors["sframe_replay"] = replay
        if (reasons.isNotEmpty()) emit(MediaSessionEvent.E2eeErrors(reasons))
        if (iceFailures > 0) {
            beacon.errors["ice_failed"] = iceFailures
            iceFailures = 0
        }
        return beacon
    }

    // ---- Leave ----

    /** Leaves the session: WHIP and WHEP resources deleted, captures, keys and beacons stopped. */
    suspend fun leave() = withContext(Dispatchers.Main.immediate) {
        if (state != SessionState.CLOSED) signLast()
        close(CloseReason.LEFT, null)
    }

    internal suspend fun close(reason: CloseReason, error: BeamMediaException?) {
        if (state == SessionState.CLOSED) return
        setState(SessionState.CLOSED)
        reconnectJob?.cancel()
        beacons?.stop()
        keyRing?.close()
        for (publication in publications) {
            closePublication(publication, deleteResource = true)
            publication.stop?.invoke()
        }
        publications.clear()
        subscriber?.let { connection ->
            connection.close()
            connection.resource?.let { whip.delete(it, token) }
        }
        subscriber = null
        subscribedTracks.values.forEach { emit(MediaSessionEvent.TrackUnsubscribed(it)) }
        subscribedTracks.clear()
        error?.let { emit(MediaSessionEvent.Error(it)) }
        emit(MediaSessionEvent.Closed(reason, error))
        scope.cancel()
    }
}
