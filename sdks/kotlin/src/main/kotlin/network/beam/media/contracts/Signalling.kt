package network.beam.media.contracts

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import java.net.URI
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random

/**
 * The stateless edge directory (section 8): `POST {directory}/v1/media/join`. `topology_pending`,
 * `no_capacity` and `rate_limited` are retried for `joinTimeoutMs`.
 */
class MediaDirectory(val baseUrl: String, private val http: MediaHttp = MediaHttp.default, var joinTimeoutMs: Long = 30_000,
                     /** The receipt key joins carry (S68); null: the client joins without one. */
                     private val receiptKey: ReceiptKey? = null) {
    /** `timeoutMs` overrides `joinTimeoutMs` for this join (0: one try). */
    suspend fun join(token: String, transport: MediaTransport = MediaTransport.AUTO, rttHints: List<RttHint> = emptyList(),
                     excludeNodeIds: List<String> = emptyList(), timeoutMs: Long? = null, excludeEpoch: Long? = null): JoinResponse {
        val deadline = System.currentTimeMillis() + (timeoutMs ?: joinTimeoutMs)
        var sentKey = receiptKey?.publicKey?.takeIf { baseUrl !in ReceiptKeyRefusals }
        var body = joinRequestJson(transport, rttHints, excludeNodeIds, excludeEpoch, sentKey).toByteArray(Charsets.UTF_8)
        val budgetKey = "${baseUrl.trimEnd('/')} $token"
        var attempt = 0
        while (true) {
            val budgetWait = JoinBudget.waitMs(budgetKey)
            if (budgetWait > 0) {
                if (System.currentTimeMillis() + budgetWait >= deadline) {
                    throw BeamMediaException.Service("rate_limited", 429, "too many directory joins with this token in the last minute", budgetWait)
                }
                delay(budgetWait + Random.nextLong(0, 500))
                continue
            }
            JoinBudget.spend(budgetKey)
            val response = http.send("POST", baseUrl.trimEnd('/') + "/v1/media/join",
                mapOf("Authorization" to "Bearer $token", "Content-Type" to "application/json"), body)
            if (response.status == 200) return JoinResponse.decode(response.body)
            val error = BeamMediaException.from(response.status, response.body)
            if (sentKey != null && error is BeamMediaException.Service && error.serviceCode == "unknown_field" && error.field == "receipt_key") {
                // A directory from before S68: again at once without the key, and never with it (8.1).
                ReceiptKeyRefusals.add(baseUrl)
                sentKey = null
                body = joinRequestJson(transport, rttHints, excludeNodeIds, excludeEpoch).toByteArray(Charsets.UTF_8)
                continue
            }
            if (error is BeamMediaException.Service && error.serviceCode in setOf("topology_pending", "no_capacity", "rate_limited")) {
                val headerDelay = response.header("Retry-After")?.toLongOrNull()?.times(1000)
                val wait = joinRetryDelayMs(attempt++, error.retryAfterMs ?: headerDelay)
                if (System.currentTimeMillis() + wait < deadline) {
                    delay(wait)
                    continue
                }
            }
            throw error
        }
    }

    companion object {
        /**
         * How long before join attempt `attempt + 1` after a wait code: from 500 ms doubling to 10 s,
         * never below the directory's `retry_after_ms`, plus up to 20 % jitter (so `topology_pending`,
         * whose `retry_after_ms` is short, does not spend the per-token join budget into `rate_limited`).
         */
        fun joinRetryDelayMs(attempt: Int, retryAfterMs: Long?): Long {
            val backoff = minOf(10_000L, 500L shl attempt.coerceIn(0, 5))
            val base = maxOf(backoff, retryAfterMs?.coerceAtLeast(0) ?: 0L)
            return base + (base * 0.2 * Random.nextDouble()).toLong()
        }
    }
}

/**
 * Client-side join budget per directory and token, shared by every player and session of the
 * process: the directory refuses more than `BEAM_MEDIA_DIRECTORY_RATE_TOKEN` (30 by default) joins per
 * token nonce per minute (section 8.1), so several players on one token stay below it together.
 */
internal object JoinBudget {
    private const val BUDGET = 20
    private const val WINDOW_MS = 60_000L
    private val sent = HashMap<String, ArrayDeque<Long>>()

    /** Milliseconds until a join to `key` fits the budget (0: now). */
    @Synchronized
    fun waitMs(key: String, now: Long = System.currentTimeMillis()): Long {
        val times = sent[key] ?: return 0
        while (times.isNotEmpty() && times.first() <= now - WINDOW_MS) times.removeFirst()
        if (times.isEmpty()) {
            sent.remove(key)
            return 0
        }
        return if (times.size < BUDGET) 0 else times.first() + WINDOW_MS - now
    }

    @Synchronized
    fun spend(key: String, now: Long = System.currentTimeMillis()) {
        if (sent.size > 256) sent.entries.removeAll { (it.value.lastOrNull() ?: 0L) <= now - WINDOW_MS }
        sent.getOrPut(key) { ArrayDeque() }.addLast(now)
    }
}

/** Sends a QoE beacon every `beacon.interval_ms` (section 9.7; at least 5 s apart). */
class BeaconReporter(private val beacon: JoinResponse.Beacon, @Volatile var token: String, private val http: MediaHttp = MediaHttp.default) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var job: Job? = null

    fun start(sample: suspend (periodStartMs: Long, periodEndMs: Long) -> QoeBeacon?) {
        stop()
        job = scope.launch {
            var start = System.currentTimeMillis()
            while (isActive) {
                delay(maxOf(beacon.intervalMs, 5_000L))
                val end = System.currentTimeMillis()
                sample(start, end)?.let { send(it) }
                start = end
            }
        }
    }

    fun stop() {
        job?.cancel()
        job = null
    }

    suspend fun send(report: QoeBeacon) {
        runCatching {
            http.send("POST", beacon.url, mapOf("Authorization" to "Bearer $token", "Content-Type" to "application/json"),
                report.toJson().toByteArray(Charsets.UTF_8))
        }
    }
}

// ---- Event channel beam.events.v1 (section 8.4) ----

object MediaEvents {
    const val CHANNEL_LABEL = "beam.events.v1"
    const val MAX_MESSAGE_BYTES = 262_144
}

/**
 * A participant of the session. [kind] is `BOT` for a server-side participant (S63) and [activities] what it does with
 * the media, for consent badges (S65); an older node sends neither (human, none).
 */
data class Participant(val participantId: String, val identity: String, val name: String?, val role: MediaTokenRole, val meta: String?,
                       val joinedAtMs: Long, val kind: ParticipantKind = ParticipantKind.HUMAN,
                       val activities: List<ParticipantActivity> = emptyList())

/** S65: what a participant does with the media. `RECORDING` and `TRANSCRIBING` are for bots only (`forbidden` otherwise). */
enum class ParticipantActivity(val wire: String) {
    RECORDING("recording"), TRANSCRIBING("transcribing"), TRANSLATING("translating"), ASSISTING("assisting");

    companion object {
        const val MAX_COUNT = 4

        fun of(wire: String): ParticipantActivity? = entries.firstOrNull { it.wire == wire }

        /** The set of a `set_activities` command: deduplicated, in canonical order; null above [MAX_COUNT]. */
        fun normalized(activities: Collection<ParticipantActivity>): List<ParticipantActivity>? =
            entries.filter { it in activities }.takeIf { it.size <= MAX_COUNT }
    }
}
data class TrackLayer(val rid: String, val spatial: Int, val width: Int, val height: Int, val maxBitrateBps: Long)
data class TrackInfo(
    val trackId: String,
    val participantId: String,
    val kind: String,
    val source: TrackSource,
    val codec: String,
    val muted: Boolean,
    val layers: List<TrackLayer>,
) {
    val isVideo: Boolean get() = kind == "video"
}
data class ActiveSpeaker(val participantId: String, val trackId: String, val levelDbov: Int)

/** A server message of the event channel. */
sealed class ServerEvent {
    data class Welcome(val participantId: String, val identity: String, val role: MediaTokenRole, val sessionId: String, val nodeId: String,
                       val topologyEpoch: Long, val participants: List<Participant>, val tracks: List<TrackInfo>, val listeners: Int,
                       val snapshotComplete: Boolean) : ServerEvent()
    data class Snapshot(val participants: List<Participant>, val tracks: List<TrackInfo>, val complete: Boolean) : ServerEvent()
    data class ListenerCount(val listeners: Int) : ServerEvent()
    data class ParticipantJoined(val participant: Participant) : ServerEvent()
    data class ParticipantLeft(val participantId: String, val reason: String) : ServerEvent()
    data class ParticipantUpdated(val participant: Participant) : ServerEvent()
    data class TrackPublished(val track: TrackInfo) : ServerEvent()
    data class TrackUnpublished(val trackId: String, val participantId: String) : ServerEvent()
    data class TrackMuted(val trackId: String, val participantId: String, val muted: Boolean) : ServerEvent()
    data class ActiveSpeakers(val speakers: List<ActiveSpeaker>, val dominantId: String?) : ServerEvent()
    data class SlotAssigned(val mid: String, val trackId: String, val participantId: String) : ServerEvent()
    data class SlotReleased(val mid: String) : ServerEvent()
    data class LayerChanged(val trackId: String, val participantId: String, val spatial: Int, val temporal: Int, val reason: String) : ServerEvent()
    data class Migrate(val reason: String, val afterMs: Long) : ServerEvent()
    data class Kicked(val reason: String) : ServerEvent()
    /** [connectionId] (S68): the connection that ends; null: the event channel's own. */
    data class ConnectionClosed(val reason: String, val connectionId: String? = null) : ServerEvent()
    data class Answer(val id: String, val sdp: String) : ServerEvent()
    data class Ack(val id: String) : ServerEvent()
    data class Error(val id: String?, val code: String, val detail: String?) : ServerEvent()
    data class Unknown(val type: String) : ServerEvent()

    companion object {
        private fun participant(v: JsonValue) = Participant(v["participant_id"]!!.string!!, v["identity"]!!.string!!, v["name"]?.string,
            MediaTokenRole.of(v["role"]!!.string!!)!!, v["meta"]?.string, v["joined_at_ms"]!!.safeInteger!!,
            // Values this SDK version does not know read as human / are skipped.
            v["kind"]?.string?.let(ParticipantKind::of) ?: ParticipantKind.HUMAN, v["activities"]?.array?.mapNotNull { it.string?.let(ParticipantActivity::of) } ?: emptyList())

        private fun track(v: JsonValue) = TrackInfo(v["track_id"]!!.string!!, v["participant_id"]!!.string!!, v["kind"]!!.string!!,
            TrackSource.of(v["source"]!!.string!!)!!, v["codec"]!!.string!!, v["muted"]!!.bool!!,
            v["layers"]!!.array!!.map { TrackLayer(it["rid"]!!.string!!, it["spatial"]!!.safeInteger!!.toInt(), it["width"]!!.safeInteger!!.toInt(),
                it["height"]!!.safeInteger!!.toInt(), it["max_bitrate_bps"]!!.safeInteger!!) })

        /** Decodes one message with its `seq`; null when it is not a valid server message. */
        fun decode(text: String): Pair<Long, ServerEvent>? = try {
            val v = StrictJson.parse(text)
            fun s(key: String) = v[key]!!.string!!
            fun i(key: String) = v[key]!!.safeInteger!!
            val seq = i("seq")
            val event = when (val type = s("type")) {
                "welcome" -> Welcome(s("participant_id"), s("identity"), MediaTokenRole.of(s("role"))!!, s("session_id"), s("node_id"), i("topology_epoch"),
                    v["participants"]!!.array!!.map(::participant), v["tracks"]!!.array!!.map(::track), i("listeners").toInt(), v["snapshot_complete"]!!.bool!!)
                "snapshot" -> Snapshot(v["participants"]!!.array!!.map(::participant), v["tracks"]!!.array!!.map(::track), v["complete"]!!.bool!!)
                "listener_count" -> ListenerCount(i("listeners").toInt())
                "participant_joined" -> ParticipantJoined(participant(v["participant"]!!))
                "participant_left" -> ParticipantLeft(s("participant_id"), s("reason"))
                "participant_updated" -> ParticipantUpdated(participant(v["participant"]!!))
                "track_published" -> TrackPublished(track(v["track"]!!))
                "track_unpublished" -> TrackUnpublished(s("track_id"), s("participant_id"))
                "track_muted" -> TrackMuted(s("track_id"), s("participant_id"), v["muted"]!!.bool!!)
                "active_speakers" -> ActiveSpeakers(v["speakers"]!!.array!!.map {
                    ActiveSpeaker(it["participant_id"]!!.string!!, it["track_id"]!!.string!!, it["level_dbov"]!!.safeInteger!!.toInt())
                }, v["dominant_id"]?.string)
                "slot_assigned" -> SlotAssigned(s("mid"), s("track_id"), s("participant_id"))
                "slot_released" -> SlotReleased(s("mid"))
                "layer_changed" -> LayerChanged(s("track_id"), s("participant_id"), v["layer"]!!["spatial"]!!.safeInteger!!.toInt(),
                    v["layer"]!!["temporal"]!!.safeInteger!!.toInt(), s("reason"))
                "migrate" -> Migrate(s("reason"), i("after_ms"))
                "kicked" -> Kicked(s("reason"))
                "connection_closed" -> ConnectionClosed(s("reason"), v["connection_id"]?.string)
                "answer" -> Answer(s("id"), s("sdp"))
                "ack" -> Ack(s("id"))
                "error" -> Error(v["id"]?.string, s("code"), v["detail"]?.string)
                else -> Unknown(type)
            }
            seq to event
        } catch (error: Exception) {
            null
        }
    }
}

/** A client command of the event channel, answered by `ack` or `error` with its id. */
sealed class ClientCommand {
    data class Subscribe(val trackId: String, val mid: String?, val maxSpatial: Int? = null, val maxTemporal: Int? = null,
                         val width: Int? = null, val height: Int? = null) : ClientCommand()
    data class Unsubscribe(val trackId: String) : ClientCommand()
    data class Mute(val trackId: String, val muted: Boolean) : ClientCommand()
    data class MuteParticipant(val participantId: String, val trackId: String?) : ClientCommand()
    data class Kick(val participantId: String, val reason: String?) : ClientCommand()
    data class Offer(val sdp: String) : ClientCommand()
    /** Replaces this participant's activities (S65). */
    data class SetActivities(val activities: List<ParticipantActivity>) : ClientCommand()
    /** One delivery receipt of a connection on this node (S68). */
    class Receipt(val receipt: String) : ClientCommand()

    fun json(id: String): String {
        val q = StrictJson::quote
        fun qn(value: String?) = value?.let(q) ?: "null"
        fun n(value: Int?) = value?.toString() ?: "null"
        return when (this) {
            is Subscribe -> "{\"type\":\"subscribe\",\"id\":${q(id)},\"track_id\":${q(trackId)},\"mid\":${qn(mid)},\"max_spatial\":${n(maxSpatial)}," +
                "\"max_temporal\":${n(maxTemporal)},\"width\":${n(width)},\"height\":${n(height)},\"rid\":null}"
            is Unsubscribe -> "{\"type\":\"unsubscribe\",\"id\":${q(id)},\"track_id\":${q(trackId)}}"
            is Mute -> "{\"type\":\"mute\",\"id\":${q(id)},\"track_id\":${q(trackId)},\"muted\":$muted}"
            is MuteParticipant -> "{\"type\":\"mute_participant\",\"id\":${q(id)},\"participant_id\":${q(participantId)},\"track_id\":${qn(trackId)}}"
            is Kick -> "{\"type\":\"kick\",\"id\":${q(id)},\"participant_id\":${q(participantId)},\"reason\":${qn(reason)}}"
            is Offer -> "{\"type\":\"offer\",\"id\":${q(id)},\"sdp\":${q(sdp)}}"
            is SetActivities -> "{\"type\":\"set_activities\",\"id\":${q(id)},\"activities\":[${activities.joinToString(",") { q(it.wire) }}]}"
            is Receipt -> "{\"type\":\"receipt\",\"id\":${q(id)},\"receipt\":${q(receipt)}}"
        }
    }
}

class EventCommandException(val code: String, val detail: String?) : Exception(detail?.let { "$code: $it" } ?: code)

/**
 * Protocol state of one event channel: `seq` checks, the welcome snapshot (assembled from
 * `snapshot` messages until `complete`), and command ids matched to `ack`, `answer` or `error`.
 */
class EventChannelState(@Volatile private var send: (String) -> Boolean) {
    private val pending = ConcurrentHashMap<String, CompletableDeferred<ServerEvent>>()
    private val nextId = AtomicInteger(1)
    private var lastSeq = 0L
    private var partial: Welcome? = null
    var onEvent: ((ServerEvent) -> Unit)? = null
    var onGap: ((expected: Long, got: Long) -> Unit)? = null

    private class Welcome(val event: ServerEvent.Welcome, val participants: MutableList<Participant>, val tracks: MutableList<TrackInfo>)

    fun receive(text: String) {
        if (text.toByteArray(Charsets.UTF_8).size > MediaEvents.MAX_MESSAGE_BYTES) return
        val (seq, event) = ServerEvent.decode(text) ?: return
        var deliver: ServerEvent? = event
        synchronized(this) {
            val expected = lastSeq + 1
            lastSeq = seq
            if (seq != expected) onGap?.invoke(expected, seq)
            when (event) {
                is ServerEvent.Welcome -> if (!event.snapshotComplete) {
                    partial = Welcome(event, event.participants.toMutableList(), event.tracks.toMutableList())
                    deliver = null
                }
                is ServerEvent.Snapshot -> {
                    val current = partial
                    if (current != null) {
                        current.participants += event.participants
                        current.tracks += event.tracks
                        deliver = if (event.complete) {
                            partial = null
                            current.event.copy(participants = current.participants, tracks = current.tracks, snapshotComplete = true)
                        } else null
                    }
                }
                is ServerEvent.Ack -> pending.remove(event.id)?.complete(event)
                is ServerEvent.Answer -> pending.remove(event.id)?.complete(event)
                is ServerEvent.Error -> event.id?.let { pending.remove(it)?.completeExceptionally(EventCommandException(event.code, event.detail)) }
                else -> Unit
            }
        }
        deliver?.let { onEvent?.invoke(it) }
    }

    /** Sends a command and waits for its `ack` (or `answer` for `offer`); throws on `error`. */
    suspend fun command(command: ClientCommand, timeoutMs: Long = 10_000): ServerEvent {
        val id = "c${nextId.getAndIncrement()}"
        val result = CompletableDeferred<ServerEvent>()
        pending[id] = result
        if (!send(command.json(id))) {
            pending.remove(id)
            throw BeamMediaException.Network("event channel closed")
        }
        return try {
            withTimeout(timeoutMs) { result.await() }
        } catch (error: kotlinx.coroutines.TimeoutCancellationException) {
            pending.remove(id)
            throw BeamMediaException.Timeout("event command $id")
        }
    }

    fun failAll(error: Throwable) {
        val all = pending.values.toList()
        pending.clear()
        all.forEach { it.completeExceptionally(error) }
    }
}

// ---- WHIP / WHEP (section 8.5) ----

/** WHIP (RFC 9725) and WHEP signalling against a node: POST, PATCH (ICE restart), DELETE, ICE route. */
class WhipClient(private val http: MediaHttp = MediaHttp.default) {
    /** [receiptConnection]: the connection to sign receipts for, when the node bound the grant (S68). */
    data class Resource(val endpoint: String, val location: String, val answer: String, val etag: String?, val receiptConnection: String? = null)

    /** [receiptGrant] goes beside the token (S68), in a query parameter nodes from before it ignore. */
    suspend fun post(endpoint: String, offer: String, token: String, trackSources: List<Pair<String, TrackSource>> = emptyList(),
                     receiptGrant: ReceiptGrant? = null): Resource {
        val headers = mutableMapOf("Content-Type" to "application/sdp", "Authorization" to "Bearer $token")
        if (trackSources.isNotEmpty()) headers["Beam-Track-Sources"] = trackSources.joinToString(",") { "${it.first}=${it.second.wire}" }
        val response = http.send("POST", receiptGrant?.addTo(endpoint) ?: endpoint, headers, offer.toByteArray(Charsets.UTF_8))
        if (response.status != 201 && response.status != 200) throw BeamMediaException.from(response.status, response.body)
        val location = response.header("Location") ?: throw BeamMediaException.InvalidResponse("WHIP/WHEP answer without Location")
        val answer = String(response.body, Charsets.UTF_8)
        if (!answer.startsWith("v=")) throw BeamMediaException.InvalidResponse("WHIP/WHEP answer is not SDP")
        val connection = response.header(ReceiptRules.CONNECTION_HEADER)?.takeIf { receiptGrant != null && ReceiptRules.isConnectionId(it) }
        return Resource(endpoint, URI(endpoint).resolve(location).toString(), answer, response.header("ETag"), connection)
    }

    /** `POST <resource>/receipt`, for a client without an event channel on that node (8.5). */
    suspend fun postReceipt(resource: Resource, token: String, receipt: String) {
        val response = http.send("POST", resource.location.substringBefore('?') + "/receipt",
            mapOf("Content-Type" to "application/json", "Authorization" to "Bearer $token"), "{\"receipt\":\"$receipt\"}".toByteArray(Charsets.US_ASCII))
        if (response.status !in 200..299) throw BeamMediaException.from(response.status, response.body)
    }

    /** PATCH with an SDP fragment; an ICE restart returns the node's fragment (200). */
    suspend fun patch(resource: Resource, fragment: String, token: String, iceRestart: Boolean): String? {
        val response = http.send("PATCH", resource.location, mapOf("Content-Type" to "application/trickle-ice-sdpfrag", "Authorization" to "Bearer $token",
            "If-Match" to if (iceRestart) "\"*\"" else (resource.etag ?: "\"*\"")), fragment.toByteArray(Charsets.UTF_8))
        return when (response.status) {
            204 -> null
            200 -> String(response.body, Charsets.UTF_8)
            else -> throw BeamMediaException.from(response.status, response.body)
        }
    }

    suspend fun delete(resource: Resource, token: String) {
        runCatching { http.send("DELETE", resource.location, mapOf("Authorization" to "Bearer $token")) }
    }

    /** `GET /v1/rtc/<session_id>/ice` on the node of a WHIP/WHEP endpoint (TURN credentials). */
    suspend fun ice(endpoint: String, token: String): IceResponse {
        val uri = URI(endpoint)
        val parts = uri.path.split("/").filter { it.isNotEmpty() }
        if (parts.size < 4 || parts[0] != "v1" || parts[1] != "rtc") throw BeamMediaException.InvalidResponse("not a /v1/rtc endpoint")
        val url = URI(uri.scheme, uri.authority, "/v1/rtc/${parts[2]}/ice", null, null).toString()
        val response = http.send("GET", url, mapOf("Authorization" to "Bearer $token"))
        if (response.status != 200) throw BeamMediaException.from(response.status, response.body)
        val value = StrictJson.parse(response.body)
        val servers = (value["ice_servers"]?.array ?: emptyList()).map {
            IceServerInfo(it["urls"]?.array?.mapNotNull { u -> u.string } ?: emptyList(), it["username"]?.string, it["credential"]?.string)
        }
        return IceResponse(servers, value["expires_at_ms"]?.safeInteger ?: 0)
    }
}

/** SDP helpers for trickle ICE fragments (RFC 8840) and ICE restarts over WHIP/WHEP. */
object SdpFragment {
    data class Credentials(val ufrag: String, val pwd: String)

    fun lines(sdp: String): List<String> = sdp.split("\n").map { it.trimEnd('\r') }.filter { it.isNotEmpty() }

    fun credentials(sdp: String): Credentials? {
        val all = lines(sdp)
        val ufrag = all.firstOrNull { it.startsWith("a=ice-ufrag:") }?.removePrefix("a=ice-ufrag:") ?: return null
        val pwd = all.firstOrNull { it.startsWith("a=ice-pwd:") }?.removePrefix("a=ice-pwd:") ?: return null
        return Credentials(ufrag, pwd)
    }

    fun firstMid(sdp: String): String? = lines(sdp).firstOrNull { it.startsWith("a=mid:") }?.removePrefix("a=mid:")

    fun make(credentials: Credentials, mid: String?, candidates: List<String>, endOfCandidates: Boolean): String {
        val out = mutableListOf("a=ice-ufrag:${credentials.ufrag}", "a=ice-pwd:${credentials.pwd}")
        if (mid != null) { out += "m=audio 9 RTP/AVP 0"; out += "a=mid:$mid" }
        candidates.forEach { out += if (it.startsWith("a=")) it else "a=$it" }
        if (endOfCandidates) out += "a=end-of-candidates"
        return out.joinToString("\r\n") + "\r\n"
    }

    /** Applies the node's restart fragment to the previous answer. */
    fun apply(fragment: String, answer: String): String {
        val credentials = credentials(fragment) ?: return answer
        val candidates = lines(fragment).filter { it.startsWith("a=candidate:") || it == "a=end-of-candidates" }
        val out = mutableListOf<String>()
        var inFirstMedia = false
        var added = false
        for (line in lines(answer)) {
            if (line.startsWith("m=")) {
                if (inFirstMedia && !added) { out += candidates; added = true }
                inFirstMedia = !added
            }
            when {
                line.startsWith("a=candidate:") || line == "a=end-of-candidates" -> continue
                line.startsWith("a=ice-ufrag:") -> out += "a=ice-ufrag:${credentials.ufrag}"
                line.startsWith("a=ice-pwd:") -> out += "a=ice-pwd:${credentials.pwd}"
                else -> out += line
            }
        }
        if (!added) out += candidates
        return out.joinToString("\r\n") + "\r\n"
    }
}

// ---- Segment manifests (section 11.3) ----

enum class SegmentManifestErrorCode(val wire: String) { ENVELOPE_INVALID("envelope_invalid"), MISMATCH("manifest_mismatch"), STALE("manifest_stale") }

/** Signed envelope of section 11.1: Ed25519 over `<schema>.<payload>`. */
data class SignedEnvelope(val schema: String, val payload: String, val signature: String) {
    fun open(expected: String, publicKey: ByteArray): ByteArray? {
        if (schema != expected || publicKey.size != 32) return null
        val payloadBytes = MediaEncoding.decodeB64url(payload) ?: return null
        val signatureBytes = MediaEncoding.decodeB64url(signature) ?: return null
        if (signatureBytes.size != 64) return null
        return if (MediaToken.ed25519Verify(publicKey, "$schema.$payload".toByteArray(Charsets.US_ASCII), signatureBytes)) payloadBytes else null
    }

    companion object {
        fun decode(data: ByteArray): SignedEnvelope {
            val value = runCatching { StrictJson.parse(data) }.getOrNull() ?: throw BeamMediaException.Manifest(SegmentManifestErrorCode.ENVELOPE_INVALID)
            val members = value.members
            if (members == null || members.size != 3 || members.map { it.first }.toSet() != setOf("schema", "payload", "signature")) {
                throw BeamMediaException.Manifest(SegmentManifestErrorCode.ENVELOPE_INVALID)
            }
            return SignedEnvelope(value["schema"]?.string ?: throw BeamMediaException.Manifest(SegmentManifestErrorCode.ENVELOPE_INVALID),
                value["payload"]?.string ?: throw BeamMediaException.Manifest(SegmentManifestErrorCode.ENVELOPE_INVALID),
                value["signature"]?.string ?: throw BeamMediaException.Manifest(SegmentManifestErrorCode.ENVELOPE_INVALID))
        }
    }
}

/** beam-segment-manifest/v1 (section 11.3). */
data class SegmentManifest(
    val sessionId: String,
    val nodeId: String,
    val renditionId: String,
    val topologyEpoch: Long,
    val sequence: Long,
    val issuedAtMs: Long,
    val ended: Boolean,
    val firstMsn: Long,
    val lastMsn: Long,
    val page: Pair<Long, Long>?,
    val initUri: String,
    val initSha256: String,
    val entries: List<Entry>,
) {
    data class Entry(val uri: String, val msn: Long, val part: Long?, val sha256: String, val bytes: Long)

    data class Expectation(val sessionId: String, val renditionId: String, val nodeId: String, val minSequence: Long, val page: Long?)

    fun expectedHash(uri: String): String? {
        var expected = if (initUri == uri) initSha256 else null
        for (entry in entries) if (entry.uri == uri) expected = entry.sha256
        return expected
    }

    /** Whether body is the object a verified manifest lists under uri. */
    fun check(uri: String, body: ByteArray): Boolean {
        if (!isSegmentUri(uri)) return false
        val expected = expectedHash(uri)?.let(MediaEncoding::fromHex) ?: return false
        return MediaEncoding.constantTimeEqual(MediaEncoding.sha256(body), expected)
    }

    companion object {
        const val SCHEMA = "beam-segment-manifest/v1"

        fun isSegmentUri(uri: String) = Patterns.charset(uri, 1, 128, "._-")

        /** The versioned name of an init segment whose SHA-256 is [sha256] (lowercase hex), section 12. */
        fun initUriOf(sha256: String) = "init_${sha256.take(16)}.mp4"
        fun isRenditionId(id: String) = id.length in 1..32 && id.all { Patterns.isLowerAlnum(it) || it == '_' || it == '-' }

        /** Decodes a payload with the shape rules of `segmentManifestSchema`. */
        fun decode(data: ByteArray): SegmentManifest {
            val error = { _: String -> BeamMediaException.Manifest(SegmentManifestErrorCode.ENVELOPE_INVALID) }
            val value = runCatching { StrictJson.parse(data) }.getOrNull() ?: throw error("json")
            val o = StrictObject(value, setOf("schema_version", "session_id", "node_id", "rendition_id", "topology_epoch", "sequence", "issued_at_ms",
                "ended", "window", "page", "init", "entries"), "manifest", error)
            if (o.string("schema_version") != SCHEMA) throw error("schema")
            val sessionId = o.string("session_id")
            val nodeId = o.string("node_id")
            val renditionId = o.string("rendition_id")
            if (!Patterns.id(sessionId) || !Patterns.nodeId(nodeId) || !isRenditionId(renditionId)) throw error("ids")
            val epoch = o.integer("topology_epoch", 1L..9_007_199_254_740_991L)
            val sequence = o.integer("sequence", 1L..9_007_199_254_740_991L)
            val issuedAt = o.integer("issued_at_ms")
            val ended = value["ended"]?.bool ?: throw error("ended")
            val window = StrictObject(value["window"] ?: throw error("window"), setOf("first_msn", "last_msn"), "window", error)
            val first = window.integer("first_msn")
            val last = window.integer("last_msn")
            if (last < first) throw error("window")
            val pageValue = value["page"] ?: throw error("page")
            val page = if (pageValue.isNull) null else {
                val p = StrictObject(pageValue, setOf("index", "count"), "page", error)
                val index = p.integer("index")
                val count = p.integer("count", 1L..9_007_199_254_740_991L)
                if (index >= count) throw error("page")
                index to count
            }
            val init = StrictObject(value["init"] ?: throw error("init"), setOf("uri", "sha256"), "init", error)
            val initUri = init.string("uri")
            val initHash = init.string("sha256")
            if (!isSegmentUri(initUri) || !MediaEncoding.isLowerHex(initHash, 64)) throw error("init")
            // Versioned init (S34): init_<first 16 hex digits of its SHA-256>.mp4.
            if (initUri != initUriOf(initHash)) throw error("init")
            val items = o.array("entries")
            if (items.size > 2_048) throw error("entries")
            val entries = items.map { item ->
                val e = StrictObject(item, setOf("uri", "msn", "part", "sha256", "bytes"), "entry", error)
                val uri = e.string("uri")
                val msn = e.integer("msn")
                val partValue = item["part"] ?: throw error("part")
                val part = if (partValue.isNull) null else e.integer("part")
                val hash = e.string("sha256")
                val bytes = e.integer("bytes")
                if (!isSegmentUri(uri) || !MediaEncoding.isLowerHex(hash, 64) || msn < first || msn > last) throw error("entry")
                Entry(uri, msn, part, hash, bytes)
            }
            return SegmentManifest(sessionId, nodeId, renditionId, epoch, sequence, issuedAt, ended, first, last, page, initUri, initHash, entries)
        }

        /** verifySegmentManifest of the reference: signature, shape, binding, then freshness or page. */
        fun verify(envelope: SignedEnvelope, packagerKey: ByteArray, expect: Expectation): SegmentManifest {
            val payload = envelope.open(SCHEMA, packagerKey) ?: throw BeamMediaException.Manifest(SegmentManifestErrorCode.ENVELOPE_INVALID)
            val manifest = decode(payload)
            if (manifest.sessionId != expect.sessionId || manifest.renditionId != expect.renditionId || manifest.nodeId != expect.nodeId) {
                throw BeamMediaException.Manifest(SegmentManifestErrorCode.MISMATCH)
            }
            if (expect.page == null) {
                if (manifest.page != null) throw BeamMediaException.Manifest(SegmentManifestErrorCode.MISMATCH)
                if (manifest.sequence < expect.minSequence) throw BeamMediaException.Manifest(SegmentManifestErrorCode.STALE)
                return manifest
            }
            if (manifest.page == null || manifest.page.first != expect.page || !manifest.ended) throw BeamMediaException.Manifest(SegmentManifestErrorCode.MISMATCH)
            return manifest
        }
    }
}
