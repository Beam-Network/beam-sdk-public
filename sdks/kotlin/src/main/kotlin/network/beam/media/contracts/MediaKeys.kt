package network.beam.media.contracts

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import java.lang.ref.WeakReference

/** beam-media-keys/v1 (section 7.6): the document every non-local key source returns. */
data class MediaKeyDocument(
    val sessionId: String,
    val senderIndex: Int,
    val senderSlot: Int,
    val currentEpoch: Long,
    val keys: List<EpochKey>,
    val refreshAfterMs: Long,
) {
    class EpochKey(val epoch: Long, val baseKey: ByteArray)

    val currentKey: EpochKey? get() = keys.firstOrNull { it.epoch == currentEpoch }

    companion object {
        const val SCHEMA_VERSION = "beam-media-keys/v1"

        /** Decodes and validates a document strictly (unknown fields refused, every rule of 7.6). */
        fun decode(data: ByteArray): MediaKeyDocument {
            val error = { what: String -> BeamMediaException.InvalidKeyDocument(what) }
            val value = try { StrictJson.parse(data) } catch (e: JsonParseException) { throw error("not JSON") }
            val doc = StrictObject(value, setOf("schema_version", "session_id", "cipher_suite", "sender_index", "sender_slot", "current_epoch",
                "keys", "refresh_after_ms"), "key document", error)
            if (doc.string("schema_version") != SCHEMA_VERSION) throw error("schema_version")
            val sessionId = doc.string("session_id")
            if (!Patterns.id(sessionId)) throw error("session_id")
            if (doc.integer("cipher_suite") != 4L) throw error("cipher_suite")
            val senderIndex = doc.integer("sender_index", 0L..65_535L)
            val senderSlot = doc.integer("sender_slot", 0L..65_535L)
            val currentEpoch = doc.integer("current_epoch")
            val refresh = doc.integer("refresh_after_ms", 1_000L..3_600_000L)
            val items = doc.array("keys")
            if (items.size !in 1..4) throw error("keys")
            val keys = items.map { item ->
                val key = StrictObject(item, setOf("epoch", "base_key"), "key document key", error)
                val hex = key.string("base_key")
                if (!MediaEncoding.isLowerHex(hex, 32)) throw error("base_key")
                EpochKey(key.integer("epoch"), MediaEncoding.fromHex(hex)!!)
            }
            if (keys.none { it.epoch == currentEpoch }) throw error("keys include current_epoch")
            return MediaKeyDocument(sessionId, senderIndex.toInt(), senderSlot.toInt(), currentEpoch, keys, refresh)
        }
    }
}

/** Where an e2ee session's SFrame keys come from (section 7.6). */
interface MediaKeyProvider {
    /** Returns the current document; `knownEpoch` is the newest epoch held (null at first). */
    suspend fun fetchKeys(sessionId: String, token: String, knownEpoch: Long?): MediaKeyDocument
}

/** `key_provider: "customer"`: POST the app's key URL with the media token as Bearer. */
class CustomerBackendKeyProvider(
    private val url: String,
    private val headers: Map<String, String> = emptyMap(),
    private val http: MediaHttp = MediaHttp.default,
) : MediaKeyProvider {
    override suspend fun fetchKeys(sessionId: String, token: String, knownEpoch: Long?): MediaKeyDocument {
        val body = "{\"session_id\":${StrictJson.quote(sessionId)},\"known_epoch\":${knownEpoch?.toString() ?: "null"}}"
        val response = http.send("POST", url, headers + mapOf("Authorization" to "Bearer $token", "Content-Type" to "application/json"),
            body.toByteArray(Charsets.UTF_8))
        if (response.status !in 200..299) throw BeamMediaException.from(response.status, response.body)
        val document = MediaKeyDocument.decode(response.body)
        if (document.sessionId != sessionId) throw BeamMediaException.InvalidKeyDocument("session_id differs")
        return document
    }
}

/**
 * `key_provider: "mls"` with a local MLS group the app runs. This SDK ships no MLS library; an RFC
 * 9420 implementation holding the room group's epoch derives the same keys as the room's agents.
 */
interface MlsGroupKeySource {
    class Secret(val epoch: Long, val exporterSecret: ByteArray)
    class State(val leafIndex: Int, val senderSlot: Int, val current: Secret, val previous: Secret?)

    /** Raw MLS epochs and exporter secrets, the leaf index and this client's sender slot. */
    suspend fun exporterSecrets(): State
}

/** Beam's key epoch is `raw MLS epoch + 1 + epochOffset` (the channel authorization epoch). */
class MlsKeyProvider(private val group: MlsGroupKeySource, private val epochOffset: Long, private val refreshAfterMs: Long = 30_000) : MediaKeyProvider {
    fun beamEpoch(rawEpoch: Long): Long = rawEpoch + 1 + epochOffset

    override suspend fun fetchKeys(sessionId: String, token: String, knownEpoch: Long?): MediaKeyDocument {
        val state = group.exporterSecrets()
        val keys = listOfNotNull(state.current, state.previous).map {
            MediaKeyDocument.EpochKey(beamEpoch(it.epoch), SFrame.baseKeyFromMls(it.exporterSecret))
        }
        return MediaKeyDocument(sessionId, state.leafIndex, state.senderSlot, beamEpoch(state.current.epoch), keys, refreshAfterMs)
    }
}

/** E2EE keys from the customer backend (`key_provider: "customer"`). */
fun customerKeyProvider(url: String, headers: Map<String, String> = emptyMap()): MediaKeyProvider = CustomerBackendKeyProvider(url, headers)

/** A key document callback: (session id, media token, newest epoch held) to a document. */
typealias FetchKeys = suspend (sessionId: String, token: String, knownEpoch: Long?) -> MediaKeyDocument

private class CallbackKeyProvider(private val fetch: FetchKeys) : MediaKeyProvider {
    override suspend fun fetchKeys(sessionId: String, token: String, knownEpoch: Long?) = fetch(sessionId, token, knownEpoch)
}

/** E2EE keys from the customer backend through an app callback returning the document. */
fun customerKeyProvider(fetchKeys: FetchKeys): MediaKeyProvider = CallbackKeyProvider(fetchKeys)

/** E2EE keys from any beam-media-keys/v1 source (a Web Agent gateway, a Studio link, an app channel). */
fun gatewayKeyProvider(fetchKeys: FetchKeys): MediaKeyProvider = CallbackKeyProvider(fetchKeys)

/** E2EE keys from a local MLS group (`key_provider: "mls"`). */
fun mlsKeyProvider(group: MlsGroupKeySource, epochOffset: Long): MediaKeyProvider = MlsKeyProvider(group, epochOffset)

/**
 * The keys of one e2ee session: epoch timings of section 7.5, the sender pair of the first document
 * kept for the life of the encryptors (across epochs and reconnects), refresh at `refresh_after_ms`
 * and after every `participant_left`.
 *
 * It is the session's key context and owns its receive state (section 7.5 "Receiver lifetime",
 * S40): [receivers] holds one bounded receiver per codec, shared by every receive slot of every
 * connection of the session and kept across reconnects, so a frame received before a reconnect is
 * refused as a replay after it. A new session (a new key ring) starts fresh receivers.
 */
class MediaKeyRing(val sessionId: String, @Volatile private var token: String, private val provider: MediaKeyProvider) {
    /** The session's receivers: hand `receivers.receiver(codec)` to every receive slot. */
    val receivers = SFrameSessionReceivers(sessionId)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val lock = Any()
    private var senderPair: Pair<Int, Int>? = null
    private var sending: Pair<Long, ByteArray>? = null
    private var pendingSend: Triple<Long, ByteArray, Long>? = null
    private val held = HashMap<Long, ByteArray>()
    /**
     * Highest `current_epoch` installed; an older document (a late answer of an earlier refresh) is
     * ignored, so the sender never switches back to an older epoch.
     */
    private var latestEpoch: Long? = null
    private val attached = ArrayList<WeakReference<SFrameReceiver>>()
    private var refreshJob: Job? = null
    @Volatile private var closed = false
    var onError: ((Throwable) -> Unit)? = null

    suspend fun start() = refresh()

    fun updateToken(token: String) { this.token = token }

    private val usedTracks = HashSet<Int>()
    private var nextTrack = 4

    /**
     * The SFrame instance of a new encryptor (one per outbound track, never shared): the first
     * encryptor of camera, microphone, screen and screen_audio takes the spec's track number 0-3,
     * every other one the next number from 4 upward, never reused. Null once the 24-bit space is
     * exhausted. Same scheme as the Go and Python server participants.
     */
    fun allocateInstance(source: TrackSource): Int? = synchronized(lock) {
        val track = if (source != TrackSource.CUSTOM && source != TrackSource.MUSIC && source.trackNumber !in usedTracks) {
            source.trackNumber
        } else {
            while (nextTrack in usedTracks) nextTrack++
            if (nextTrack >= 1 shl 24) return@synchronized null
            nextTrack++
        }
        usedTracks += track
        SFrame.instanceForTrack(track)
    }

    /** The sender index and slot of this client (from its first document). */
    val sender: Pair<Int, Int>? get() = synchronized(lock) { senderPair }

    /** The epoch and base key to encrypt with now (switching 1,000 ms after a new epoch arrived). */
    fun currentSendingKey(nowMs: Long = System.currentTimeMillis()): Pair<Long, ByteArray>? = synchronized(lock) {
        val pending = pendingSend
        if (pending != null && nowMs >= pending.third) {
            sending = pending.first to pending.second
            pendingSend = null
        }
        sending
    }

    /**
     * Registers an extra receiver of your own: it gets every held epoch now and every new one when
     * installed. The SDK's receive slots use [receivers] instead (kept across reconnects).
     */
    fun attach(receiver: SFrameReceiver) {
        val keys = synchronized(lock) {
            attached.removeAll { it.get() == null }
            attached.add(WeakReference(receiver))
            HashMap(held)
        }
        for ((epoch, key) in keys) receiver.setEpoch(epoch.toULong(), key)
    }

    fun participantLeft() {
        scope.launch { runCatching { refresh() } }
    }

    fun close() {
        closed = true
        scope.cancel()
    }

    suspend fun refresh() {
        val known = synchronized(lock) { held.keys.maxOrNull() }
        val document = try {
            provider.fetchKeys(sessionId, token, known)
        } catch (error: Throwable) {
            onError?.invoke(error)
            scheduleRefresh(5_000)
            throw error
        }
        install(document)
        scheduleRefresh(document.refreshAfterMs)
    }

    internal fun install(document: MediaKeyDocument, nowMs: Long = System.currentTimeMillis()) {
        val added = ArrayList<Pair<Long, ByteArray>>()
        val live = synchronized(lock) {
            val latest = latestEpoch
            if (latest != null && document.currentEpoch < latest) return
            latestEpoch = document.currentEpoch
            if (senderPair == null) senderPair = document.senderIndex to document.senderSlot
            for (key in document.keys) {
                if (held[key.epoch]?.contentEquals(key.baseKey) == true) continue
                held[key.epoch] = key.baseKey
                added += key.epoch to key.baseKey
            }
            val current = document.currentKey
            val now = sending
            if (current != null) {
                if (now == null) {
                    // The first document: nothing was sent yet, so no receiver can lag behind.
                    sending = current.epoch to current.baseKey
                } else if (now.first != current.epoch || !now.second.contentEquals(current.baseKey)) {
                    pendingSend = Triple(current.epoch, current.baseKey, nowMs + SFrame.SENDER_SWITCH_DELAY_MS)
                }
            }
            attached.mapNotNull { it.get() }
        }
        // A re-installed epoch (a document fetched again after a reconnect) changes nothing; a
        // removed one stays removed.
        for ((epoch, key) in added) receivers.setEpoch(epoch.toULong(), key)
        for (receiver in live) for ((epoch, key) in added) receiver.setEpoch(epoch.toULong(), key)
        if (added.isNotEmpty()) scheduleGrace(document.currentEpoch)
    }

    /** Drops epochs older than the newest one 5,000 ms after it was installed (section 7.5). */
    private fun scheduleGrace(newest: Long) {
        scope.launch {
            delay(SFrame.PREVIOUS_EPOCH_GRACE_MS)
            val (stale, live) = synchronized(lock) {
                val stale = held.keys.filter { it < newest }
                stale.forEach { held.remove(it) }
                stale to attached.mapNotNull { it.get() }
            }
            for (epoch in stale) receivers.removeEpoch(epoch.toULong())
            for (receiver in live) for (epoch in stale) receiver.removeEpoch(epoch.toULong())
        }
    }

    private fun scheduleRefresh(afterMs: Long) {
        if (closed) return
        synchronized(lock) {
            refreshJob?.cancel()
            refreshJob = scope.launch {
                delay(maxOf(afterMs, 1_000))
                runCatching { refresh() }
            }
        }
    }
}
