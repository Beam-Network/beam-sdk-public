package network.beam.media

import android.net.Uri
import android.os.Handler
import android.os.Looper
import android.os.SystemClock
import androidx.annotation.OptIn
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.common.PlaybackException
import androidx.media3.common.Player as Media3Player
import androidx.media3.common.util.UnstableApi
import androidx.media3.datasource.BaseDataSource
import androidx.media3.datasource.DataSource
import androidx.media3.datasource.DataSpec
import androidx.media3.datasource.DefaultHttpDataSource
import androidx.media3.exoplayer.drm.DefaultDrmSessionManager
import androidx.media3.exoplayer.drm.FrameworkMediaDrm
import androidx.media3.exoplayer.drm.HttpMediaDrmCallback
import androidx.media3.datasource.HttpDataSource
import androidx.media3.exoplayer.ExoPlayer
import androidx.media3.exoplayer.analytics.AnalyticsListener
import androidx.media3.exoplayer.hls.HlsMediaSource
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import network.beam.media.contracts.BeaconReporter
import network.beam.media.contracts.BeamMediaException
import network.beam.media.contracts.HlsReceipts
import network.beam.media.contracts.JoinEndpoint
import network.beam.media.contracts.JoinResponse
import network.beam.media.contracts.MediaDirectory
import network.beam.media.contracts.MediaEncoding
import network.beam.media.contracts.MediaHttp
import network.beam.media.contracts.MediaProtection
import network.beam.media.contracts.MediaTokenErrorCode
import network.beam.media.contracts.MediaTransport
import network.beam.media.contracts.QoeBeacon
import network.beam.media.contracts.ReceiptKey
import network.beam.media.contracts.ReceiptRules
import network.beam.media.contracts.SegmentManifest
import network.beam.media.contracts.SegmentManifestErrorCode
import network.beam.media.contracts.SignedEnvelope
import network.beam.media.contracts.TokenRequestReason
import network.beam.media.contracts.TokenSource
import java.io.IOException
import java.net.URI
import java.net.URLEncoder
import java.util.concurrent.ConcurrentHashMap

enum class PlayerState { LOADING, PLAYING, PAUSED, BUFFERING, ENDED, ERROR, CLOSED }

/** Player events (`state.changed`, `edge.changed`, `rendition.changed`, `integrity.failed`, `error`, `closed`). */
sealed class PlayerEvent {
    data class StateChanged(val state: PlayerState) : PlayerEvent()
    data class EdgeChanged(val region: String, val rank: Int) : PlayerEvent()
    data class RenditionChanged(val renditionId: String, val bitrateBps: Int?, val height: Int?) : PlayerEvent()
    data class IntegrityFailed(val code: String, val uri: String) : PlayerEvent()
    data class Error(val error: BeamMediaException) : PlayerEvent()
    data class Closed(val reason: String) : PlayerEvent()
}

data class Rendition(val renditionId: String, val bandwidth: Int, val width: Int?, val height: Int?)

/**
 * What a media playlist says about its objects (URIs relative to the rendition directory): live,
 * the msn of a segment using each init; VOD, the generation and page of every segment and init.
 * Pages (section 11.3) are local to a packager generation: each run of segments with the same
 * EXT-X-MAP is cut into chunks of 256, so the page of a segment comes from the playlist alone.
 */
internal class HlsPlaylistIndex(playlist: String) {
    val initMsn = HashMap<String, Long>()
    val pages = HashMap<String, Long>()

    init {
        var map: String? = null
        var runMap: String? = null
        var started = false
        var generation: Int? = null
        var pagesBefore = 0L
        var inRun = 0L
        for (raw in playlist.lines()) {
            val line = raw.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-MAP:")) MAP_URI.find(line)?.let { map = relative(it.groupValues[1]) }
                continue
            }
            val uri = relative(line)
            val (segmentGeneration, file) = split(uri)
            val (msn, part) = position(file) ?: continue
            if (part != null) continue
            map?.let { initMsn[split(it).second] = msn }
            if (!started || segmentGeneration != generation) {
                started = true
                generation = segmentGeneration
                pagesBefore = 0
                inRun = 0
                runMap = map
            } else if (map != runMap) {
                pagesBefore += (inRun + PAGE_SEGMENTS - 1) / PAGE_SEGMENTS
                inRun = 0
                runMap = map
            }
            val page = pagesBefore + inRun / PAGE_SEGMENTS
            inRun++
            pages[uri] = page
            map?.let { if (it !in pages) pages[it] = page }
        }
    }

    companion object {
        const val PAGE_SEGMENTS = 256L
        private val MAP_URI = Regex("URI=\"([^\"]+)\"")
        private val SEGMENT = Regex("^seg_(\\d+)(?:\\.(\\d+))?\\.m4s$")

        /** `g<g>` → g (1-64), else null. */
        fun generation(directory: String): Int? {
            if (!directory.startsWith("g")) return null
            val value = directory.drop(1).toIntOrNull() ?: return null
            return value.takeIf { it in 1..64 && directory == "g$it" }
        }

        /** `g<g>/<file>` → (g, file); any other URI → (null, uri). */
        fun split(uri: String): Pair<Int?, String> {
            val parts = uri.split("/", limit = 2)
            if (parts.size == 2) generation(parts[0])?.let { return it to parts[1] }
            return null to uri
        }

        /** `seg_<msn>.m4s` → (msn, null), `seg_<msn>.<part>.m4s` → (msn, part), else null. */
        fun position(file: String): Pair<Long, Long?>? {
            val match = SEGMENT.find(file) ?: return null
            val msn = match.groupValues[1].toLongOrNull() ?: return null
            return msn to match.groupValues[2].takeIf { it.isNotEmpty() }?.toLongOrNull()
        }

        private val TAGGED_URI = Regex("[?&]${ReceiptRules.PLAYBACK_TAG_QUERY_PARAMETER}=([A-Za-z0-9_-]{16})(?=[\"&\\s]|$)")

        /** The playback tag the node put on the object URIs of a media playlist (12.4), or null. */
        fun playbackTag(playlist: String): String? = TAGGED_URI.find(playlist)?.groupValues?.get(1)

        /** A playlist URI made relative to its rendition directory (`g<g>/<file>` or `<file>`). */
        fun relative(raw: String): String {
            val bare = raw.trim().substringBefore('?').substringBefore('#')
            val path = if (bare.contains("://")) bare.substringAfter("://").substringAfter('/', "") else bare
            val parts = path.split("/").filter { it.isNotEmpty() && it != "." }
            val file = parts.lastOrNull() ?: return raw
            val parent = parts.getOrNull(parts.size - 2)
            return if (parent != null && generation(parent) != null) "$parent/$file" else file
        }
    }
}

/**
 * Edge selection, credentials and segment integrity of one HLS playback (sections 11.3, 12):
 * requests go to the best-ranked edge; network errors and 5xx move to the next; a 401 re-joins and
 * renews the playback credential; manifests are verified with the join's `manifest_keys` (live: its
 * one key; recording: the key of each packager generation, pages under `<rendition>/g<g>/`) and every
 * object's SHA-256 is checked, a mismatching one refetched from another edge.
 */
internal class HlsIntegrity(
    @Volatile var join: JoinResponse,
    private val http: MediaHttp,
    private val receiptKey: ReceiptKey,
    private val rejoin: suspend (exclude: List<String>) -> JoinResponse,
    private val onEvent: (PlayerEvent) -> Unit,
    now: () -> Long = { SystemClock.elapsedRealtime() },
) {
    private val lock = Any()
    /** The player's delivery receipts (S68). */
    val receipts = HlsReceipts(receiptKey, post = { url, body -> http.send("POST", url, mapOf("Content-Type" to "application/json"), body) },
        now = now).also { it.setGrant(receiptKey.grantOf(join)) }
    /** The playback tag of the latest media playlist (12.4); null: its node tags nothing. */
    @Volatile private var playbackTag: String? = null
    private var edgeIndex = 0
    private val excluded = ArrayList<String>()
    private val hashes = ConcurrentHashMap<String, ConcurrentHashMap<String, String>>()
    /** Per rendition, the live manifests accepted, for the sequence floors (section 11.3, S53). */
    private val floors = ConcurrentHashMap<String, ManifestFloors>()
    /** Re-join pacing and the re-join in flight (single flight: concurrent failures share it). */
    private val pacing = RejoinPacing()
    private var rejoinInFlight: CompletableDeferred<Unit>? = null
    @Volatile private var edgeAnnounced = false
    /** Per rendition, from its latest media playlist (init msns, VOD pages). */
    private val playlists = ConcurrentHashMap<String, HlsPlaylistIndex>()
    private val sizes = ConcurrentHashMap<String, ConcurrentHashMap<String, Long>>()
    /** Per rendition, the target duration (s) its media playlist declares: the hold limit of blocking requests. */
    private val targetDurations = ConcurrentHashMap<String, Double>()
    /** Called with each new token (licence requests use the current one). */
    var onToken: ((String) -> Unit)? = null
    val credentials = ConcurrentHashMap<String, String>()
    @Volatile var renditions: List<Rendition> = emptyList()
    @Volatile var currentRendition: String? = null
    @Volatile var token: String = ""
    // Beacon counters.
    @Volatile var bytes = 0L
    @Volatile var edgeSwitches = 0
    val errors = ConcurrentHashMap<String, Int>()
    @Volatile var nodeId: String? = null

    companion object {
        /** Largest body accepted from an edge for a playlist or manifest. */
        const val MAX_PLAYLIST_BYTES = 8L shl 20
        /** Largest init segment accepted (manifests carry no size for it). */
        const val MAX_INIT_BYTES = 4L shl 20
        /** Holds of a blocking request last at most this many target durations (section 12). */
        const val HOLD_TARGET_DURATIONS = 3.0
        /** Beyond the hold limit: an edge's upstream request may wait this long past its parent's hold. */
        const val HOLD_MARGIN_MS = 10_000L
        /** Before a rendition's playlist was seen: the largest target duration of an encoded ladder. */
        const val UNKNOWN_TARGET_DURATION_S = 15.0
        /** The largest target duration a session can declare (source ladder, 10 s segments, 10 s GOP). */
        const val MAX_TARGET_DURATION_S = 30.0
        private val TARGET_DURATION = Regex("^#EXT-X-TARGETDURATION:\\s*(\\d+(?:\\.\\d+)?)\\s*$", RegexOption.MULTILINE)

        /** `EXT-X-TARGETDURATION` of a media playlist, in seconds. */
        fun targetDuration(playlist: String): Double? =
            TARGET_DURATION.find(playlist)?.groupValues?.get(1)?.toDoubleOrNull()?.takeIf { it.isFinite() && it > 0 }?.coerceAtMost(MAX_TARGET_DURATION_S)
    }

    /**
     * The read timeout of a request for [rendition] with [query]: null for an ordinary request
     * (the client's), and for an LL-HLS blocking request (`_HLS_msn`, `_HLS_part`), which an edge
     * holds until the part it names exists for up to 3 × the target duration (section 12), that
     * hold limit plus a margin (none when the client has no read timeout).
     */
    fun blockingTimeoutMs(rendition: String, query: List<Pair<String, String>>): Long? {
        if (query.none { it.first == "_HLS_msn" || it.first == "_HLS_part" }) return null
        // A client without a read timeout (0) keeps none.
        if (http.client.readTimeoutMillis == 0) return null
        val target = targetDurations[rendition] ?: targetDurations.values.maxOrNull() ?: UNKNOWN_TARGET_DURATION_S
        // One blocking deadline in every player: the hold limit plus the margin.
        return (HOLD_TARGET_DURATIONS * target * 1000).toLong() + HOLD_MARGIN_MS
    }

    val isVod: Boolean get() = join.sessionId.startsWith("mrec_") || join.deliveryProfile.wire == "vod"

    private fun edges(): List<JoinEndpoint> = join.hls?.edges?.sortedBy { it.rank } ?: emptyList()

    fun currentEdge(): JoinEndpoint = synchronized(lock) {
        val list = edges()
        if (list.isEmpty()) throw BeamMediaException.Service("no_capacity", 503, "no HLS edge", null)
        list[edgeIndex % list.size]
    }

    /** `https://<edge>/v1/hls/<session>/` */
    fun base(edge: JoinEndpoint = currentEdge()): String = edge.url.substringBeforeLast('/') + "/"

    fun switchEdge(failed: JoinEndpoint) {
        val next = synchronized(lock) {
            edgeIndex++
            edgeSwitches++
            if (failed.nodeId !in excluded) excluded += failed.nodeId
            edges().let { if (it.isEmpty()) null else it[edgeIndex % it.size] }
        }
        next?.let { onEvent(PlayerEvent.EdgeChanged(it.region, it.rank)) }
    }

    /**
     * Re-joins the directory, paced ([RejoinPacing]) and single flight. A re-join that excludes failed
     * nodes and finds nothing else (`topology_pending`, `no_capacity`) forgives them and asks for the
     * full ranking. `failure` is false for the expiry re-join.
     */
    suspend fun refreshJoin(failure: Boolean = true) {
        var mine = false
        val pending = synchronized(lock) {
            rejoinInFlight ?: CompletableDeferred<Unit>().also {
                rejoinInFlight = it
                mine = true
            }
        }
        if (!mine) return pending.await()
        try {
            val wait = pacing.delayMs(failure)
            if (wait > 0) delay(wait)
            pacing.started(failure)
            val exclude = synchronized(lock) { excluded.takeLast(32) }
            val fresh = try {
                rejoin(exclude)
            } catch (error: BeamMediaException.Service) {
                if (exclude.isEmpty() || error.serviceCode !in setOf("topology_pending", "no_capacity")) {
                    pacing.retryAfter(error.retryAfterMs)
                    throw error
                }
                synchronized(lock) { excluded.clear() }
                rejoin(emptyList())
            }
            synchronized(lock) {
                if (fresh.hls?.manifestKeys != join.hls?.manifestKeys) floors.clear()
                join = fresh
                receipts.setGrant(receiptKey.grantOf(fresh))
                edgeIndex = 0
                excluded.clear()
                credentials.clear()
            }
            pending.complete(Unit)
        } catch (error: Throwable) {
            pending.completeExceptionally(error)
            throw error
        } finally {
            pacing.finished()
            synchronized(lock) { rejoinInFlight = null }
        }
    }

    /**
     * GET a path under `/v1/hls/<session>/` with edge failover; a 401 (any body) surfaces as an
     * unauthorized error (re-join and fresh multivariant playlist), a 403 as is.
     */
    suspend fun fetch(path: String, attempts: Int = 3, maxBytes: Long = MAX_PLAYLIST_BYTES, readTimeoutMs: Long? = null, master: Boolean = false): MediaHttp.Response {
        var last: Exception = BeamMediaException.Network("no edge")
        repeat(attempts) {
            val edge = currentEdge()
            val grant = if (master) receipts.grantFor(token) else null
            val url = (base(edge) + path).let { grant?.addTo(it) ?: it }
            val meter = if (master) receipts.masterRequest(url, grant) else receipts.request(url)
            try {
                val response = http.send("GET", url, maxBytes = maxBytes, readTimeoutMs = readTimeoutMs, received = meter::received)
                if (response.status == 200) meter.opened()
                if (response.status == 401) {
                    val error = BeamMediaException.from(401, response.body)
                    throw if (error.isUnauthorized) error else BeamMediaException.Http(401)
                }
                if (response.status == 403) {
                    val error = BeamMediaException.from(403, response.body)
                    if (error.isReceiptRefusal) receipts.refused(url)
                    throw error
                }
                if (response.status >= 500 || response.status == 429) {
                    last = BeamMediaException.from(response.status, response.body)
                    switchEdge(edge)
                    return@repeat
                }
                bytes += response.body.size
                nodeId = edge.nodeId
                return response
            } catch (error: BeamMediaException.Network) {
                last = error
                switchEdge(edge)
            } catch (error: BeamMediaException.Integrity) {
                // An oversized body: next edge.
                last = error
                switchEdge(edge)
            } finally {
                meter.end()
            }
        }
        refreshJoin()
        throw last
    }

    /**
     * The multivariant playlist with `?token=`; records each rendition's playback credential.
     * `rejoinOnUnauthorized` is false when the caller has just re-joined (one re-join per request).
     */
    suspend fun master(rejoinOnUnauthorized: Boolean = true): ByteArray {
        val response = try {
            fetch("master.m3u8?token=" + URLEncoder.encode(token, "UTF-8"), master = true)
        } catch (error: BeamMediaException) {
            if (!error.isUnauthorized || !rejoinOnUnauthorized) throw error
            refreshJoin()
            fetch("master.m3u8?token=" + URLEncoder.encode(token, "UTF-8"), master = true)
        }
        val text = String(response.body, Charsets.UTF_8)
        if (!text.startsWith("#EXTM3U")) throw BeamMediaException.InvalidResponse("master playlist")
        val found = ArrayList<Rendition>()
        var inf: String? = null
        for (line in text.lines().map { it.trim() }) {
            if (line.startsWith("#EXT-X-STREAM-INF:")) { inf = line; continue }
            if (line.isEmpty() || line.startsWith("#")) continue
            val uri = URI(response.url).resolve(line)
            val parts = uri.path.split("/").filter { it.isNotEmpty() }
            if (parts.size >= 2 && parts.last() == "playlist.m3u8") {
                val rendition = parts[parts.size - 2]
                uri.rawQuery?.split("&")?.firstOrNull { it.startsWith("pc=") }?.let { credentials[rendition] = it.removePrefix("pc=") }
                inf?.let { found += parseRendition(it, rendition) }
            }
            inf = null
        }
        renditions = found
        // The first edge is a selection too: announce it once it served the multivariant playlist.
        if (!edgeAnnounced) {
            edgeAnnounced = true
            currentEdge().let { onEvent(PlayerEvent.EdgeChanged(it.region, it.rank)) }
        }
        return response.body
    }

    private fun parseRendition(inf: String, id: String): Rendition {
        fun attribute(name: String) = Regex("$name=([^,]*)").find(inf)?.groupValues?.get(1)
        val resolution = attribute("RESOLUTION")?.split("x")?.mapNotNull { it.toIntOrNull() }
        return Rendition(id, attribute("BANDWIDTH")?.toIntOrNull() ?: 0, resolution?.getOrNull(0), resolution?.getOrNull(1))
    }

    /** A media playlist with its credential and LL-HLS blocking parameters; loads the matching manifest. */
    suspend fun mediaPlaylist(rendition: String, blocking: List<Pair<String, String>>): ByteArray {
        if (!SegmentManifest.isRenditionId(rendition)) throw BeamMediaException.InvalidResponse("rendition")
        if (currentRendition != rendition) {
            currentRendition = rendition
            val info = renditions.firstOrNull { it.renditionId == rendition }
            onEvent(PlayerEvent.RenditionChanged(rendition, info?.bandwidth, info?.height))
        }
        if (credentials[rendition] == null) master()
        fun query() = (blocking + listOfNotNull(credentials[rendition]?.let { "pc" to it })).joinToString("&") { "${it.first}=${it.second}" }
        val timeout = blockingTimeoutMs(rendition, blocking)
        val response = try {
            fetch("$rendition/playlist.m3u8?${query()}", readTimeoutMs = timeout)
        } catch (error: BeamMediaException) {
            // An expired or refused credential: re-join and a fresh multivariant playlist, once.
            if (error.isReceiptRefusal) {
                // The node ended this connection for its receipts (11.7): a multivariant request opens another.
                credentials.clear()
                master()
            } else {
                if (!error.isUnauthorized) throw error
                refreshJoin()
                master(rejoinOnUnauthorized = false)
            }
            fetch("$rendition/playlist.m3u8?${query()}", readTimeoutMs = timeout)
        }
        val text = String(response.body, Charsets.UTF_8)
        playlists[rendition] = HlsPlaylistIndex(text)
        playbackTag = HlsPlaylistIndex.playbackTag(text)
        val target = targetDuration(text)
        target?.let { targetDurations[rendition] = it }
        receipts.playlist(response.url, target)
        if (!isVod) loadManifest(rendition, blocking.filter { it.first != "_HLS_skip" }, null)
        return response.body
    }

    /** Live: the join's one key (no generation); a recording's generation `g`: that generation's key. */
    private fun manifestKeys(generation: Int?) = (join.hls?.manifestKeys ?: emptyList()).let { keys ->
        when {
            generation != null -> keys.filter { it.generation == generation }
            isVod -> keys
            else -> keys.filter { it.generation == null }.take(1)
        }
    }

    private suspend fun loadManifest(rendition: String, query: List<Pair<String, String>>, page: Long?, generation: Int? = null, retried: Boolean = false) {
        // With the playlist's tag (12.4): untagged, its bytes would belong to no viewer.
        val items = (if (page != null) listOf("page" to page.toString()) else query) +
            listOfNotNull(playbackTag?.let { ReceiptRules.PLAYBACK_TAG_QUERY_PARAMETER to it })
        val prefix = generation?.let { "g$it/" } ?: ""
        val response = fetch(
            "$rendition/${prefix}manifest.json" + if (items.isEmpty()) "" else "?" + items.joinToString("&") { "${it.first}=${it.second}" },
            readTimeoutMs = if (page == null) blockingTimeoutMs(rendition, query) else null,
        )
        val envelope = SignedEnvelope.decode(response.body)
        // Live: the sequence floor and window of the blocking point asked (section 11.3, S53).
        val msn = if (page == null) query.firstOrNull { it.first == "_HLS_msn" }?.second?.toLongOrNull() else null
        val minimum = if (page == null) floors.getOrPut(rendition) { ManifestFloors() }.floor(msn) else 0L
        var lastCode = SegmentManifestErrorCode.ENVELOPE_INVALID
        var wrongWindow = false
        for (key in manifestKeys(generation)) {
            val publicKey = MediaEncoding.decodeB64url(key.publicKey) ?: continue
            try {
                val manifest = SegmentManifest.verify(envelope, publicKey, SegmentManifest.Expectation(key.sessionId, rendition, key.nodeId, minimum, page))
                if (msn != null && manifest.lastMsn != msn) {
                    // The edge's answer to another blocking point: another edge, no re-join.
                    lastCode = SegmentManifestErrorCode.MISMATCH
                    wrongWindow = true
                    break
                }
                if (page == null) floors.getOrPut(rendition) { ManifestFloors() }.accept(manifest.sequence, manifest.firstMsn, manifest.lastMsn)
                val map = hashes.getOrPut(rendition) { ConcurrentHashMap() }
                if (map.size > 4_096) map.clear()
                map[prefix + manifest.initUri] = manifest.initSha256
                manifest.entries.forEach { map[prefix + it.uri] = it.sha256 }
                val sizeMap = sizes.getOrPut(rendition) { ConcurrentHashMap() }
                if (sizeMap.size > 4_096) sizeMap.clear()
                manifest.entries.forEach { sizeMap[prefix + it.uri] = it.bytes }
                return
            } catch (error: BeamMediaException.Manifest) {
                lastCode = error.manifestCode
            }
        }
        if (!retried && (wrongWindow || lastCode == SegmentManifestErrorCode.STALE)) {
            switchEdge(currentEdge()) // a lagging edge, or one answering another blocking point
            return loadManifest(rendition, query, page, generation, retried = true)
        }
        if (!retried && lastCode == SegmentManifestErrorCode.ENVELOPE_INVALID) {
            refreshJoin() // the packager may have changed: new manifest_keys (section 11.3)
            return loadManifest(rendition, query, page, generation, retried = true)
        }
        errors.merge(lastCode.wire, 1) { a, b -> a + b }
        onEvent(PlayerEvent.IntegrityFailed(lastCode.wire, "$rendition/${prefix}manifest.json"))
        throw BeamMediaException.Manifest(lastCode)
    }

    /**
     * An init segment, segment or part, checked against a verified manifest before it is played.
     * [uri] is relative to the rendition directory (`g<g>/<file>` for a recording's objects); [tag] is the
     * playback tag of its URI.
     */
    suspend fun verifiedObject(rendition: String, uri: String, tag: String? = null): ByteArray {
        val file = HlsPlaylistIndex.split(uri).second
        if (!SegmentManifest.isSegmentUri(file) || !SegmentManifest.isRenditionId(rendition)) throw BeamMediaException.InvalidResponse("object name")
        if (hashes[rendition]?.get(uri) == null) loadManifestFor(rendition, uri)
        repeat(2) { attempt ->
            // The response may not exceed the size the signed manifest gives (init: a fixed cap).
            val query = (tag ?: playbackTag)?.let { "?${ReceiptRules.PLAYBACK_TAG_QUERY_PARAMETER}=$it" } ?: ""
            val body = fetch("$rendition/$uri$query", maxBytes = sizes[rendition]?.get(uri) ?: MAX_INIT_BYTES).body
            val expected = hashes[rendition]?.get(uri)?.let(MediaEncoding::fromHex) ?: throw BeamMediaException.Manifest(SegmentManifestErrorCode.MISMATCH)
            if (MediaEncoding.constantTimeEqual(MediaEncoding.sha256(body), expected)) {
                pacing.healthy()
                return body
            }
            errors.merge("segment_hash_mismatch", 1) { a, b -> a + b }
            onEvent(PlayerEvent.IntegrityFailed("segment_hash_mismatch", "$rendition/$uri"))
            if (attempt == 0) switchEdge(currentEdge())
        }
        throw BeamMediaException.Integrity("segment_hash_mismatch")
    }

    /**
     * Live: the blocking manifest of the object's msn/part (`seg_<msn>[.<part>].m4s`), or for an
     * init segment the window at a segment that uses it (a window never spans an init change);
     * VOD: the page of its generation that the playlist places it on.
     */
    private suspend fun loadManifestFor(rendition: String, uri: String) {
        val (generation, file) = HlsPlaylistIndex.split(uri)
        val position = HlsPlaylistIndex.position(file)
        val index = playlists[rendition]
        if (isVod) {
            loadManifest(rendition, emptyList(), index?.pages?.get(uri) ?: 0L, generation)
        } else {
            val msn = position?.first ?: index?.initMsn?.get(file)
            val query = buildList {
                if (msn != null) {
                    add("_HLS_msn" to msn.toString())
                    position?.second?.let { add("_HLS_part" to it.toString()) }
                }
            }
            loadManifest(rendition, query, null)
        }
    }
}

/** Media3 DataSource serving every HLS request of the player through [HlsIntegrity]. */
@OptIn(UnstableApi::class)
internal class VerifyingDataSource(private val integrity: HlsIntegrity) : BaseDataSource(true) {
    private var data: ByteArray = ByteArray(0)
    private var position = 0
    private var uri: Uri? = null

    class Factory(private val integrity: HlsIntegrity) : DataSource.Factory {
        override fun createDataSource(): DataSource = VerifyingDataSource(integrity)
    }

    override fun open(dataSpec: DataSpec): Long {
        transferInitializing(dataSpec)
        uri = dataSpec.uri
        // Paths are relative to /v1/hls/<session>/ on whatever edge is current (failover keeps them).
        val path = dataSpec.uri.path ?: ""
        val marker = path.indexOf("/v1/hls/")
        val relative = if (marker >= 0) path.substring(marker + "/v1/hls/".length).substringAfter('/') else path.trimStart('/')
        val parts = relative.split("/")
        // The player's URIs come from tagged playlists: their tag goes to the edge (12.4).
        val tag = dataSpec.uri.getQueryParameter(ReceiptRules.PLAYBACK_TAG_QUERY_PARAMETER)
        data = try {
            runBlocking {
                when {
                    relative == "master.m3u8" -> integrity.master()
                    parts.size == 2 && parts[1] == "playlist.m3u8" -> {
                        val blocking = listOf("_HLS_msn", "_HLS_part", "_HLS_skip").mapNotNull { name -> dataSpec.uri.getQueryParameter(name)?.let { name to it } }
                        integrity.mediaPlaylist(parts[0], blocking)
                    }
                    parts.size == 2 -> integrity.verifiedObject(parts[0], parts[1], tag)
                    // A recording's object under its generation directory: <rendition>/g<g>/<file>.
                    parts.size == 3 && HlsPlaylistIndex.generation(parts[1]) != null -> integrity.verifiedObject(parts[0], "${parts[1]}/${parts[2]}", tag)
                    else -> throw BeamMediaException.InvalidResponse("unexpected HLS path $relative")
                }
            }
        } catch (error: BeamMediaException) {
            // A final error (token, ended or unknown session, revocation) carries a non-IO code, so the
            // player never mistakes it for a network failure to retry; everything else is a network error.
            val code = if (error.endsPlayback) PlaybackException.ERROR_CODE_UNSPECIFIED else PlaybackException.ERROR_CODE_IO_NETWORK_CONNECTION_FAILED
            throw HttpDataSource.HttpDataSourceException(IOException(error), dataSpec, code, HttpDataSource.HttpDataSourceException.TYPE_OPEN)
        }
        val start = minOf(dataSpec.position, data.size.toLong()).toInt()
        position = start
        val available = data.size - start
        val length = if (dataSpec.length == C.LENGTH_UNSET.toLong()) available.toLong() else minOf(dataSpec.length, available.toLong())
        data = data.copyOfRange(start, start + length.toInt())
        position = 0
        transferStarted(dataSpec)
        return length
    }

    override fun read(buffer: ByteArray, offset: Int, length: Int): Int {
        if (length == 0) return 0
        if (position >= data.size) return C.RESULT_END_OF_INPUT
        val count = minOf(length, data.size - position)
        System.arraycopy(data, position, buffer, offset, count)
        position += count
        bytesTransferred(count)
        return count
    }

    override fun getUri(): Uri? = uri

    override fun close() {
        if (uri != null) transferEnded()
        uri = null
        data = ByteArray(0)
    }
}

/**
 * LL-HLS playback of broadcasts, HLS outputs and recordings (section 12) through Media3 ExoPlayer.
 * Joins declare `client.platform: "android"`; `protected` sessions play through EME ClearKey with
 * the license request sent to `hls.content_key_url` with the media token.
 */
@OptIn(UnstableApi::class)
class Player private constructor(
    /** Attach to a `androidx.media3.ui.PlayerView`. */
    val exoPlayer: ExoPlayer,
    private val integrity: HlsIntegrity,
    private val beacons: BeaconReporter,
) {
    var state = PlayerState.LOADING
        private set
    private val _events = MutableSharedFlow<PlayerEvent>(extraBufferCapacity = 128)
    val events: SharedFlow<PlayerEvent> = _events
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    private var stalls = 0
    private var stallStartMs = 0L
    private var stallMs = 0L
    @Volatile private var droppedFrames = 0L
    /** Consecutive automatic restarts after a playback error, reset once playing again. */
    private var restarts = 0
    private var restartJob: Job? = null
    private var closing = false

    val join: JoinResponse get() = integrity.join
    val sessionId: String get() = join.sessionId
    val protection: MediaProtection get() = join.protection
    val renditions: List<Rendition> get() = integrity.renditions
    val rendition: String? get() = integrity.currentRendition
    /** Distance to the live edge, null for VOD or before playback. */
    val latencyMs: Long? get() = exoPlayer.currentLiveOffset.takeIf { it != C.TIME_UNSET }

    internal fun emit(event: PlayerEvent) { _events.tryEmit(event) }

    private fun setState(newState: PlayerState) {
        if (state == newState || state == PlayerState.CLOSED) return
        state = newState
        emit(PlayerEvent.StateChanged(newState))
    }

    fun play() = exoPlayer.play()
    fun pause() = exoPlayer.pause()

    /** Pins a rendition (`"auto"` or null lets the player adapt). */
    fun setRendition(renditionId: String?) {
        val target = renditions.firstOrNull { it.renditionId == renditionId }
        val builder = exoPlayer.trackSelectionParameters.buildUpon()
        if (renditionId == null || renditionId == "auto" || target == null) {
            builder.setMaxVideoBitrate(Int.MAX_VALUE).setMaxVideoSize(Int.MAX_VALUE, Int.MAX_VALUE)
        } else {
            builder.setMaxVideoBitrate((target.bandwidth * 1.05).toInt())
            if (target.width != null && target.height != null) builder.setMaxVideoSize(target.width, target.height)
        }
        exoPlayer.trackSelectionParameters = builder.build()
    }

    /** Stops playback and beacons (a last beacon covers the final period). */
    suspend fun destroy() = withContext(Dispatchers.Main.immediate) {
        if (state == PlayerState.CLOSED || closing) return@withContext
        // No restart may run on a released player.
        closing = true
        restartJob?.cancel()
        restartJob = null
        exoPlayer.release()
        integrity.receipts.stop()
        beacons.stop()
        val end = System.currentTimeMillis()
        sampleBeacon(end - 1, end)?.let { beacons.send(it) }
        setState(PlayerState.CLOSED)
        emit(PlayerEvent.Closed("destroyed"))
        scope.cancel()
    }

    private fun start() {
        exoPlayer.addListener(object : Media3Player.Listener {
            override fun onPlaybackStateChanged(playbackState: Int) {
                when (playbackState) {
                    Media3Player.STATE_BUFFERING -> {
                        if (state == PlayerState.PLAYING) { stalls++; stallStartMs = System.currentTimeMillis() }
                        setState(PlayerState.BUFFERING)
                    }
                    Media3Player.STATE_ENDED -> setState(PlayerState.ENDED)
                    Media3Player.STATE_READY -> setState(if (exoPlayer.isPlaying) PlayerState.PLAYING else PlayerState.PAUSED)
                    Media3Player.STATE_IDLE -> Unit
                }
            }

            override fun onIsPlayingChanged(isPlaying: Boolean) {
                if (isPlaying) {
                    restarts = 0
                    if (stallStartMs > 0) { stallMs += System.currentTimeMillis() - stallStartMs; stallStartMs = 0 }
                    setState(PlayerState.PLAYING)
                } else if (exoPlayer.playbackState == Media3Player.STATE_READY) setState(PlayerState.PAUSED)
            }

            override fun onPlayerError(error: PlaybackException) {
                val cause = beamCause(error) ?: BeamMediaException.Network(error.message ?: "playback failed")
                if (!closing && restartable(error, cause)) {
                    // Retried: not an error for the app (no Error event, no ERROR state), playback is buffering.
                    setState(PlayerState.BUFFERING)
                    scheduleRestart()
                    return
                }
                setState(PlayerState.ERROR)
                emit(PlayerEvent.Error(cause))
            }
        })
        exoPlayer.addAnalyticsListener(object : AnalyticsListener {
            override fun onDroppedVideoFrames(eventTime: AnalyticsListener.EventTime, count: Int, elapsedMs: Long) { droppedFrames += count }
        })
        beacons.start { start, end -> withContext(Dispatchers.Main.immediate) { sampleBeacon(start, end) } }
        scheduleJoinRefresh()
    }

    /**
     * A network failure (every edge failed, then the re-join's edges too) or a stalled source is not the
     * end of a live session: ExoPlayer stops on it with every renderer, so the whole media source is
     * prepared again (audio and video together, at the live edge; a recording where it was), backing
     * off 2 s doubling to 30 s until playback resumes. Token, session and protection errors stay final.
     */
    private fun restartable(error: PlaybackException, cause: BeamMediaException): Boolean {
        if (cause.endsPlayback) return false
        return error.errorCode in PlaybackException.ERROR_CODE_IO_UNSPECIFIED..PlaybackException.ERROR_CODE_IO_READ_POSITION_OUT_OF_RANGE ||
            error.errorCode == PlaybackException.ERROR_CODE_BEHIND_LIVE_WINDOW
    }

    private fun scheduleRestart() {
        if (restartJob?.isActive == true) return
        val wait = minOf(30_000L, 2_000L shl restarts.coerceAtMost(4))
        restarts++
        restartJob = scope.launch {
            delay(wait)
            if (closing || state == PlayerState.CLOSED || exoPlayer.playerError == null) return@launch
            // Live: back at the live edge. A recording: prepare() keeps the current position (and the
            // play/pause intent and the track selection of a pinned rendition live on the player).
            if (!integrity.isVod) exoPlayer.seekToDefaultPosition()
            exoPlayer.prepare()
        }
    }

    /** The first BeamMediaException in the error's cause chain (the data source wraps it twice). */
    private fun beamCause(error: Throwable): BeamMediaException? {
        var cause: Throwable? = error
        var depth = 0
        while (cause != null && depth < 16) {
            if (cause is BeamMediaException) return cause
            cause = cause.cause
            depth++
        }
        return null
    }

    /** Re-joins at the join's expiry to follow the directory's ranking, without interrupting. */
    private fun scheduleJoinRefresh() {
        scope.launch {
            while (true) {
                delay(maxOf(10_000L, join.expiresAtMs - System.currentTimeMillis()))
                try {
                    withContext(Dispatchers.IO) { integrity.refreshJoin(failure = false) }
                    integrity.currentEdge().let { emit(PlayerEvent.EdgeChanged(it.region, it.rank)) }
                } catch (error: BeamMediaException) {
                    emit(PlayerEvent.Error(error))
                }
            }
        }
    }

    private fun sampleBeacon(start: Long, end: Long): QoeBeacon? {
        val nodeId = integrity.nodeId ?: join.hls?.edges?.firstOrNull()?.nodeId ?: return null
        val beacon = QoeBeacon(join.sessionId, nodeId, "hls", start, end)
        beacon.bytesReceived = integrity.bytes.also { integrity.bytes = 0 }
        beacon.mediaMs = if (exoPlayer.isPlaying) end - start else 0
        beacon.stalls = stalls.also { stalls = 0 }
        beacon.stallMs = stallMs.also { stallMs = 0 }
        beacon.framesDropped = droppedFrames.also { droppedFrames = 0 }
        beacon.bitrateBps = exoPlayer.videoFormat?.bitrate?.takeIf { it > 0 }?.toLong()
        beacon.latencyMs = latencyMs?.toInt()
        beacon.renditionId = integrity.currentRendition
        beacon.edgeSwitches = integrity.edgeSwitches.also { integrity.edgeSwitches = 0 }
        for ((code, count) in integrity.errors) beacon.errors[code] = count
        integrity.errors.clear()
        return beacon
    }

    companion object {
        /** Live catch-up speed after a stall (MediaItem.LiveConfiguration.maxPlaybackSpeed). */
        private const val LIVE_MAX_PLAYBACK_SPEED = 1.5f

        /** Joins a broadcast or a recording (`mrec_…`) and prepares playback. */
        suspend fun load(token: TokenSource, options: MediaOptions): Player {
            val value = token.resolve(TokenRequestReason.INITIAL)
            val receiptKey = ReceiptKey()
            val response = options.directory(receiptKey).join(value, MediaTransport.HLS, options.rttHints)
            return load(token, value, options, response, receiptKey)
        }

        suspend fun load(token: String, options: MediaOptions): Player = load(TokenSource.of(token), options)

        internal suspend fun load(tokenSource: TokenSource, token: String, options: MediaOptions, join: JoinResponse, receiptKey: ReceiptKey): Player =
            withContext(Dispatchers.Main.immediate) {
                val hls = join.hls ?: throw BeamMediaException.InvalidResponse("join response without hls endpoints")
                val directory: MediaDirectory = options.directory(receiptKey)
                lateinit var player: Player
                val handler = Handler(Looper.getMainLooper())
                val integrity = HlsIntegrity(join, options.http, receiptKey, rejoin = { exclude ->
                    // With exclusions, one try: a topology that only lacks the excluded nodes is not waited
                    // out (HlsIntegrity then asks for the full ranking).
                    val timeoutMs = if (exclude.isEmpty()) null else 0L
                    try {
                        directory.join(integrityToken(player), MediaTransport.HLS, options.rttHints, exclude, timeoutMs)
                    } catch (error: BeamMediaException.Token) {
                        if (error.tokenCode != MediaTokenErrorCode.EXPIRED || !tokenSource.canRefresh) throw error
                        val fresh = tokenSource.resolve(TokenRequestReason.EXPIRED)
                        player.integrity.token = fresh
                        player.integrity.onToken?.invoke(fresh)
                        player.beacons.token = fresh
                        directory.join(fresh, MediaTransport.HLS, options.rttHints, exclude, timeoutMs)
                    }
                }, onEvent = { event -> handler.post { player.emit(event) } })
                integrity.token = token
                val mediaItem = MediaItem.Builder().setUri(hls.edges.minByOrNull { it.rank }?.url ?: throw BeamMediaException.InvalidResponse("no edge"))
                if (!integrity.isVod) {
                    // Live: after a stall, play up to 1.5× until back at the target offset (ExoPlayer's
                    // default caps the catch-up at 1.03×, which leaves the viewer far behind live).
                    mediaItem.setLiveConfiguration(MediaItem.LiveConfiguration.Builder().setMaxPlaybackSpeed(LIVE_MAX_PLAYBACK_SPEED).build())
                }
                val sourceFactory = HlsMediaSource.Factory(VerifyingDataSource.Factory(integrity)).setAllowChunklessPreparation(true)
                if (join.protection.isProtected) {
                    // CMAF cbcs with W3C EME ClearKey (section 12.2): licence from content_key_url with
                    // the current media token (the header follows token refreshes).
                    val licenseUrl = hls.contentKeyUrl ?: throw BeamMediaException.InvalidResponse("protected session without content_key_url")
                    val drmCallback = HttpMediaDrmCallback(licenseUrl, DefaultHttpDataSource.Factory())
                    drmCallback.setKeyRequestProperty("Authorization", "Bearer $token")
                    integrity.onToken = { fresh -> drmCallback.setKeyRequestProperty("Authorization", "Bearer $fresh") }
                    val drm = DefaultDrmSessionManager.Builder().setUuidAndExoMediaDrmProvider(C.CLEARKEY_UUID, FrameworkMediaDrm.DEFAULT_PROVIDER).build(drmCallback)
                    sourceFactory.setDrmSessionManagerProvider { drm }
                    mediaItem.setDrmConfiguration(MediaItem.DrmConfiguration.Builder(C.CLEARKEY_UUID).setLicenseUri(licenseUrl).build())
                }
                val exo = ExoPlayer.Builder(options.context).setMediaSourceFactory(sourceFactory).build()
                exo.setMediaItem(mediaItem.build())
                player = Player(exo, integrity, BeaconReporter(join.beacon, token, options.http))
                player.start()
                exo.prepare()
                player
            }

        private fun integrityToken(player: Player): String = player.integrity.token
    }
}
