package network.beam.media.contracts

import kotlinx.coroutines.suspendCancellableCoroutine
import okhttp3.Call
import okhttp3.Callback
import okhttp3.Headers.Companion.toHeaders
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okio.Buffer
import java.io.IOException
import java.util.concurrent.TimeUnit
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/** SDK identity of joins and beacons (section 8.1): `beam-android/<semver>`, platform `android`. */
object BeamMediaSdk {
    const val VERSION = "0.1.0"
    const val SDK = "beam-android/$VERSION"
    const val PLATFORM = "android"
    internal val clientJson = "{\"sdk\":${StrictJson.quote(SDK)},\"platform\":${StrictJson.quote(PLATFORM)}}"
}

/**
 * Every media failure (the browser SDK's `BeamMediaError`). `mediaCode` is the contract or SDK code;
 * `code` the SDK-wide coarse vocabulary.
 */
sealed class BeamMediaException(message: String) : Exception(message) {
    abstract val mediaCode: String

    /** A token_* code from a directory or node (401/403), or a local parse failure. */
    class Token(val tokenCode: MediaTokenErrorCode, val detail: String?) : BeamMediaException(tokenCode.wire + (detail?.let { ": $it" } ?: "")) {
        override val mediaCode: String get() = tokenCode.wire
    }
    /**
     * A directory, node or event-channel code (sections 8.3, 8.4, 8.5). [field] is set on
     * `400 unknown_field` (section 9.2): the first request key the route does not define, as a
     * dotted path (`client.foo`, `rtt_hints.0.x`).
     */
    class Service @JvmOverloads constructor(
        val serviceCode: String,
        val status: Int,
        val detail: String?,
        val retryAfterMs: Long?,
        val field: String? = null,
    ) :
        BeamMediaException("$serviceCode ($status)" + (detail?.let { ": $it" } ?: "")) {
        override val mediaCode: String get() = serviceCode
    }
    class Http(val status: Int) : BeamMediaException("HTTP $status") { override val mediaCode: String get() = "http_$status" }
    /** Not raised on Android (EME ClearKey through Media3); kept for the shared vocabulary. */
    class ProtectedUnsupported : BeamMediaException("protected_unsupported") { override val mediaCode: String get() = "protected_unsupported" }
    class E2eeKeyProviderRequired : BeamMediaException("e2ee_key_provider_required: the session is e2ee, pass options.e2ee") {
        override val mediaCode: String get() = "e2ee_key_provider_required"
    }
    class E2eeUnsupported : BeamMediaException("e2ee_unsupported: frame encryptor unavailable") { override val mediaCode: String get() = "e2ee_unsupported" }
    class InvalidKeyDocument(what: String) : BeamMediaException("invalid beam-media-keys/v1 document: $what") { override val mediaCode: String get() = "invalid_key_document" }
    class InvalidResponse(what: String) : BeamMediaException("invalid response: $what") { override val mediaCode: String get() = "invalid_response" }
    class Manifest(val manifestCode: SegmentManifestErrorCode) : BeamMediaException("segment manifest: ${manifestCode.wire}") {
        override val mediaCode: String get() = manifestCode.wire
    }
    class Integrity(val integrityCode: String) : BeamMediaException("integrity: $integrityCode") { override val mediaCode: String get() = integrityCode }
    class ConnectionFailed(what: String) : BeamMediaException("connection_failed: $what") { override val mediaCode: String get() = "connection_failed" }
    class Timeout(what: String) : BeamMediaException("timeout: $what") { override val mediaCode: String get() = "timeout" }
    class Network(what: String) : BeamMediaException("network: $what") { override val mediaCode: String get() = "network" }
    class Unsupported(what: String) : BeamMediaException("unsupported: $what") { override val mediaCode: String get() = "unsupported" }
    class Closed : BeamMediaException("closed") { override val mediaCode: String get() = "closed" }

    val code: String
        get() = when (this) {
            is Token -> if (tokenCode == MediaTokenErrorCode.ROLE_FORBIDDEN || tokenCode == MediaTokenErrorCode.TRACK_FORBIDDEN) "forbidden" else "auth_failed"
            is Service -> when {
                serviceCode == "rate_limited" || status == 429 -> "rate_limited"
                status == 403 -> "forbidden"
                status == 404 || status == 410 -> "not_found"
                status == 409 -> "conflict"
                status == 400 || status == 415 -> "invalid"
                else -> "unavailable"
            }
            is Http -> when { status >= 500 -> "unavailable"; status == 401 -> "auth_failed"; status == 403 -> "forbidden"; else -> "invalid" }
            is ProtectedUnsupported, is E2eeUnsupported, is Unsupported -> "unsupported"
            is E2eeKeyProviderRequired, is InvalidKeyDocument, is InvalidResponse -> "invalid"
            is Manifest, is Integrity -> "integrity"
            is ConnectionFailed, is Timeout -> "unavailable"
            is Network -> "network"
            is Closed -> "closed"
        }

    /**
     * Whether playback cannot continue past this error by retrying: a token error, a refusal (401/403
     * after the player's own re-join), or an ended, unknown, revoked or unplayable session.
     */
    val endsPlayback: Boolean
        get() = when (this) {
            is Token -> true
            is Service -> status == 401 || status == 403 || serviceCode in FINAL_PLAYBACK_CODES
            is Http -> status == 401 || status == 403 || status == 410
            else -> mediaCode in FINAL_PLAYBACK_CODES
        }

    /**
     * A 401 of a directory or node (token refused, or a playback credential `credential_expired`,
     * `credential_invalid`, `credential_session_mismatch`, whatever the body): playback re-joins and
     * fetches a fresh multivariant playlist (section 12.1).
     */
    val isUnauthorized: Boolean
        get() = when (this) {
            is Token -> tokenCode != MediaTokenErrorCode.ROLE_FORBIDDEN && tokenCode != MediaTokenErrorCode.TRACK_FORBIDDEN
            is Service -> status == 401
            is Http -> status == 401
            else -> false
        }

    /** A node ended an HLS connection for its receipts (S68): a new multivariant request opens another. */
    internal val isReceiptRefusal: Boolean
        get() = this is Service && status == 403 && (serviceCode == "receipt_missing" || serviceCode == "receipt_mismatch")

    /** Whether re-joining the directory (another node, fresh endpoints) may fix it. */
    val shouldRejoin: Boolean
        get() = when (this) {
            is Service -> serviceCode in setOf("session_full", "draining", "topology_expired", "resource_gone", "not_found", "no_capacity", "topology_pending")
            is Network, is Http, is Timeout, is ConnectionFailed -> true
            else -> false
        }

    companion object {
        /** Codes after which a player does not retry (section 8.3, 12.1, 12.2). */
        val FINAL_PLAYBACK_CODES = setOf("session_ended", "session_not_found", "token_revoked", "protected_unsupported")

        /** Maps a non-2xx response of a directory or node (`{"error", "detail", "retry_after_ms"?, "field"?}`). */
        fun from(status: Int, body: ByteArray): BeamMediaException {
            val value = runCatching { StrictJson.parse(body) }.getOrNull() ?: return Http(status)
            val error = value["error"]?.string ?: return Http(status)
            val detail = value["detail"]?.string
            if (error == "protected_unsupported") return ProtectedUnsupported()
            MediaTokenErrorCode.of(error)?.let { return Token(it, detail) }
            val field = value["field"]?.string?.takeIf { it.isNotEmpty() }
            return Service(error, status, detail, value["retry_after_ms"]?.safeInteger, field)
        }
    }
}

/** Why the SDK asks a `TokenSource` function for a token. */
enum class TokenRequestReason { INITIAL, EXPIRED, REJOIN }

/** A media token, or a function the SDK calls for one (the browser SDK's `TokenSource`). */
sealed class TokenSource {
    class Fixed(val token: String) : TokenSource()
    class Provider(val fetch: suspend (TokenRequestReason) -> String) : TokenSource()

    suspend fun resolve(reason: TokenRequestReason): String = when (this) {
        is Fixed -> token
        is Provider -> fetch(reason)
    }

    val canRefresh: Boolean get() = this is Provider

    companion object {
        fun of(token: String): TokenSource = Fixed(token)
        fun of(fetch: suspend (TokenRequestReason) -> String): TokenSource = Provider(fetch)
    }
}

/** A minimal suspending HTTP client over OkHttp (WHIP needs PATCH, which HttpURLConnection lacks). */
class MediaHttp(val client: OkHttpClient) {
    class Response(val status: Int, val headers: Map<String, String>, val body: ByteArray, val url: String) {
        fun header(name: String): String? = headers.entries.firstOrNull { it.key.equals(name, ignoreCase = true) }?.value
    }

    /**
     * Sends a request; a response body larger than `maxBytes` fails with `response_too_large`.
     * `readTimeoutMs` replaces the client's read timeout for this request (an LL-HLS blocking
     * request held at the edge up to its hold limit); `received` gets the body bytes as they arrive.
     */
    suspend fun send(method: String, url: String, headers: Map<String, String> = emptyMap(), body: ByteArray? = null,
                     maxBytes: Long = DEFAULT_MAX_BYTES, readTimeoutMs: Long? = null, received: ((Long) -> Unit)? = null): Response {
        val contentType = headers.entries.firstOrNull { it.key.equals("Content-Type", true) }?.value
        val requestBody = body?.toRequestBody(contentType?.toMediaTypeOrNull())
        val request = Request.Builder().url(url).headers(headers.toHeaders()).method(method, requestBody ?: if (method == "POST" || method == "PATCH") ByteArray(0).toRequestBody() else null).build()
        // newBuilder() shares the client's connection pool and dispatcher; a whole-call timeout
        // shorter than the hold is lengthened too.
        val caller = if (readTimeoutMs == null) client else client.newBuilder().readTimeout(readTimeoutMs, TimeUnit.MILLISECONDS).apply {
            val callMs = client.callTimeoutMillis.toLong()
            if (callMs in 1 until readTimeoutMs) callTimeout(readTimeoutMs + callMs, TimeUnit.MILLISECONDS)
        }.build()
        val call = caller.newCall(request)
        return suspendCancellableCoroutine { continuation ->
            continuation.invokeOnCancellation { call.cancel() }
            call.enqueue(object : Callback {
                override fun onFailure(call: Call, e: IOException) {
                    continuation.resumeWithException(BeamMediaException.Network(e.message ?: "request failed"))
                }

                override fun onResponse(call: Call, response: okhttp3.Response) {
                    val result = try {
                        response.use { resp: okhttp3.Response ->
                            Response(resp.code, resp.headers.toMap(), readCapped(resp, maxBytes, received), resp.request.url.toString())
                        }
                    } catch (error: BeamMediaException) {
                        continuation.resumeWithException(error)
                        return
                    } catch (error: IOException) {
                        continuation.resumeWithException(BeamMediaException.Network(error.message ?: "reading the response failed"))
                        return
                    }
                    continuation.resume(result)
                }
            })
        }
    }

    companion object {
        val default = MediaHttp(OkHttpClient.Builder().readTimeout(30, TimeUnit.SECONDS).build())
        const val DEFAULT_MAX_BYTES = 16L shl 20

        /** Reads at most maxBytes; a longer (or longer announced) body is refused without reading it all. */
        private fun readCapped(response: okhttp3.Response, maxBytes: Long, received: ((Long) -> Unit)?): ByteArray {
            val body = response.body ?: return ByteArray(0)
            if (body.contentLength() > maxBytes) throw BeamMediaException.Integrity("response_too_large")
            val source = body.source()
            if (received != null) {
                val buffer = Buffer()
                while (true) {
                    val count = source.read(buffer, 64L shl 10)
                    if (count < 0) return buffer.readByteArray()
                    received(count)
                    if (buffer.size > maxBytes) throw BeamMediaException.Integrity("response_too_large")
                }
            }
            if (source.request(maxBytes + 1)) throw BeamMediaException.Integrity("response_too_large")
            return source.buffer.readByteArray()
        }
    }
}

// ---- Directory join (sections 8.1, 8.2) ----

enum class MediaTransport(val wire: String) { RTC("rtc"), HLS("hls"), AUTO("auto") }

enum class DeliveryProfile(val wire: String) {
    INTERACTIVE("interactive"), STAGE("stage"), BROADCAST("broadcast"), VOD("vod");

    companion object {
        fun of(wire: String): DeliveryProfile? = entries.firstOrNull { it.wire == wire }
    }
}

data class RttHint(val region: String, val rttMs: Int)

data class MediaProtection(val mode: String, val frameScheme: String?, val keyProvider: String?, val segmentEncryption: String?) {
    val isE2ee: Boolean get() = mode == "e2ee"
    val isProtected: Boolean get() = mode == "protected"
}

data class JoinEndpoint(val nodeId: String, val role: String, val region: String, val url: String, val rank: Int)
data class IceServerInfo(val urls: List<String>, val username: String?, val credential: String?)
/**
 * A `manifest_keys` entry of a join response (section 8.2): the packager, the session its manifests
 * carry and its key. [generation] (recordings only, S32) is the packager generation whose pages
 * under `g<generation>/` this key signed; a live join lists one entry without it.
 */
data class ManifestKey(val nodeId: String, val sessionId: String, val publicKey: String, val generation: Int? = null)

data class JoinResponse(
    val sessionId: String,
    val projectId: String?,
    val deliveryProfile: DeliveryProfile,
    val role: MediaTokenRole,
    val identity: String,
    val topologyEpoch: Long,
    val expiresAtMs: Long,
    val protection: MediaProtection,
    val rtc: Rtc?,
    val hls: Hls?,
    val beacon: Beacon,
    /** The receipt grant to give to nodes (S68): only for a join with `receipt_key`, from a directory that issues grants. */
    val receipts: Receipts? = null,
) {
    data class Rtc(val publish: List<JoinEndpoint>, val subscribe: List<JoinEndpoint>, val iceServers: List<IceServerInfo>)
    data class Hls(val edges: List<JoinEndpoint>, val manifestKeys: List<ManifestKey>, val contentKeyUrl: String?)
    data class Beacon(val url: String, val intervalMs: Long)
    data class Receipts(val grant: String, val intervalMs: Long)

    companion object {
        fun decode(data: ByteArray): JoinResponse {
            val value = try { StrictJson.parse(data) } catch (e: JsonParseException) { throw BeamMediaException.InvalidResponse("join JSON") }
            fun bad(what: String): Nothing = throw BeamMediaException.InvalidResponse("join $what")
            fun str(v: JsonValue?, what: String) = v?.string ?: bad(what)
            fun endpoints(v: JsonValue?, what: String) = (v?.array ?: bad(what)).map {
                JoinEndpoint(str(it["node_id"], "node_id"), str(it["role"], "role"), str(it["region"], "region"), str(it["url"], "url"),
                    it["rank"]?.safeInteger?.toInt() ?: bad("rank"))
            }
            if (value["schema_version"]?.string != "media-join/v1") bad("schema_version")
            val protection = value["protection"] ?: bad("protection")
            val rtc = value["rtc"]?.takeIf { !it.isNull }?.let { rtc ->
                Rtc(endpoints(rtc["publish"], "publish"), endpoints(rtc["subscribe"], "subscribe"),
                    (rtc["ice_servers"]?.array ?: bad("ice_servers")).map { IceServerInfo((it["urls"]?.array ?: bad("urls")).mapNotNull { u -> u.string },
                        it["username"]?.string, it["credential"]?.string) })
            }
            val hls = value["hls"]?.takeIf { !it.isNull }?.let { hls ->
                val keys = (hls["manifest_keys"]?.array ?: bad("manifest_keys")).map {
                    val generation = it["generation"]?.let { value ->
                        (value.safeInteger?.takeIf { g -> g in 1L..64L } ?: bad("manifest_keys generation")).toInt()
                    }
                    ManifestKey(str(it["node_id"], "node_id"), str(it["session_id"], "session_id"), str(it["public_key"], "public_key"), generation)
                }
                if (keys.size > 64) bad("manifest_keys")
                if (value["delivery_profile"]?.string != "vod") {
                    // A live join lists one key, without generation.
                    if (keys.size > 1 || keys.any { it.generation != null }) bad("manifest_keys")
                } else {
                    // A recording names each key's generation, unique and increasing.
                    keys.forEachIndexed { index, key ->
                        val generation = key.generation ?: bad("manifest_keys generation")
                        if (index > 0 && generation <= keys[index - 1].generation!!) bad("manifest_keys generation")
                    }
                }
                Hls(endpoints(hls["edges"], "edges"), keys, hls["content_key_url"]?.string)
            }
            val beacon = value["beacon"] ?: bad("beacon")
            return JoinResponse(
                sessionId = str(value["session_id"], "session_id"),
                projectId = value["project_id"]?.string,
                deliveryProfile = DeliveryProfile.of(str(value["delivery_profile"], "delivery_profile")) ?: bad("delivery_profile"),
                role = MediaTokenRole.of(str(value["role"], "role")) ?: bad("role"),
                identity = str(value["identity"], "identity"),
                topologyEpoch = value["topology_epoch"]?.safeInteger ?: bad("topology_epoch"),
                expiresAtMs = value["expires_at_ms"]?.safeInteger ?: bad("expires_at_ms"),
                protection = MediaProtection(str(protection["mode"], "mode"), protection["frame_scheme"]?.string, protection["key_provider"]?.string,
                    protection["segment_encryption"]?.string),
                rtc = rtc,
                hls = hls,
                beacon = Beacon(str(beacon["url"], "beacon.url"), beacon["interval_ms"]?.safeInteger ?: bad("beacon.interval_ms")),
                receipts = value["receipts"]?.let { receipts ->
                    Receipts(str(receipts["grant"], "receipts.grant"), receipts["interval_ms"]?.safeInteger ?: bad("receipts.interval_ms"))
                },
            )
        }
    }
}

/** `excludeEpoch` (S56): the `topology_epoch` of the join whose endpoints failed; sent with exclusions only. */
internal fun joinRequestJson(transport: MediaTransport, rttHints: List<RttHint>, excludeNodeIds: List<String>, excludeEpoch: Long? = null,
                             receiptKey: String? = null): String {
    val parts = mutableListOf("\"schema_version\":\"media-join/v1\"", "\"transport\":\"${transport.wire}\"")
    if (rttHints.isNotEmpty()) parts += "\"rtt_hints\":[" + rttHints.take(16).joinToString(",") { "{\"region\":${StrictJson.quote(it.region)},\"rtt_ms\":${it.rttMs}}" } + "]"
    if (excludeNodeIds.isNotEmpty()) {
        parts += "\"exclude_node_ids\":[" + excludeNodeIds.takeLast(32).joinToString(",") { StrictJson.quote(it) } + "]"
        if (excludeEpoch != null && excludeEpoch >= 1) parts += "\"exclude_epoch\":$excludeEpoch"
    }
    parts += "\"client\":${BeamMediaSdk.clientJson}"
    if (receiptKey != null) parts += "\"receipt_key\":${StrictJson.quote(receiptKey)}"
    return "{" + parts.joinToString(",") + "}"
}

// ---- QoE beacons (section 9.7) ----

class QoeBeacon(val sessionId: String, val nodeId: String, val transport: String, val periodStartMs: Long, val periodEndMs: Long) {
    var bytesReceived = 0L
    var mediaMs = 0L
    var stalls = 0
    var stallMs = 0L
    var rttMs: Int? = null
    var jitterMs: Int? = null
    var packetLossPpm: Int? = null
    var latencyMs: Int? = null
    var framesDecoded: Long? = null
    var framesDropped: Long? = null
    var bitrateBps: Long? = null
    var renditionId: String? = null
    var edgeSwitches = 0
    val errors = LinkedHashMap<String, Int>()

    /** Nullable fields are written as null, never omitted (strict schema). */
    fun toJson(): String {
        fun n(value: Number?) = value?.toString() ?: "null"
        val errorList = errors.entries.filter { it.value >= 1 }.take(16).joinToString(",") { "{\"code\":${StrictJson.quote(it.key)},\"count\":${it.value}}" }
        return "{\"schema_version\":\"beam-media-qoe/v1\",\"session_id\":${StrictJson.quote(sessionId)},\"node_id\":${StrictJson.quote(nodeId)}," +
            "\"transport\":\"$transport\",\"period_start_ms\":$periodStartMs,\"period_end_ms\":$periodEndMs,\"bytes_received\":${maxOf(0, bytesReceived)}," +
            "\"media_ms\":${maxOf(0, mediaMs)},\"stalls\":${maxOf(0, stalls)},\"stall_ms\":${maxOf(0, stallMs)},\"rtt_ms\":${n(rttMs)},\"jitter_ms\":${n(jitterMs)}," +
            "\"packet_loss_ppm\":${n(packetLossPpm?.coerceIn(0, 1_000_000))},\"latency_ms\":${n(latencyMs)},\"frames_decoded\":${n(framesDecoded)}," +
            "\"frames_dropped\":${n(framesDropped)},\"bitrate_bps\":${n(bitrateBps)},\"rendition_id\":${renditionId?.take(32)?.let(StrictJson::quote) ?: "null"}," +
            "\"edge_switches\":${maxOf(0, edgeSwitches)},\"errors\":[$errorList],\"client\":${BeamMediaSdk.clientJson}}"
    }
}

data class IceResponse(val iceServers: List<IceServerInfo>, val expiresAtMs: Long)
