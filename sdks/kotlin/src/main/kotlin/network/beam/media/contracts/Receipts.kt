package network.beam.media.contracts

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters
import org.bouncycastle.crypto.signers.Ed25519Signer
import java.net.URI
import java.net.URLEncoder
import java.security.SecureRandom
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

// Delivery receipts, the client's side (docs/media-delivery.md 8.1, 8.2, 11.5, 11.7 and 12.4, S68).
//
// A call, stage or player generates one Ed25519 key in memory and joins with its public half
// (`receipt_key`). A directory that has a grant key answers a receipt grant, which the client gives to
// nodes beside its token; a node that bound it names the connection to sign for, and every
// `interval_ms` the client signs how long it was connected and the media bytes it counted. Without a
// grant, or with a directory or a node from before S68, nothing is signed and nothing else changes.
//
// Receipts never hold media back: one at a time per connection, bounded, a failure counted and
// forgotten. Keys, grants and receipts are never logged.

/** Constants of section 11.7. */
object ReceiptRules {
    const val GRANT_PREFIX = "brg1."
    const val PREFIX = "bmr1."
    const val GRANT_QUERY_PARAMETER = "receipt_grant"
    const val CONNECTION_HEADER = "Beam-Receipt-Connection"
    const val PLAYBACK_TAG_QUERY_PARAMETER = "v"
    const val MIN_INTERVAL_MS = 5_000L
    internal const val GRANT_MAX_LENGTH = 1_024
    internal const val MAX_INTEGER = 9_007_199_254_740_991L
    /** The target duration assumed before a media playlist declares one. */
    internal const val UNKNOWN_TARGET_MS = 6_000L
    /** A pause longer than this many target durations ends an HLS player's connection (11.5). */
    internal const val PAUSE_TARGETS = 3L

    internal fun isConnectionId(value: String) = value.startsWith("c_") && Patterns.charset(value.drop(2), 16, 40, "_-")

    internal fun monotonicMs(): Long = System.nanoTime() / 1_000_000
}

/** What a client signs for one connection: totals since the connection started, never reset. `sequence` from 1, increasing. */
data class Receipt(val session: String, val node: String, val connection: String, val nonce: String, val sequence: Long,
                   val connectedMs: Long, val mediaBytes: Long) {
    /** `bmr1.` B64URL(canonical JSON): these keys in this order, compact, plain integers. */
    fun signingInput(): String {
        require(Patterns.id(session) && Patterns.nodeId(node) && ReceiptRules.isConnectionId(connection) && Patterns.charset(nonce, 16, 64, "_-") &&
            sequence >= 1 && listOf(sequence, connectedMs, mediaBytes).all { it in 0..ReceiptRules.MAX_INTEGER }) { "receipt" }
        // Every string is within JSON's unescaped characters (checked above).
        val payload = "{\"session\":\"$session\",\"node\":\"$node\",\"connection\":\"$connection\",\"nonce\":\"$nonce\"," +
            "\"sequence\":$sequence,\"connected_ms\":$connectedMs,\"media_bytes\":$mediaBytes}"
        return ReceiptRules.PREFIX + MediaEncoding.b64url(payload.toByteArray(Charsets.US_ASCII))
    }
}

/**
 * The grant of a join response, usable with this client's key. [nonce] is the token's it was minted for:
 * the only one it may be presented with.
 */
class ReceiptGrant internal constructor(internal val value: String, internal val session: String, internal val nonce: String, internal val intervalMs: Long) {
    /** The grant to present with [token]: only with the token it names (a renewed one needs a new join). */
    fun presentedWith(token: String): ReceiptGrant? =
        runCatching { MediaToken.parseUnverified(token) }.getOrNull()?.let { if (it.nonce == nonce) this else null }

    /** `endpoint` with the grant: a query parameter, which nodes from before S68 ignore. */
    internal fun addTo(endpoint: String): String =
        endpoint + (if (endpoint.contains('?')) "&" else "?") + ReceiptRules.GRANT_QUERY_PARAMETER + "=" + URLEncoder.encode(value, "UTF-8")
}

/** The receipt key of one call, stage or player: in memory only, kept across its re-joins. */
class ReceiptKey internal constructor(private val key: Ed25519PrivateKeyParameters) {
    constructor() : this(Ed25519PrivateKeyParameters(SecureRandom()))

    val publicKey: String = MediaEncoding.b64url(key.generatePublicKey().encoded)

    /** Receipts the nodes took, and those that failed (tests and diagnostics). */
    internal val accepted = AtomicInteger()
    internal val failed = AtomicInteger()

    internal fun sign(receipt: Receipt): String {
        val input = receipt.signingInput()
        val signer = Ed25519Signer()
        signer.init(true, key)
        val bytes = input.toByteArray(Charsets.US_ASCII)
        signer.update(bytes, 0, bytes.size)
        return input + "." + MediaEncoding.b64url(signer.generateSignature())
    }

    /**
     * The grant of a join response made with this key; null when it offers none, or one that is not for
     * this client (the node checks its signature).
     */
    fun grantOf(join: JoinResponse): ReceiptGrant? {
        val offered = join.receipts ?: return null
        val parts = offered.grant.split(".")
        if (offered.grant.length > ReceiptRules.GRANT_MAX_LENGTH || parts.size != 3 || parts[0] + "." != ReceiptRules.GRANT_PREFIX) return null
        val claims = MediaEncoding.decodeB64url(parts[1])?.let { runCatching { StrictJson.parse(it) }.getOrNull() } ?: return null
        val nonce = claims["nonce"]?.string ?: return null
        if (claims["key"]?.string != publicKey || claims["session"]?.string != join.sessionId) return null
        return ReceiptGrant(offered.grant, join.sessionId, nonce, maxOf(ReceiptRules.MIN_INTERVAL_MS, offered.intervalMs))
    }
}

/** Directories from before S68, which refuse `receipt_key`: not sent to them again by this process (8.1). */
internal object ReceiptKeyRefusals {
    private val refused = ConcurrentHashMap.newKeySet<String>()
    operator fun contains(directory: String) = directory in refused
    fun add(directory: String) { refused += directory }
}

// ---- What is counted ----

/**
 * Adds up the time a connection was connected, on a monotonic clock: holes are left out, but for time in
 * which media arrived, which is connected whatever the state says (11.7).
 */
class ConnectedClock(private val now: () -> Long = ReceiptRules::monotonicMs) {
    private var total = 0L
    private var since: Long? = null
    private var first: Long? = null
    /** The last sample: when, and the total then. */
    private var mark: Pair<Long, Long>? = null

    /** Whether the connection was ever connected. */
    @get:Synchronized
    val started: Boolean get() = first != null

    @Synchronized
    fun set(connected: Boolean) {
        if (connected == (since != null)) return
        val at = now()
        if (connected && first == null) first = at
        since?.let { total += maxOf(0, at - it) }
        since = if (connected) at else null
    }

    /** A reading of the statistics; [arrived]: media came since the last one, so that time was connected. */
    @Synchronized
    fun sample(arrived: Boolean) {
        val start = first ?: return
        val at = now()
        val (from, known) = mark ?: (start to 0L)
        if (arrived) total += maxOf(0, at - from - (sum(at) - known))
        mark = at to sum(at)
    }

    private fun sum(at: Long) = total + (since?.let { maxOf(0, at - it) } ?: 0L)

    @Synchronized
    fun totalMs(): Long = sum(now())
}

/** One reading of a stream's RTP statistics. */
data class RtcStreamReading(val id: String, val bytes: Long, val headerBytes: Long = 0, val retransmittedBytes: Long = 0, val fecBytes: Long = 0) {
    /** Payload and headers, without retransmissions and FEC (11.7). */
    val mediaBytes: Long get() = maxOf(0, bytes + headerBytes - retransmittedBytes - fecBytes)
}

/**
 * A client's running total for one connection: a stream that leaves the statistics keeps its part, one
 * whose counter restarts adds its new value, and the total never goes down.
 */
class RtcClientMediaTotal {
    private val streams = HashMap<String, Pair<Long, Long>>()
    var total = 0L
        private set

    fun update(readings: List<RtcStreamReading>): Long {
        for (reading in readings) {
            val media = reading.mediaBytes
            val last = streams[reading.id]
            total += if (last == null || reading.bytes < last.first) media else maxOf(0, media - last.second)
            streams[reading.id] = reading.bytes to media
        }
        return total
    }
}

/**
 * Connected time of one HLS player on one node (11.5), from its own requests: a request in flight is
 * connected time, a pause of at most three target durations too, a longer one ended the connection at
 * its last answer plus one target duration.
 */
internal class HlsConnectionClock {
    private var ended = 0L
    private var start: Long? = null
    private var lastEnd = 0L
    private var active = 0
    var targetMs = ReceiptRules.UNKNOWN_TARGET_MS

    /** A request starts; true when it opens a connection. */
    fun begin(now: Long): Boolean {
        val opens = start == null || (active == 0 && now > lastEnd + ReceiptRules.PAUSE_TARGETS * targetMs)
        if (opens) {
            ended = totalMs(now)
            start = now
            lastEnd = now
        }
        active++
        return opens
    }

    /** A request ends: answered, failed or cancelled. */
    fun end(now: Long) {
        active = maxOf(0, active - 1)
        lastEnd = maxOf(lastEnd, now)
    }

    /** Whether the connection may still be going on. */
    fun open(now: Long): Boolean = start != null && (active > 0 || now <= lastEnd + ReceiptRules.PAUSE_TARGETS * targetMs)

    /** The time of every connection so far. Never goes down. */
    fun totalMs(now: Long): Long {
        val from = start ?: return ended
        return ended + maxOf(0, (if (active > 0) now else minOf(now, lastEnd + targetMs)) - from)
    }
}

internal fun receiptErrorCode(error: Throwable): String? = when (error) {
    is BeamMediaException -> error.mediaCode
    is EventCommandException -> error.code
    else -> null
}

// ---- WebRTC connections ----

/**
 * The receipts of one WebRTC connection whose node bound the grant. Totals run from its start, through
 * ICE restarts, renegotiations and a suspended app; a new connection has new ones. Everything runs in the
 * caller's scope (the session's thread): statistics are never read after [stop].
 */
class RtcReceipts internal constructor(
    private val key: ReceiptKey,
    private val grant: ReceiptGrant,
    private val node: String,
    /** The connection these receipts are for: `connection_closed.connection_id` names it (8.4). */
    val connection: String,
    /** Whether the connection receives media (a publisher's holes are ICE's alone, 11.5). */
    private val inbound: Boolean,
    private val clock: ConnectedClock,
    private val stats: suspend () -> List<RtcStreamReading>,
    /** Delivers a receipt; throws the node's refusal. */
    private val send: suspend (String) -> Unit,
    private val now: () -> Long = ReceiptRules::monotonicMs,
) {
    private val media = RtcClientMediaTotal()
    private var sequence = 0L
    private var lastSent = now()
    private var busy = false
    private var stopped = false
    private var job: Job? = null

    fun start(scope: CoroutineScope) {
        job = scope.launch {
            while (isActive) {
                delay(SAMPLE_MS)
                poll()
            }
        }
    }

    /**
     * Reads the statistics and signs when the interval has passed (`force`: when 5 s have). A turn that is
     * late signs the whole totals.
     */
    suspend fun poll(force: Boolean = false) {
        if (busy || stopped) return
        busy = true
        try {
            val before = media.total
            media.update(stats())
            clock.sample(inbound && media.total > before)
            val at = now()
            // The interval less half a sample: a turn does not wait for one more because its timer was early.
            val interval = if (force) ReceiptRules.MIN_INTERVAL_MS else maxOf(ReceiptRules.MIN_INTERVAL_MS, grant.intervalMs - SAMPLE_MS / 2)
            // Nothing to sign before the connection was connected once: the node may not know it yet.
            if (stopped || !clock.started || at - lastSent < interval) return
            sequence++
            lastSent = at
            send(key.sign(Receipt(grant.session, node, connection, grant.nonce, sequence, clock.totalMs(), media.total)))
            key.accepted.incrementAndGet()
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Exception) {
            key.failed.incrementAndGet()
            // The connection ended, or it is not receipt-bound: nothing more to sign for. Anything else, a node that
            // does not know the connection yet included, is tried again at the next interval.
            if (receiptErrorCode(error) in setOf("receipt_unbound", "resource_gone")) stop()
        } finally {
            busy = false
        }
    }

    /** Signs the last totals before the client closes the connection, for a moment at most. */
    suspend fun finish() {
        withTimeoutOrNull(FINAL_WAIT_MS) { poll(force = true) }
    }

    fun stop() {
        stopped = true
        job?.cancel()
    }

    companion object {
        /** How often the statistics are read: a stream that leaves them keeps its last reading, at most this old. */
        internal const val SAMPLE_MS = 5_000L
        /** Longest the last receipt holds a close back. */
        internal const val FINAL_WAIT_MS = 300L
    }
}

/**
 * What a `connection_closed` is about (8.4): the event channel's own connection (no id, or its own), one of
 * this session's publications, which is opened again alone, or a connection replaced since.
 */
internal sealed class ClosedConnection {
    data object EventConnection : ClosedConnection()
    data class Publication(val index: Int) : ClosedConnection()
    data object Unknown : ClosedConnection()

    companion object {
        fun of(id: String?, eventConnection: String?, publications: List<String?>): ClosedConnection {
            if (id == null || id == eventConnection) return EventConnection
            val index = publications.indexOf(id)
            if (index >= 0) return Publication(index)
            // Holding no receipts for the event connection, its id is not known here: it may be this one.
            return if (eventConnection == null) EventConnection else Unknown
        }
    }
}

// ---- HLS players ----

/**
 * The receipts of an HLS player: one per player, kept across its edges and re-joins. Requests are
 * measured, never held.
 */
internal class HlsReceipts(
    private val key: ReceiptKey,
    /** POSTs a body to a URL. */
    private val post: suspend (String, ByteArray) -> MediaHttp.Response,
    private val now: () -> Long = ReceiptRules::monotonicMs,
    private val scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO),
) {
    /** One request of the player, measured. */
    inner class Meter internal constructor(private val node: Node?, private val epoch: Epoch?, private val master: Boolean) {
        fun received(bytes: Long) { node?.let { synchronized(lock) { it.bytes += bytes } } }
        fun end() { node?.let { synchronized(lock) { it.clock.end(now()) } } }
        /** The multivariant playlist was answered: its credential is this grant's player from now on. */
        fun opened() { if (master) opened(epoch, node) }
    }

    internal class Totals(val connected: Long, val bytes: Long)
    internal class Connection(val id: String, val node: String, var sequence: Long)

    /** What this player counted on one node, and the connection it signs for there. */
    internal class Node(val url: String) {
        val clock = HlsConnectionClock()
        var bytes = 0L
        /** Where the connection being signed for starts in the totals. */
        var base = Totals(0, 0)
        /** The player opened a connection itself (its first request, a pause, a refusal): where in the totals. */
        var opening: Totals? = null
        var connection: Connection? = null
        /** The node must be asked which connection is current before signing. */
        var ask = true
        var asked = false
        var lastSent = Long.MIN_VALUE / 2
        var lastSigned = -1L
        var answered = false
        var unsupported = false
        /** Failures in a row, and when the next attempt is due after them. */
        var failures = 0
        var notBefore = Long.MIN_VALUE / 2
        var busy = false

        /** Asks again, whatever the node answered before: at its next playlist or tick. */
        fun askAgain() {
            if (unsupported) asked = false
            unsupported = false
            forgive()
        }

        fun forgive() {
            failures = 0
            notBefore = Long.MIN_VALUE / 2
        }
    }

    /** The nodes of one grant: another token is another player to the nodes. */
    internal class Epoch(var grant: ReceiptGrant) {
        val nodes = HashMap<String, Node>()
    }

    private class Answer(val node: String, val connection: String, val sequence: Long)

    private val lock = Any()
    private var grant: ReceiptGrant? = null
    private var epoch: Epoch? = null
    private var job: Job? = null
    private var stopped = false

    /** The grant of the latest join; null when the directory offers none. */
    fun setGrant(grant: ReceiptGrant?) = synchronized(lock) { this.grant = grant }

    /** The grant to append to a multivariant request made with [token]; null: the request carries none. */
    fun grantFor(token: String): ReceiptGrant? = synchronized(lock) { if (stopped) null else grant }?.presentedWith(token)

    /** Measures one request to a node. */
    fun request(url: String): Meter = synchronized(lock) { meter(url, epoch, master = false) }

    /** Measures a multivariant request, which decides whose player the next requests are. */
    fun masterRequest(url: String, grant: ReceiptGrant?): Meter = synchronized(lock) {
        val next = grant?.let { given -> epoch?.takeIf { it.grant.nonce == given.nonce } ?: Epoch(given) }
        meter(url, next, master = true)
    }

    private fun meter(url: String, epoch: Epoch?, master: Boolean): Meter {
        val node = if (stopped || epoch == null) null else node(epoch, url)
        if (node != null) {
            val at = now()
            val before = Totals(node.clock.totalMs(at), node.bytes)
            if (node.clock.begin(at)) {
                node.opening = before
                node.ask = true
            }
        }
        return Meter(node, epoch, master)
    }

    private fun opened(next: Epoch?, node: Node?) = synchronized(lock) {
        if (stopped) return@synchronized
        epoch = next
        // The node may have been upgraded, or have got its receipt keys, since it took none.
        node?.askAgain()
        grant?.let { if (next != null && it.nonce == next.grant.nonce) next.grant = it }
        if (next == null || job != null) return@synchronized
        val interval = next.grant.intervalMs
        job = scope.launch {
            while (isActive) {
                delay(interval)
                flush()
            }
        }
    }

    /** A media playlist was answered: its target duration, and the first time the node can be asked for the connection. */
    fun playlist(url: String, targetDurationS: Double?) {
        val (current, node) = synchronized(lock) {
            val current = epoch
            val node = current?.let { node(it, url) }
            if (stopped || current == null || node == null) return
            if (targetDurationS != null) node.clock.targetMs = (targetDurationS * 1000).toLong()
            if (node.asked) return
            node.asked = true
            current to node
        }
        scope.launch { turn(current, node, sign = false) }
    }

    /** The node refused a media playlist for its receipts (`403`): that connection ended, the next request opens one. */
    fun refused(url: String) = synchronized(lock) {
        val node = epoch?.let { node(it, url) } ?: return@synchronized
        node.opening = Totals(node.clock.totalMs(now()), node.bytes)
        node.ask = true
        // A node that refuses for receipts takes them.
        node.askAgain()
    }

    /** Signs now for every node, at most one receipt per 5 s each. */
    suspend fun flush() = coroutineScope {
        val (current, nodes) = synchronized(lock) { epoch to (epoch?.nodes?.values?.toList() ?: emptyList()) }
        if (current != null) for (node in nodes) launch { turn(current, node, sign = true) }
    }

    /** Stops; the last receipts go out on their own. */
    fun stop() {
        synchronized(lock) {
            if (stopped) return
            stopped = true
            job?.cancel()
        }
        scope.launch { flush() }
    }

    /** The node a request goes to, with its receipt URL: `/v1/hls/<session>/receipt` on the same origin. */
    private fun node(epoch: Epoch, url: String): Node? {
        val uri = runCatching { URI(url.substringBefore('?')) }.getOrNull() ?: return null
        val match = SESSION_PATH.find(uri.path ?: return null) ?: return null
        val origin = "${uri.scheme}://${uri.authority}"
        return epoch.nodes.getOrPut(origin) { Node(origin + match.value + "receipt") }
    }

    /** One turn for one node: asks for the connection when it has to, then signs (`sign`) what changed. */
    private suspend fun turn(epoch: Epoch, node: Node, sign: Boolean) {
        val ask = synchronized(lock) {
            val at = now()
            if (node.busy || node.unsupported || at < node.notBefore) return
            if (sign && node.clock.totalMs(at) + node.bytes == node.lastSigned && !node.clock.open(at)) return
            node.busy = true
            node.ask || node.connection == null
        }
        try {
            if (ask) adopt(node, exchange(epoch, node, null))
            if (!sign) return
            val (receipt, signed) = next(epoch, node) ?: return
            exchange(epoch, node, key.sign(receipt))
            synchronized(lock) { node.lastSigned = signed }
            key.accepted.incrementAndGet()
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Exception) {
            key.failed.incrementAndGet()
            failed(epoch, node, error)
        } finally {
            synchronized(lock) { node.busy = false }
        }
    }

    /** The next receipt of a node's connection, with the totals it covers; null when it is not time. */
    private fun next(epoch: Epoch, node: Node): Pair<Receipt, Long>? = synchronized(lock) {
        val at = now()
        val connection = node.connection
        // `ask`: a request opened another connection meanwhile, signed for at the next turn.
        if (connection == null || node.ask || at - node.lastSent < ReceiptRules.MIN_INTERVAL_MS) return null
        connection.sequence++
        node.lastSent = at
        val connected = node.clock.totalMs(at)
        Receipt(epoch.grant.session, connection.node, connection.id, epoch.grant.nonce, connection.sequence,
            maxOf(0, connected - node.base.connected), maxOf(0, node.bytes - node.base.bytes)) to connected + node.bytes
    }

    private suspend fun exchange(epoch: Epoch, node: Node, receipt: String?): Answer {
        val grant = synchronized(lock) { epoch.grant.value }
        val body = "{\"grant\":\"$grant\",\"receipt\":${receipt?.let { "\"$it\"" } ?: "null"}}"
        val response = withTimeoutOrNull(TIMEOUT_MS) { post(node.url, body.toByteArray(Charsets.US_ASCII)) } ?: throw BeamMediaException.Timeout("receipt")
        if (response.status != 200) throw BeamMediaException.from(response.status, response.body)
        val value = runCatching { StrictJson.parse(response.body) }.getOrNull()
        val connection = value?.get("connection_id")?.string?.takeIf { ReceiptRules.isConnectionId(it) }
        val name = value?.get("node_id")?.string
        if (connection == null || name == null) throw BeamMediaException.InvalidResponse("receipt answer")
        synchronized(lock) {
            node.answered = true
            node.forgive()
        }
        return Answer(name, connection, value["sequence"]?.safeInteger ?: 0)
    }

    private fun adopt(node: Node, answer: Answer) = synchronized(lock) {
        val connection = node.connection
        if (connection != null && connection.id == answer.connection) {
            connection.sequence = maxOf(connection.sequence, answer.sequence)
        } else {
            node.connection = Connection(answer.connection, answer.node, answer.sequence)
            // Opened by a request of this player: its totals start there. Replaced by the node (a late bind): they go on.
            node.opening?.let { node.base = it }
        }
        node.opening = null
        node.ask = false
    }

    private fun failed(epoch: Epoch, node: Node, error: Exception) = synchronized(lock) {
        val code = receiptErrorCode(error)
        if (code == "receipt_connection" || code == "receipt_unbound" || code == "receipt_invalid") {
            node.answered = true
            node.ask = true
        }
        val status = (error as? BeamMediaException.Service)?.status
        if (!node.answered && ((code == "not_found" && status == 404) || (code == "invalid_request" && status == 400))) {
            // A node from before S68 takes no receipts: nothing else says so for good.
            node.unsupported = true
            return@synchronized
        }
        // Asks again at the next tick, then less and less often.
        node.failures++
        if (node.failures == 1) return@synchronized
        val interval = epoch.grant.intervalMs
        node.notBefore = now() + minOf(MAX_BACKOFF_MS, interval shl minOf(6, node.failures - 1)) - interval / 2
    }

    private companion object {
        const val TIMEOUT_MS = 10_000L
        /** Longest between two attempts on a node whose receipt requests keep failing. */
        const val MAX_BACKOFF_MS = 60_000L
        val SESSION_PATH = Regex("^.*/v1/hls/[A-Za-z0-9_-]{1,64}/")
    }
}
