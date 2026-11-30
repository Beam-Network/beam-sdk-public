package network.beam.media

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import network.beam.media.contracts.BeamMediaException
import network.beam.media.contracts.ClientCommand
import network.beam.media.contracts.ClosedConnection
import network.beam.media.contracts.ConnectedClock
import network.beam.media.contracts.EventCommandException
import network.beam.media.contracts.HlsReceipts
import network.beam.media.contracts.JoinResponse
import network.beam.media.contracts.MediaDirectory
import network.beam.media.contracts.MediaEncoding
import network.beam.media.contracts.MediaHttp
import network.beam.media.contracts.MediaToken
import network.beam.media.contracts.MediaTokenClaims
import network.beam.media.contracts.MediaTokenRole
import network.beam.media.contracts.MediaTransport
import network.beam.media.contracts.ReceiptKey
import network.beam.media.contracts.RtcReceipts
import network.beam.media.contracts.RtcStreamReading
import network.beam.media.contracts.ServerEvent
import network.beam.media.contracts.StrictJson
import network.beam.media.contracts.joinRequestJson
import okhttp3.Interceptor
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.ResponseBody.Companion.toResponseBody
import okio.Buffer
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.Collections

/** Delivery receipts of calls and players (docs/media-delivery.md 8.1, 11.7, 12.4, S68). */
class ReceiptsTest {
    private val session = "msn_test0000000000000000000000"
    private val connectionId = "c_5Wq0mYb1kT3xZ8aR"

    /** A token with `nonce` (parsed, never verified, by the SDK). */
    private fun token(nonce: String = "n0nce-subscribe-0001"): String {
        val claims = MediaTokenClaims(aud = "beam-media", kid = "test-key", project = "mprj_test0000000000000000000000", session = session, role = MediaTokenRole.SUBSCRIBE,
            identity = "user-42", iat = 1_798_761_300, exp = 1_798_764_900, nonce = nonce)
        return MediaToken.PREFIX + MediaEncoding.b64url(claims.canonicalPayload()) + "." + MediaEncoding.b64url(ByteArray(64))
    }

    /** A grant as the directory writes it (its signature is the node's to check). */
    private fun grantValue(key: String, nonce: String = "n0nce-subscribe-0001", forSession: String = session): String {
        val payload = "{\"kid\":\"rgk-1\",\"session\":\"$forSession\",\"nonce\":\"$nonce\",\"identity\":\"user-42\",\"role\":\"subscribe\",\"kind\":\"human\"," +
            "\"iat\":1798761300,\"exp\":1798764900,\"key\":\"$key\"}"
        return "brg1." + MediaEncoding.b64url(payload.toByteArray()) + "." + MediaEncoding.b64url(ByteArray(64))
    }

    private fun joinJson(grant: String? = null, manifestKey: String = MediaEncoding.b64url(ByteArray(32))) =
        "{\"schema_version\":\"media-join/v1\",\"session_id\":\"$session\",\"project_id\":\"mprj_test0000000000000000000000\",\"delivery_profile\":\"broadcast\"," +
            "\"role\":\"subscribe\",\"identity\":\"user-42\",\"topology_epoch\":3,\"expires_at_ms\":1798762200000,\"protection\":{\"mode\":\"public\"," +
            "\"frame_scheme\":null,\"key_provider\":null,\"segment_encryption\":null},\"rtc\":null,\"hls\":{\"edges\":[{\"node_id\":\"edge-0\",\"role\":\"edge\"," +
            "\"region\":\"weur\",\"url\":\"https://edge-a.example/v1/hls/$session/master.m3u8\",\"rank\":1}],\"manifest_keys\":[{\"node_id\":\"package-1\"," +
            "\"session_id\":\"$session\",\"public_key\":\"$manifestKey\"}],\"content_key_url\":null},\"beacon\":{\"url\":\"https://directory.example/b\"," +
            "\"interval_ms\":10000}" + (grant?.let { ",\"receipts\":{\"grant\":\"$it\",\"interval_ms\":20000}" } ?: "") + "}"

    private fun join(grant: String? = null, manifestKey: String = MediaEncoding.b64url(ByteArray(32))) =
        JoinResponse.decode(joinJson(grant, manifestKey).toByteArray())

    private fun payload(receipt: String) = StrictJson.parse(MediaEncoding.decodeB64url(receipt.split(".")[1])!!)

    private fun verified(receipt: String, publicKey: String) = MediaToken.ed25519Verify(MediaEncoding.decodeB64url(publicKey)!!,
        receipt.substringBeforeLast('.').toByteArray(), MediaEncoding.decodeB64url(receipt.substringAfterLast('.'))!!)

    /** Answers every request of a MediaHttp from a function and records it. */
    private class Stub(private val answer: (String, String) -> Pair<Int, ByteArray>) {
        val requests: MutableList<Pair<String, String>> = Collections.synchronizedList(ArrayList())
        val http = MediaHttp(OkHttpClient.Builder().addInterceptor(Interceptor { chain ->
            val url = chain.request().url.toString()
            val body = Buffer().also { chain.request().body?.writeTo(it) }.readUtf8()
            requests += url to body
            val (status, data) = answer(url, body)
            okhttp3.Response.Builder().request(chain.request()).protocol(Protocol.HTTP_1_1).code(status).message("stub").body(data.toResponseBody()).build()
        }).build())
    }

    private fun path(url: String) = url.substringBefore('?').substringAfterLast('/')

    private fun query(url: String, name: String) = url.substringAfter('?', "").split("&").filter { it.startsWith("$name=") }.map { it.removePrefix("$name=") }

    private fun eventually(check: () -> Boolean) = runBlocking {
        repeat(300) { if (!check()) delay(10) }
        assertTrue(check())
    }

    @Test
    fun grantOfAJoin() {
        val key = ReceiptKey()
        val grant = key.grantOf(join(grantValue(key.publicKey)))!!
        assertEquals(20_000L, grant.intervalMs)
        assertNotNull(grant.presentedWith(token()))
        assertNull("a renewed token needs a new join", grant.presentedWith(token("n0nce-subscribe-0002")))
        assertNull(key.grantOf(join()))
        for (value in listOf(grantValue("other"), grantValue(key.publicKey, forSession = "msn_other"), "bmt1.a.b", "brg1.x")) assertNull(key.grantOf(join(value)))
        assertEquals("https://sfu.example/whep?receipt_grant=${grant.value}", grant.addTo("https://sfu.example/whep"))
        assertEquals("https://sfu.example/whep?a=1&receipt_grant=${grant.value}", grant.addTo("https://sfu.example/whep?a=1"))
    }

    @Test
    fun wireForms() {
        assertFalse(joinRequestJson(MediaTransport.RTC, emptyList(), emptyList()).contains("receipt_key"))
        assertTrue(joinRequestJson(MediaTransport.RTC, emptyList(), emptyList(), receiptKey = "k").endsWith(",\"receipt_key\":\"k\"}"))
        assertEquals("{\"type\":\"receipt\",\"id\":\"r-1\",\"receipt\":\"bmr1.a.b\"}", ClientCommand.Receipt("bmr1.a.b").json("r-1"))
    }

    /** A join refused for `receipt_key` is repeated at once without it; the directory is not sent it again. */
    @Test
    fun joinWithoutTheKeyOnAnOlderDirectory() = runBlocking {
        val stub = Stub { _, body ->
            if (body.contains("receipt_key")) 400 to "{\"error\":\"unknown_field\",\"detail\":null,\"field\":\"receipt_key\"}".toByteArray()
            else 200 to joinJson().toByteArray()
        }
        repeat(2) { assertNull(MediaDirectory("https://old-directory.example", stub.http, receiptKey = ReceiptKey()).join(token()).receipts) }
        assertEquals(listOf(true, false, false), stub.requests.map { it.second.contains("receipt_key") })
    }

    // ---- WebRTC connections ----

    private class Box {
        var at = 0L
        var streams = emptyList<RtcStreamReading>()
        val sent = ArrayList<String>()
        var failure: Exception? = null
        var hang: CompletableDeferred<Unit>? = null
    }

    private fun connection(box: Box, inbound: Boolean = true): Triple<RtcReceipts, ReceiptKey, ConnectedClock> {
        val key = ReceiptKey()
        val clock = ConnectedClock { box.at }
        val receipts = RtcReceipts(key, key.grantOf(join(grantValue(key.publicKey)))!!, "sfu-1", connectionId, inbound, clock, stats = { box.streams }, send = {
            box.sent += it
            box.hang?.await()
            box.failure?.let { failure -> throw failure }
        }, now = { box.at })
        return Triple(receipts, key, clock)
    }

    /**
     * Cumulative totals: vanished and restarted streams, a hole of an ICE restart, a late (throttled or
     * suspended) turn; at most one receipt per interval.
     */
    @Test
    fun receiptsOfAConnection() = runBlocking {
        val box = Box()
        val (receipts, key, clock) = connection(box)
        clock.set(true)
        box.at = 10_000
        receipts.poll()
        assertTrue(box.sent.isEmpty())
        box.at = 20_000
        box.streams = listOf(RtcStreamReading("a", 1_000, 100), RtcStreamReading("b", 500, 50))
        receipts.poll()
        box.at = 25_000
        receipts.poll()
        clock.set(false)
        box.at = 36_500
        receipts.poll() // no media in the hole
        clock.set(true)
        box.at = 40_000
        box.streams = listOf(RtcStreamReading("a", 1_500, 150))
        receipts.poll()
        box.at = 140_000 // suspended meanwhile
        box.streams = listOf(RtcStreamReading("a", 200, 20))
        receipts.poll()
        val payloads = box.sent.map(::payload)
        assertEquals(listOf(1L, 2L, 3L), payloads.map { it["sequence"]!!.integer })
        assertEquals(listOf(20_000L, 28_500L, 128_500L), payloads.map { it["connected_ms"]!!.integer })
        assertEquals(listOf(1_650L, 2_200L, 2_420L), payloads.map { it["media_bytes"]!!.integer })
        assertTrue(box.sent.all { verified(it, key.publicKey) })
        assertEquals(3, key.accepted.get())
    }

    @Test
    fun receiptsAreBoundedAndFailSilently() = runBlocking {
        val box = Box()
        val (receipts, _, clock) = connection(box)
        clock.set(true)
        box.hang = CompletableDeferred()
        box.at = 20_000
        val started = System.nanoTime()
        receipts.finish()
        assertTrue("the last receipt holds a leave for a moment at most", System.nanoTime() - started < 2_000_000_000)
        val turn = launch { box.at = 60_000; receipts.poll() }
        delay(20)
        box.at = 90_000
        receipts.poll() // the one before has not been answered: one at a time
        assertEquals(2, box.sent.size)
        turn.cancel()

        val other = Box()
        val (failing, key, failingClock) = connection(other)
        failingClock.set(true)
        other.failure = EventCommandException("rate_limited", null)
        other.at = 20_000
        failing.poll()
        other.failure = BeamMediaException.Service("receipt_unbound", 404, null, null)
        other.at = 40_000
        failing.poll()
        other.at = 60_000
        failing.poll()
        assertEquals("stops where the node knows no such connection", 2, other.sent.size)
        assertEquals(2, key.failed.get())
    }

    // ---- HLS ----

    /** The receipt side of an HLS node. */
    private inner class FakeEdge(private val node: String) {
        var connection: String? = null
        var old = false
        val posts: MutableList<String> = Collections.synchronizedList(ArrayList())
        val receipts: MutableList<String> = Collections.synchronizedList(ArrayList())
        private var sequence = 0L
        private var of: String? = null

        fun answer(body: String): MediaHttp.Response {
            fun response(status: Int, text: String) = MediaHttp.Response(status, emptyMap(), text.toByteArray(), "")
            fun error(status: Int, code: String) = response(status, "{\"error\":\"$code\",\"detail\":null}")
            posts += body
            if (old) return error(404, "not_found")
            val current = connection ?: return error(404, "receipt_unbound")
            if (of != current) { of = current; sequence = 0 }
            StrictJson.parse(body)["receipt"]?.string?.let { receipt ->
                val payload = payload(receipt)
                if (payload["connection"]!!.string != current) return error(409, "receipt_connection")
                if (payload["sequence"]!!.integer!! <= sequence) return error(400, "receipt_invalid")
                sequence = payload["sequence"]!!.integer!!
                receipts += receipt
            }
            return response(200, "{\"node_id\":\"$node\",\"connection_id\":\"$current\",\"sequence\":$sequence}")
        }

        val last get() = payload(receipts.last())
    }

    /** Asks for its connection, signs time and body bytes, follows a pause, a late bind and another node. */
    @Test
    fun receiptsOfAPlayer() = runBlocking {
        var at = 0L
        val key = ReceiptKey()
        val edges = mapOf("edge-a.example" to FakeEdge("edge-a"), "edge-b.example" to FakeEdge("edge-b"))
        val receipts = HlsReceipts(key, post = { url, body ->
            assertTrue(url, url.endsWith(".example/v1/hls/$session/receipt"))
            edges[url.substringAfter("://").substringBefore('/')]!!.answer(String(body))
        }, now = { at }, scope = CoroutineScope(SupervisorJob() + Dispatchers.IO))
        receipts.setGrant(key.grantOf(join(grantValue(key.publicKey))))
        val grant = receipts.grantFor(token())!!
        val a = "https://edge-a.example/v1/hls/$session/720p/playlist.m3u8?pc=x"
        val b = "https://edge-b.example/v1/hls/$session/720p/playlist.m3u8?pc=x"
        fun load(url: String, bytes: Long, ms: Long, master: Boolean = false) {
            val meter = if (master) receipts.masterRequest(url, grant) else receipts.request(url)
            at += ms
            meter.received(bytes)
            if (master) meter.opened()
            meter.end()
        }
        val edge = edges["edge-a.example"]!!
        edge.connection = "c_aaaaaaaaaaaaaaaa1"
        load(a, 500, 100, master = true)
        load(a, 800, 100)
        receipts.playlist(a, 6.0)
        eventually { edge.posts.size == 1 }
        delay(20)
        assertTrue(edge.receipts.isEmpty())
        at += 9_700
        load(a, 10_000, 100)
        receipts.flush()
        assertEquals(listOf(10_000L, 11_300L), listOf(edge.last["connected_ms"]!!.integer, edge.last["media_bytes"]!!.integer))
        assertTrue(verified(edge.receipts[0], key.publicKey))

        // Failover: the credential only; the totals of that node.
        val next = edges["edge-b.example"]!!
        next.connection = "c_bbbbbbbbbbbbbbbb1"
        at += 1_000
        load(b, 900, 100)
        receipts.playlist(b, 6.0)
        eventually { next.posts.size == 1 }
        delay(20)
        at += 5_900
        load(b, 5_000, 100)
        receipts.flush()
        assertEquals(5_900L, next.last["media_bytes"]!!.integer)
        assertEquals("edge-b", next.last["node"]!!.string)

        // The node replaced the connection (a late bind): 409, then a new sequence and the totals go on.
        next.connection = "c_bbbbbbbbbbbbbbbb2"
        at += 6_000
        load(b, 1_000, 100)
        receipts.flush()
        at += 6_000
        load(b, 1_000, 100)
        receipts.flush()
        assertEquals(listOf(1L, 7_900L), listOf(next.last["sequence"]!!.integer, next.last["media_bytes"]!!.integer))

        // A pause that ended it: the next request opened another, totals from 0.
        at += 60_000
        next.connection = "c_bbbbbbbbbbbbbbbb3"
        load(b, 700, 100)
        receipts.flush()
        assertEquals(listOf(100L, 700L), listOf(next.last["connected_ms"]!!.integer, next.last["media_bytes"]!!.integer))

        // A refusal for receipts, then a multivariant request: the same.
        at += 6_000
        receipts.refused(b)
        next.connection = "c_bbbbbbbbbbbbbbbb4"
        load(b, 500, 50, master = true)
        receipts.flush()
        assertEquals(500L, next.last["media_bytes"]!!.integer)
        receipts.stop()
    }

    @Test
    fun aNodeFromBeforeReceiptsIsLeftAlone() = runBlocking {
        var at = 0L
        val key = ReceiptKey()
        val edge = FakeEdge("edge-a").also { it.old = true }
        val receipts = HlsReceipts(key, post = { _, body -> edge.answer(String(body)) }, now = { at })
        receipts.setGrant(key.grantOf(join(grantValue(key.publicKey))))
        val url = "https://edge-a.example/v1/hls/$session/720p/playlist.m3u8"
        receipts.masterRequest(url, receipts.grantFor(token())).apply { opened(); end() }
        repeat(3) {
            at += 6_000
            receipts.request(url).end()
            receipts.flush()
        }
        assertEquals(1, edge.posts.size)
        receipts.stop()
    }

    /** A refusal clears what the node answered before; network errors back off and never give a node up. */
    @Test
    fun refusalsAndNetworkErrorsOfAPlayer() = runBlocking {
        var at = 0L
        var attempts = 0
        var offline = false
        val key = ReceiptKey()
        val edge = FakeEdge("edge-a").also { it.old = true }
        val receipts = HlsReceipts(key, post = { _, body ->
            attempts++
            if (offline) throw BeamMediaException.Network("offline")
            edge.answer(String(body))
        }, now = { at })
        receipts.setGrant(key.grantOf(join(grantValue(key.publicKey))))
        val url = "https://edge-a.example/v1/hls/$session/720p/playlist.m3u8"
        val grant = receipts.grantFor(token())
        fun master() = receipts.masterRequest(url, grant).apply { opened(); end() }
        suspend fun play(ticks: Int) = repeat(ticks) {
            repeat(4) {
                at += 4_900
                receipts.request(url).apply { at += 100; received(1_000); end() }
            }
            receipts.flush()
        }
        master()
        play(2)
        assertEquals("404 not_found: a node from before S68", 1, attempts)
        edge.old = false
        edge.connection = "c_aaaaaaaaaaaaaaaa1"
        receipts.refused(url)
        play(1)
        assertEquals(1, edge.receipts.size)
        offline = true
        attempts = 0
        play(30)
        assertTrue("600 s, $attempts attempts", attempts in 9..13)
        offline = false
        play(4)
        assertTrue(edge.receipts.size > 1)
        receipts.stop()
    }

    /** A node that took no receipts is asked again once a multivariant request with a grant succeeded (A3). */
    @Test
    fun aMultivariantRequestAsksANodeAgain() = runBlocking {
        var at = 0L
        val key = ReceiptKey()
        val edge = FakeEdge("edge-a").also { it.old = true }
        val receipts = HlsReceipts(key, post = { _, body -> edge.answer(String(body)) }, now = { at })
        receipts.setGrant(key.grantOf(join(grantValue(key.publicKey))))
        val url = "https://edge-a.example/v1/hls/$session/720p/playlist.m3u8"
        for (upgraded in listOf(false, true)) {
            if (upgraded) {
                edge.old = false
                edge.connection = "c_aaaaaaaaaaaaaaaa1"
                at += 6_000
                receipts.request(url).end()
                receipts.flush()
                assertEquals("nothing but a multivariant request asks again", 1, edge.posts.size)
            }
            receipts.masterRequest(url, receipts.grantFor(token())).apply { at += 100; opened(); end() }
            receipts.flush()
        }
        assertEquals(1, edge.receipts.size)
        receipts.stop()
    }

    /** `connection_closed.connection_id` (A2): on the wire, and what it is about. */
    @Test
    fun connectionClosedNamesTheConnection() {
        fun event(fields: String) = ServerEvent.decode("{\"type\":\"connection_closed\",\"seq\":2,\"ts_ms\":1,\"reason\":\"receipt_missing\"$fields}")!!.second
        assertEquals(ServerEvent.ConnectionClosed("receipt_missing"), event(""))
        assertEquals(ServerEvent.ConnectionClosed("receipt_missing", "c_1"), event(",\"connection_id\":\"c_1\""))
        val publications = listOf(null, "c_2", "c_3")
        assertEquals(ClosedConnection.EventConnection, ClosedConnection.of(null, null, publications))
        assertEquals(ClosedConnection.EventConnection, ClosedConnection.of(null, "c_1", publications))
        assertEquals(ClosedConnection.EventConnection, ClosedConnection.of("c_1", "c_1", publications))
        assertEquals(ClosedConnection.Publication(2), ClosedConnection.of("c_3", "c_1", publications))
        assertEquals(ClosedConnection.Unknown, ClosedConnection.of("c_9", "c_1", publications))
        assertEquals(ClosedConnection.EventConnection, ClosedConnection.of("c_9", null, publications))
        assertEquals(ClosedConnection.Publication(1), ClosedConnection.of("c_2", null, publications))
    }

    /**
     * Nothing is signed before the connection was connected; a node that does not know it yet, or a failed
     * request, is tried again; time with media arriving is connected, a publisher's hole is not (A2).
     */
    @Test
    fun receiptsWaitAndTryAgain() = runBlocking {
        val box = Box()
        val (receipts, _, clock) = connection(box)
        box.at = 40_000
        receipts.poll()
        assertTrue(box.sent.isEmpty())
        box.at = 41_000
        clock.set(true)
        for ((index, code) in listOf("receipt_connection", "receipt_invalid", "network", "receipt_connection").withIndex()) {
            box.failure = BeamMediaException.Service(code, 409, null, null)
            box.at = 60_000L + index * 20_000
            receipts.poll()
        }
        assertEquals(listOf(1L, 2L, 3L, 4L), box.sent.map { payload(it)["sequence"]!!.integer })

        for ((inbound, expected) in listOf(true to 15_000L, false to 12_000L)) {
            val other = Box()
            val (counted, _, state) = connection(other, inbound)
            state.set(true)
            other.at = 10_000
            other.streams = listOf(RtcStreamReading("a", 1_000))
            counted.poll()
            other.at = 12_000
            state.set(false)
            other.at = 15_000
            other.streams = listOf(RtcStreamReading("a", 2_000)) // consent withheld, media arrives
            counted.poll()
            other.at = 20_000 // nothing arrives: a hole
            counted.poll()
            assertEquals(listOf(expected), other.sent.map { payload(it)["connected_ms"]!!.integer })
        }
    }

    /**
     * Through the player's requests: the grant on the multivariant playlist only, the tag on every media
     * fetch (objects and manifests), one more multivariant request after `403 receipt_missing`, no receipts
     * without a grant.
     */
    @Test
    fun thePlayerCarriesTheGrantAndTheTag() = runBlocking {
        val vectors = StrictJson.parse(javaClass.classLoader!!.getResourceAsStream("vectors/media/beam-segment-manifest-v1.json")!!.use { it.readBytes() })
        val envelope = vectors["valid"]!!.array!![0]["envelope"]!!
        val manifest = "{\"schema\":\"${envelope["schema"]!!.string}\",\"payload\":\"${envelope["payload"]!!.string}\",\"signature\":\"${envelope["signature"]!!.string}\"}"
        val segment = MediaEncoding.fromHex(vectors["segments"]!!.array!![1]["body"]!!.string!!)!!
        val packager = vectors["node_key"]!!["public_key"]!!.string!!
        val tag = "7BvNR78rWltTVtrg"
        for (offered in listOf(true, false)) {
            var refusals = if (offered) 1 else 0
            val stub = Stub { url, _ ->
                when (path(url)) {
                    "master.m3u8" -> 200 to "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\n720p/playlist.m3u8?pc=bpc1.A.B\n".toByteArray()
                    "playlist.m3u8" -> if (refusals-- > 0) 403 to "{\"error\":\"receipt_missing\",\"detail\":null}".toByteArray()
                    else 200 to ("#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXT-X-MAP:URI=\"init_4cb00edfaf8511e0.mp4?v=$tag\"\n#EXTINF:2,\n" +
                        "seg_1200.m4s?v=$tag\n").toByteArray()
                    "manifest.json" -> 200 to manifest.toByteArray()
                    "receipt" -> 200 to "{\"node_id\":\"edge-0\",\"connection_id\":\"$connectionId\",\"sequence\":0}".toByteArray()
                    else -> 200 to segment
                }
            }
            val key = ReceiptKey()
            val value = grantValue(key.publicKey)
            val join = join(if (offered) value else null, packager)
            val integrity = HlsIntegrity(join, stub.http, key, rejoin = { join }, onEvent = {}, now = { System.nanoTime() / 1_000_000 })
            integrity.token = token()
            integrity.master()
            integrity.mediaPlaylist("720p", emptyList())
            assertArrayEquals(segment, integrity.verifiedObject("720p", "seg_1200.m4s", tag))
            if (offered) eventually { stub.requests.any { path(it.first) == "receipt" } }
            integrity.receipts.stop()
            val requests = stub.requests.toList()
            val masters = requests.filter { path(it.first) == "master.m3u8" }
            assertEquals(if (offered) 2 else 1, masters.size)
            for ((url, _) in masters) {
                assertEquals(if (offered) listOf(value) else emptyList<String>(), query(url, "receipt_grant"))
                assertEquals(listOf(token()), query(url, "token"))
            }
            for ((url, _) in requests.filter { path(it.first) != "master.m3u8" }) {
                assertFalse(url.contains("receipt_grant"))
                assertFalse(url.contains("token="))
            }
            val objects = requests.filter { path(it.first) == "seg_1200.m4s" || path(it.first) == "manifest.json" }
            assertTrue(objects.size >= 2)
            for ((url, _) in objects) assertEquals(listOf(tag), query(url, "v"))
            val posts = requests.filter { path(it.first) == "receipt" }
            assertEquals(!offered, posts.isEmpty())
            posts.firstOrNull()?.let { assertEquals("{\"grant\":\"$value\",\"receipt\":null}", it.second) }
        }
    }
}
