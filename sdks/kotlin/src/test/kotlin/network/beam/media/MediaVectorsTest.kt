package network.beam.media

import network.beam.media.contracts.BeamMediaException
import network.beam.media.contracts.JsonValue
import network.beam.media.contracts.MediaEncoding
import network.beam.media.contracts.MediaToken
import network.beam.media.contracts.MediaTokenClaims
import network.beam.media.contracts.MediaTokenDenyList
import network.beam.media.contracts.MediaTokenException
import network.beam.media.contracts.MediaTokenKey
import network.beam.media.contracts.MediaTokenRole
import network.beam.media.contracts.MediaTokenVerifier
import network.beam.media.contracts.HlsConnectionClock
import network.beam.media.contracts.ParticipantKind
import network.beam.media.contracts.Receipt
import network.beam.media.contracts.ReceiptKey
import network.beam.media.contracts.RtcClientMediaTotal
import network.beam.media.contracts.RtcStreamReading
import network.beam.media.contracts.SFrame
import network.beam.media.contracts.SFrameCodec
import network.beam.media.contracts.SFrameException
import network.beam.media.contracts.SFrameReceiver
import network.beam.media.contracts.SFrameSender
import network.beam.media.contracts.SFrameSessionReceivers
import network.beam.media.contracts.SegmentManifest
import network.beam.media.contracts.SignedEnvelope
import network.beam.media.contracts.StrictJson
import network.beam.media.contracts.TrackSource
import org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Contract vector check: the vendored vectors in
 * src/test/resources/vectors/media are checked against SHA256SUMS, then run against this SDK.
 * Run: `./gradlew testDebugUnitTest --tests '*MediaVectors*'` from sdks/kotlin.
 */
class MediaVectorsTest {
    private val files = listOf("beam-sframe-v1.json", "rfc9605-sframe.json", "beam-media-token-v1.json", "beam-segment-manifest-v1.json",
        "beam-media-receipt-v1.json", "media-usage-definitions-v1.json", "media-playback-tag-v1.json")

    private fun bytes(name: String): ByteArray =
        javaClass.classLoader!!.getResourceAsStream("vectors/media/$name")!!.use { it.readBytes() }

    private fun load(name: String): JsonValue = StrictJson.parse(bytes(name))

    private fun hex(value: JsonValue?): ByteArray = MediaEncoding.fromHex(value!!.string!!)!!
    private fun u64(value: JsonValue?): ULong = value!!.string!!.toULong(16)
    private fun u64hex(value: ULong): String = value.toString(16).padStart(16, '0')
    private fun int(value: JsonValue?): Long = value!!.integer!!
    private fun str(value: JsonValue?): String = value!!.string!!
    private fun list(value: JsonValue?): List<JsonValue> = value!!.array!!
    private fun codec(value: JsonValue?): SFrameCodec? = value?.string?.let { name -> SFrameCodec.entries.first { it.wire == name } }

    private fun sframeCode(block: () -> Unit): String = try {
        block()
        "ok"
    } catch (error: SFrameException) {
        error.code.wire
    }

    @Test
    fun vectorCopyMatchesSha256Sums() {
        val sums = String(bytes("SHA256SUMS"), Charsets.UTF_8).lines().mapNotNull { line ->
            val parts = line.trim().split(Regex("\\s+"))
            if (parts.size == 2) parts[1] to parts[0] else null
        }.toMap()
        for (file in files) {
            assertEquals("$file differs from its SHA256SUMS line: re-vendor, do not patch", sums[file], MediaEncoding.hex(MediaEncoding.sha256(bytes(file))))
        }
    }

    // ---- Receipts and HLS players (S66 to S68) ----

    @Test
    fun receiptVectors() {
        val file = load("beam-media-receipt-v1.json")
        val client = file["keys"]!!["client"]!!
        val key = ReceiptKey(Ed25519PrivateKeyParameters(hex(client["seed"]), 0))
        assertEquals(str(client["public_key"]), key.publicKey)
        for (vector in list(file["sign"])) {
            val fields = vector["receipt"]!!
            val receipt = Receipt(str(fields["session"]), str(fields["node"]), str(fields["connection"]), str(fields["nonce"]), int(fields["sequence"]),
                int(fields["connected_ms"]), int(fields["media_bytes"]))
            assertEquals(str(vector["signing_input"]), receipt.signingInput())
            assertEquals("sign/${str(vector["name"])}", str(vector["value"]), key.sign(receipt))
        }
        fun streams(value: JsonValue?) = list(value).map { stream ->
            fun count(name: String) = stream[name]?.integer ?: 0L
            RtcStreamReading(stream["id"]?.string ?: "", count("bytes"), count("header_bytes"), count("retransmitted_bytes"), count("fec_bytes"))
        }
        for (vector in list(file["client_bytes"])) {
            assertEquals("client_bytes/${str(vector["name"])}", int(vector["media_bytes"]), streams(vector["streams"]).sumOf { it.mediaBytes })
        }
        for (vector in list(file["client_totals"])) {
            val total = RtcClientMediaTotal()
            for (reading in list(vector["readings"])) {
                assertEquals("client_totals/${str(vector["name"])}", int(reading["media_bytes"]), total.update(streams(reading["streams"])))
            }
        }
    }

    @Test
    fun hlsPlayerVectors() {
        var checked = 0
        for (vector in list(load("media-usage-definitions-v1.json")["hls_players"])) {
            val requests = list(vector["requests"])
            // A player cannot know what the node replaced, and a node's cuts only shorten what it reports.
            if (requests.any { it["opens"]?.bool == true } || list(vector["cuts"]).isNotEmpty()) continue
            val clock = HlsConnectionClock()
            clock.targetMs = int(vector["target_ms"])
            val events = requests.flatMap { listOf(int(it["start_ms"]) to true, int(it["end_ms"]) to false) }
                .sortedWith(compareBy({ it.first }, { !it.second }))
            var connections = 0
            for ((at, begin) in events) if (!begin) clock.end(at) else if (clock.begin(at)) connections++
            val expected = list(vector["connections"])
            val total = expected.sumOf { connection -> list(connection).sumOf { int(list(it)[1]) - int(list(it)[0]) } }
            assertEquals("hls_players/${str(vector["name"])}", total, clock.totalMs(Long.MAX_VALUE / 2))
            assertEquals("hls_players/${str(vector["name"])}", expected.size, connections)
            checked++
        }
        assertTrue(checked > 4)
    }

    /** A tagged playlist names the same objects as an untagged one, and gives its tag to every media fetch. */
    @Test
    fun playbackTagVectors() {
        for (vector in list(load("media-playback-tag-v1.json")["playlists"])) {
            val name = str(vector["name"])
            val body = str(vector["body"])
            val tagged = str(vector["tagged"])
            assertEquals(name, null, HlsPlaylistIndex.playbackTag(body))
            if (tagged != body) assertEquals(name, str(vector["tag"]), HlsPlaylistIndex.playbackTag(tagged))
            val plain = HlsPlaylistIndex(body)
            val index = HlsPlaylistIndex(tagged)
            assertEquals(name, plain.initMsn, index.initMsn)
            assertEquals(name, plain.pages, index.pages)
        }
    }

    // ---- beam-media-token/v1 ----

    private fun claimsFrom(o: JsonValue) = MediaTokenClaims(
        aud = str(o["aud"]), kid = str(o["kid"]), project = str(o["project"]), session = str(o["session"]),
        role = MediaTokenRole.of(str(o["role"]))!!, identity = str(o["identity"]), name = o["name"]?.string,
        tracks = o["tracks"]?.array?.map { TrackSource.of(it.string!!)!! }, region = o["region"]?.string, meta = o["meta"]?.string,
        kind = o["kind"]?.string?.let { ParticipantKind.of(it)!! }, iat = int(o["iat"]), nbf = o["nbf"]?.integer, exp = int(o["exp"]), nonce = str(o["nonce"]),
    )

    @Test
    fun tokenVectors() {
        val file = load("beam-media-token-v1.json")
        val keys = HashMap<String, JsonValue>()
        for (key in list(file["keys"])) {
            val kid = str(key["kid"])
            val signer = Ed25519PrivateKeyParameters(hex(key["seed"]), 0)
            assertEquals("token key $kid", str(key["public_key"]), MediaEncoding.b64url(signer.generatePublicKey().encoded))
            keys[kid] = key
        }
        val base = file["context"]!!
        fun verifier(override: JsonValue?): Pair<MediaTokenVerifier, Long> {
            fun field(name: String) = override?.get(name) ?: base[name]!!
            val deny = field("deny")
            val tokenKeys = list(field("keys")).map { kidValue ->
                val kid = str(kidValue)
                MediaTokenKey(kid, keys[kid]?.get("public_key")?.string ?: "", keys[kid]?.get("max_role")?.string?.let(MediaTokenRole::of))
            }
            val denyList = MediaTokenDenyList(
                list(deny["nonces"]).map { str(it["nonce"]) to int(it["exp"]) },
                list(deny["identities"]).map { str(it["identity"]) to int(it["until"]) },
            )
            return MediaTokenVerifier(str(field("audience")), str(field("project")), str(field("session")), tokenKeys, denyList) to int(field("now"))
        }
        var count = 0
        for (vector in list(file["valid"])) {
            count++
            val name = str(vector["name"])
            val (context, now) = verifier(vector["context"])
            val token = str(vector["token"])
            val claims = context.verify(token, now)
            val expected = claimsFrom(vector["claims"]!!)
            assertEquals("token valid/$name: claims", expected, claims)
            if (vector["mint"]?.bool == true) {
                // Mobile SDKs parse and never mint (MIRRORING.md): the canonical payload must match.
                assertEquals("token valid/$name: canonical payload", token.substringBeforeLast('.'),
                    MediaToken.PREFIX + MediaEncoding.b64url(expected.canonicalPayload()))
            }
            for (step in list(vector["authorize"])) {
                val got = try {
                    MediaToken.authorize(claims, MediaTokenRole.of(str(step["role"]))!!, step["track"]?.string)
                    "ok"
                } catch (error: MediaTokenException) {
                    error.code.wire
                }
                assertEquals("token valid/$name: authorize", str(step["expect"]), got)
            }
            assertEquals("token parse/$name", expected, MediaToken.parseUnverified(token))
        }
        for (vector in list(file["invalid"])) {
            count++
            val (context, now) = verifier(vector["context"])
            val got = try {
                context.verify(str(vector["token"]), now)
                "ok"
            } catch (error: MediaTokenException) {
                error.code.wire
            }
            assertEquals("token invalid/${str(vector["name"])}", str(vector["expect"]), got)
        }
        assertTrue(count > 50)
        // Members-only admission of e2ee sessions with MLS keys (sections 7.6, 8.3).
        val admission = file["admission"]?.array ?: emptyList()
        assertTrue("token admission: no vectors", admission.isNotEmpty())
        for (vector in admission) {
            val protection = vector["protection"]!!
            val refused = MediaToken.membersOnlyRefused(str(protection["mode"]), protection["key_provider"]?.string, str(vector["identity"]))
            assertEquals("token admission/${str(vector["name"])}", str(vector["expect"]), if (refused) MediaToken.E2EE_MEMBERS_ONLY else "ok")
        }
    }

    // ---- beam-sframe-v1 ----

    @Test
    fun sframeVectors() {
        val file = load("beam-sframe-v1.json")
        assertEquals(SFrame.CIPHER_SUITE.toLong(), int(file["cipher_suite"]))
        for (vector in list(file["kids"])) {
            val epoch = int(vector["epoch"]).toULong()
            val kid = SFrame.kid(int(vector["sender_slot"]).toInt(), int(vector["instance"]).toInt(), int(vector["sender_index"]).toInt(), epoch)
            assertEquals(str(vector["kid"]), u64hex(kid))
            assertEquals(str(vector["header_ctr_0"]), MediaEncoding.hex(SFrame.encodeHeader(kid, 0u)))
            val split = SFrame.splitKid(kid)
            assertEquals(int(vector["sender_slot"]).toInt(), split.senderSlot)
            assertEquals(int(vector["instance"]).toInt(), split.instance)
            assertEquals(int(vector["sender_index"]).toInt(), split.senderIndex)
            assertEquals((epoch and 0xffu).toInt(), split.epochBits)
        }
        for (vector in list(file["derivations"])) {
            val (key, salt) = SFrame.deriveKeySalt(u64(vector["kid"]), hex(vector["base_key"]))
            assertEquals(str(vector["sframe_key"]), MediaEncoding.hex(key))
            assertEquals(str(vector["sframe_salt"]), MediaEncoding.hex(salt))
        }
        for (vector in list(file["frames"])) {
            val name = str(vector["name"])
            val baseKey = hex(vector["base_key"])
            val kid = u64(vector["kid"])
            val ctr = u64(vector["ctr"])
            val frameCodec = codec(vector["codec"])
            val protected = if (frameCodec != null) SFrame.protectFrame(frameCodec, baseKey, kid, ctr, hex(vector["plaintext"]))
            else SFrame.encrypt(baseKey, kid, ctr, hex(vector["metadata"]), hex(vector["plaintext"]))
            assertEquals("sframe frame/$name: protect", str(vector["protected"]), MediaEncoding.hex(protected))
            val keys = { candidate: ULong -> if (candidate == kid) baseKey else null }
            val plaintext = if (frameCodec != null) SFrame.unprotectFrame(frameCodec, keys, hex(vector["protected"])).first
            else SFrame.decrypt(keys, hex(vector["metadata"]), hex(vector["protected"])).first
            assertEquals("sframe frame/$name: unprotect", str(vector["plaintext"]), MediaEncoding.hex(plaintext))
        }
        for (vector in list(file["failures"])) {
            val baseKey = hex(vector["base_key"])
            val keyKid = u64(vector["key_kid"])
            val keys = { candidate: ULong -> if (candidate == keyKid) baseKey else null }
            val frameCodec = codec(vector["codec"])
            val got = sframeCode {
                if (frameCodec != null) SFrame.unprotectFrame(frameCodec, keys, hex(vector["protected"]))
                else SFrame.decrypt(keys, hex(vector["metadata"]), hex(vector["protected"]))
            }
            assertEquals("sframe failure/${str(vector["name"])}", str(vector["expect"]), got)
        }
        for (vector in list(file["mls_exporter"])) {
            val output = SFrame.mlsExporter(hex(vector["exporter_secret"]), hex(vector["label"]), hex(vector["context"]), int(vector["length"]).toInt())
            assertEquals("sframe mls_exporter/${str(vector["name"])}", str(vector["output"]), MediaEncoding.hex(output))
            if (str(vector["label"]) == MediaEncoding.hex(SFrame.MLS_EXPORTER_LABEL.toByteArray()) && str(vector["context"]).isEmpty()) {
                assertEquals(str(vector["output"]), MediaEncoding.hex(SFrame.baseKeyFromMls(hex(vector["exporter_secret"]))))
            }
        }
        for (vector in list(file["customer_keys"])) {
            val key = SFrame.customerBaseKey(hex(vector["master_secret"]), str(vector["session_id"]), int(vector["epoch"]).toULong())
            assertEquals("sframe customer key", str(vector["base_key"]), MediaEncoding.hex(key))
        }
        for (vector in list(file["sender_sequences"])) {
            val name = str(vector["name"])
            val frameCodec = codec(vector["codec"])!!
            val sender = SFrameSender(frameCodec, int(vector["sender_index"]).toInt(), int(vector["sender_slot"]).toInt(), int(vector["instance"]).toInt())
            val receiver = SFrameReceiver(frameCodec)
            val epochs = list(vector["epochs"]).map { int(it).toULong() }
            val baseKeys = list(vector["base_keys"]).map { hex(it) }
            val expected = list(vector["protected"]).map { str(it) }
            list(vector["frames"]).forEachIndexed { index, frame ->
                val protected = sender.protect(epochs[index], baseKeys[index], hex(frame))
                assertEquals("sframe sender/$name frame $index", expected[index], MediaEncoding.hex(protected))
                receiver.setEpoch(epochs[index], baseKeys[index])
                assertEquals("sframe sender/$name frame $index: receive", str(frame), MediaEncoding.hex(receiver.unprotect(MediaEncoding.fromHex(expected[index])!!).first))
            }
        }
        // Concurrent protect() calls on one sender get distinct counters.
        run {
            val sender = SFrameSender(SFrameCodec.OPUS, 1, 1, 7)
            val baseKey = MediaEncoding.fromHex("8f3c1a5e9b2d4f6071829304a5b6c7d8")!!
            val pool = Executors.newFixedThreadPool(8)
            val futures = (0 until 64).map { pool.submit<ULong> { SFrame.decodeHeader(sender.protect(9u, baseKey, byteArrayOf(1, 2, 3))).ctr } }
            val counters = futures.map { it.get(10, TimeUnit.SECONDS) }
            pool.shutdown()
            assertEquals("sframe concurrent sender: counters reused", 64, counters.toSet().size)
        }
        for (vector in list(file["replay"])) {
            val name = str(vector["name"])
            val receiver = SFrameReceiver(codec(vector["codec"])!!)
            receiver.setEpoch(int(vector["epoch"]).toULong(), hex(vector["base_key"]))
            list(vector["steps"]).forEachIndexed { index, step ->
                val install = step["install"]
                if (install != null) {
                    receiver.setEpoch(int(install["epoch"]).toULong(), hex(install["base_key"]))
                } else {
                    val got = sframeCode { receiver.unprotect(hex(step["protected"])) }
                    assertEquals("sframe replay/$name step $index", str(step["expect"]), got)
                }
            }
        }
        // Bounded receivers (section 7.5, S40), with each case's bounds.
        val limits = file["receiver_limits"]?.array ?: emptyList()
        assertTrue("sframe receiver_limits: no vectors", limits.isNotEmpty())
        assertTrue("sframe receiver_limits: no case at the contract bounds", limits.any {
            int(it["max_kids"]).toInt() == SFrameReceiver.MAX_KIDS && int(it["max_tombstones"]).toInt() == SFrameReceiver.MAX_TOMBSTONES
        })
        for (vector in limits) {
            val name = str(vector["name"])
            val receiver = SFrameReceiver(codec(vector["codec"])!!, int(vector["max_kids"]).toInt(), int(vector["max_tombstones"]).toInt())
            receiver.setEpoch(int(vector["epoch"]).toULong(), hex(vector["base_key"]))
            list(vector["steps"]).forEachIndexed { index, step ->
                when {
                    step["install"] != null -> receiver.setEpoch(int(step["install"]!!["epoch"]).toULong(), hex(step["install"]!!["base_key"]))
                    step["remove"] != null -> receiver.removeEpoch(int(step["remove"]).toULong())
                    step["kid_count"] != null ->
                        assertEquals("sframe receiver_limits/$name step $index: KIDs held", int(step["kid_count"]).toInt(), receiver.kidCount)
                    step["tombstone_count"] != null ->
                        assertEquals("sframe receiver_limits/$name step $index: tombstones held", int(step["tombstone_count"]).toInt(), receiver.tombstoneCount)
                    else -> {
                        val got = sframeCode { receiver.unprotect(hex(step["protected"])) }
                        assertEquals("sframe receiver_limits/$name step $index", str(step["expect"]), got)
                    }
                }
            }
        }
        // Receiver lifetime (section 7.5, S48): one receive state per session key context, kept
        // across reconnects, so a frame received before a reconnect is refused when replayed after it.
        val reconnects = file["reconnect"]?.array ?: emptyList()
        assertTrue("sframe reconnect: no vectors", reconnects.isNotEmpty())
        for (vector in reconnects) {
            val name = str(vector["name"])
            val vectorCodec = codec(vector["codec"])!!
            val session = SFrameSessionReceivers(str(vector["session_id"]))
            session.setEpoch(int(vector["epoch"]).toULong(), hex(vector["base_key"]))
            var slot = session.receiver(vectorCodec)
            list(vector["steps"]).forEachIndexed { index, step ->
                when {
                    step["install"] != null -> session.setEpoch(int(step["install"]!!["epoch"]).toULong(), hex(step["install"]!!["base_key"]))
                    step["remove"] != null -> session.removeEpoch(int(step["remove"]).toULong())
                    step["reconnect"] != null -> {
                        val next = session.receiver(vectorCodec)
                        assertSame("sframe reconnect/$name step $index: the new connection got another receiver", slot, next)
                        slot = next
                        for (install in list(step["reconnect"])) session.setEpoch(int(install["epoch"]).toULong(), hex(install["base_key"]))
                    }
                    else -> {
                        val got = sframeCode { slot.unprotect(hex(step["protected"])) }
                        assertEquals("sframe reconnect/$name step $index", str(step["expect"]), got)
                    }
                }
            }
        }
    }

    // ---- RFC 9605 appendix C ----

    @Test
    fun rfc9605Vectors() {
        val file = load("rfc9605-sframe.json")
        val headers = list(file["headers"])
        assertEquals(289, headers.size)
        for (vector in headers) {
            val kid = u64(vector["kid"])
            val ctr = u64(vector["ctr"])
            val header = str(vector["header"])
            assertEquals(header, MediaEncoding.hex(SFrame.encodeHeader(kid, ctr)))
            val decoded = SFrame.decodeHeader(MediaEncoding.fromHex(header)!!)
            assertEquals(kid, decoded.kid)
            assertEquals(ctr, decoded.ctr)
            assertEquals(header.length, decoded.length * 2)
        }
        for (vector in list(file["encryption"])) {
            val (key, salt) = SFrame.deriveKeySalt(u64(vector["kid"]), hex(vector["base_key"]))
            assertEquals(str(vector["sframe_key"]), MediaEncoding.hex(key))
            assertEquals(str(vector["sframe_salt"]), MediaEncoding.hex(salt))
            val sealed = SFrame.encrypt(hex(vector["base_key"]), u64(vector["kid"]), u64(vector["ctr"]), hex(vector["metadata"]), hex(vector["plaintext"]))
            assertEquals("rfc9605 encryption", str(vector["ciphertext"]), MediaEncoding.hex(sealed))
        }
    }

    // ---- beam-segment-manifest/v1 ----

    private fun envelope(value: JsonValue): SignedEnvelope = SignedEnvelope(str(value["schema"]), str(value["payload"]), str(value["signature"]))

    @Test
    fun segmentManifestVectors() {
        val file = load("beam-segment-manifest-v1.json")
        val nodeKey = file["node_key"]!!
        val publicKey = MediaEncoding.decodeB64url(str(nodeKey["public_key"]))!!
        assertEquals(MediaEncoding.hex(publicKey), MediaEncoding.hex(Ed25519PrivateKeyParameters(hex(nodeKey["seed"]), 0).generatePublicKey().encoded))
        val envelopes = HashMap<String, SignedEnvelope>()
        for (vector in list(file["valid"])) {
            val name = str(vector["name"])
            val signed = envelope(vector["envelope"]!!)
            envelopes[name] = signed
            val payload = signed.open(SegmentManifest.SCHEMA, publicKey)
            assertEquals("manifest valid/$name: open", str(vector["payload_json"]), payload?.let { String(it, Charsets.UTF_8) })
            SegmentManifest.decode(payload!!)
        }
        for (vector in list(file["invalid"])) {
            val accepted = runCatching {
                val value = vector["envelope"]!!
                // The envelope itself may be malformed (an invalid case): decode strictly.
                val signed = SignedEnvelope.decode(serialize(value).toByteArray(Charsets.UTF_8))
                val payload = signed.open(SegmentManifest.SCHEMA, publicKey) ?: return@runCatching false
                SegmentManifest.decode(payload)
                true
            }.getOrDefault(false)
            assertFalse("manifest invalid/${str(vector["name"])}: accepted", accepted)
        }
        for (vector in list(file["verify"])) {
            val got = try {
                SegmentManifest.verify(envelopes[str(vector["manifest"])]!!, publicKey, SegmentManifest.Expectation(str(vector["session_id"]),
                    str(vector["rendition_id"]), str(vector["node_id"]), int(vector["min_sequence"]), vector["page"]?.takeIf { !it.isNull }?.integer))
                "ok"
            } catch (error: BeamMediaException.Manifest) {
                error.manifestCode.wire
            }
            assertEquals("manifest verify/${str(vector["name"])}", str(vector["expect"]), got)
        }
        val manifest = SegmentManifest.decode(str(list(file["valid"])[0]["payload_json"]).toByteArray(Charsets.UTF_8))
        for (vector in list(file["segments"])) {
            assertEquals("manifest segment ${str(vector["uri"])}", vector["expect"]!!.bool!!, manifest.check(str(vector["uri"]), hex(vector["body"])))
        }
    }

    /** Re-serialises a parsed JSON value (members in order). */
    private fun serialize(value: JsonValue): String = when (value) {
        is JsonValue.Obj -> value.members.joinToString(",", "{", "}") { StrictJson.quote(it.first) + ":" + serialize(it.second) }
        is JsonValue.Arr -> value.items.joinToString(",", "[", "]") { serialize(it) }
        is JsonValue.Str -> StrictJson.quote(value.value)
        is JsonValue.Num -> if (value.value == Math.floor(value.value) && Math.abs(value.value) < 1e15) value.value.toLong().toString() else value.value.toString()
        is JsonValue.Bool -> value.value.toString()
        JsonValue.Null -> "null"
    }
}
