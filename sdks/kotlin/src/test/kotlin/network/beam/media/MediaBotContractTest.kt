package network.beam.media

import network.beam.media.contracts.MediaKeyDocument
import network.beam.media.contracts.MediaKeyProvider
import network.beam.media.contracts.MediaKeyRing
import network.beam.media.contracts.MediaTokenClaims
import network.beam.media.contracts.MediaTokenRole
import network.beam.media.contracts.ParticipantKind
import network.beam.media.contracts.SFrame
import network.beam.media.contracts.TrackSource
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

/** S63 and S64 in the Kotlin token code and key ring (docs/media-delivery.md 5.2, 7.3). */
class MediaBotContractTest {
    @Test
    fun kindClaimIsWrittenAfterMeta() {
        val claims = MediaTokenClaims(
            aud = "beam-media", kid = "test-k1", project = "mprj_test0000000000000000000000", session = "msn_test0000000000000000000000",
            role = MediaTokenRole.PUBLISH, identity = "bot-lobby-dj", tracks = listOf(TrackSource.MUSIC), meta = "m",
            kind = ParticipantKind.BOT, iat = 1_798_761_300, exp = 1_798_764_900, nonce = "n0nce-bot-music-0008",
        )
        claims.validate()
        val payload = String(claims.canonicalPayload(), Charsets.UTF_8)
        assertTrue(payload, payload.contains("\"meta\":\"m\",\"kind\":\"bot\",\"iat\":"))
        assertFalse("an absent kind is not written", String(claims.copy(kind = null).canonicalPayload(), Charsets.UTF_8).contains("kind"))
    }

    @Test
    fun positionalClaimsFromBeforeS63StillBuild() {
        // aud, kid, project, session, role, identity, name, tracks, region, meta, iat, nbf, exp, nonce: kind comes last.
        val claims = MediaTokenClaims("beam-media", "test-k1", "mprj_test0000000000000000000000", "msn_test0000000000000000000000",
            MediaTokenRole.SUBSCRIBE, "user-42", null, null, null, null, 1_798_761_300, null, 1_798_764_900, "n0nce-subscribe-0001")
        assertEquals(null, claims.kind)
        claims.validate()
    }

    @Test
    fun musicTracksAreAllocatedLikeCustomTracks() {
        val ring = MediaKeyRing("msn_test0000000000000000000000", "t", object : MediaKeyProvider {
            override suspend fun fetchKeys(sessionId: String, token: String, knownEpoch: Long?): MediaKeyDocument = error("unused")
        })
        val start = SFrame.instanceForTrack(0)
        fun offset(instance: Int?) = (instance!! - start) and 0xffffff
        assertEquals(1, offset(ring.allocateInstance(TrackSource.MICROPHONE)))
        assertEquals(4, offset(ring.allocateInstance(TrackSource.MUSIC)))
        assertEquals(5, offset(ring.allocateInstance(TrackSource.CUSTOM)))
        assertEquals(6, offset(ring.allocateInstance(TrackSource.MUSIC)))
    }
}
