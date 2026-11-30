package network.beam.media

import network.beam.media.contracts.ClientCommand
import network.beam.media.contracts.OpusSdp
import network.beam.media.contracts.ParticipantActivity
import network.beam.media.contracts.ParticipantKind
import network.beam.media.contracts.ServerEvent
import network.beam.media.contracts.TrackSource
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

/** Media bots (docs/media-delivery.md S63–S65): participant kind and activities, the music source. */
class BotsTest {
    @Test
    fun participantCarriesKindAndActivities() {
        val (_, event) = ServerEvent.decode(
            """{"type":"participant_updated","seq":1,"ts_ms":1,"participant":{"participant_id":"p_bot","identity":"notetaker",""" +
                """"name":null,"role":"subscribe","meta":null,"joined_at_ms":1,"kind":"bot","activities":["recording","transcribing","dancing"]}}""",
        )!!
        val participant = (event as ServerEvent.ParticipantUpdated).participant
        assertEquals(ParticipantKind.BOT, participant.kind)
        // An unknown value is skipped.
        assertEquals(listOf(ParticipantActivity.RECORDING, ParticipantActivity.TRANSCRIBING), participant.activities)
    }

    @Test
    fun olderNodeParticipantIsAHumanWithoutActivities() {
        val (_, event) = ServerEvent.decode(
            """{"type":"participant_joined","seq":1,"ts_ms":1,"participant":{"participant_id":"p_1","identity":"alice","name":null,""" +
                """"role":"publish","meta":null,"joined_at_ms":1}}""",
        )!!
        val participant = (event as ServerEvent.ParticipantJoined).participant
        assertEquals(ParticipantKind.HUMAN, participant.kind)
        assertEquals(emptyList<ParticipantActivity>(), participant.activities)
    }

    @Test
    fun musicTrack() {
        val (_, event) = ServerEvent.decode(
            """{"type":"track_published","seq":1,"ts_ms":1,"track":{"track_id":"t_1","participant_id":"p_dj","kind":"audio",""" +
                """"source":"music","codec":"opus","muted":false,"layers":[]}}""",
        )!!
        assertEquals(TrackSource.MUSIC, (event as ServerEvent.TrackPublished).track.source)
    }

    @Test
    fun setActivitiesCommand() {
        assertEquals(
            """{"type":"set_activities","id":"c1","activities":["recording","assisting"]}""",
            ClientCommand.SetActivities(listOf(ParticipantActivity.RECORDING, ParticipantActivity.ASSISTING)).json("c1"),
        )
        assertEquals("""{"type":"set_activities","id":"c2","activities":[]}""", ClientCommand.SetActivities(emptyList()).json("c2"))
        assertEquals(
            listOf(ParticipantActivity.RECORDING, ParticipantActivity.ASSISTING),
            ParticipantActivity.normalized(listOf(ParticipantActivity.ASSISTING, ParticipantActivity.RECORDING, ParticipantActivity.ASSISTING)),
        )
    }

    @Test
    fun stereoReceive() {
        val sdp = listOf(
            "v=0", "m=audio 9 UDP/TLS/RTP/SAVPF 111", "a=mid:0", "a=rtpmap:111 opus/48000/2", "a=fmtp:111 minptime=10;useinbandfec=1",
            "m=audio 9 UDP/TLS/RTP/SAVPF 109", "a=mid:1", "a=rtpmap:109 opus/48000/2",
            "m=video 9 UDP/TLS/RTP/SAVPF 96", "a=mid:2", "a=rtpmap:96 VP8/90000",
        ).joinToString("\r\n") + "\r\n"
        val out = OpusSdp.stereoReceive(sdp)
        assertTrue(out.contains("a=fmtp:111 minptime=10;useinbandfec=1;stereo=1\r\n"))
        assertTrue(out.contains("a=rtpmap:109 opus/48000/2\r\na=fmtp:109 minptime=10;useinbandfec=1;stereo=1\r\n"))
        assertFalse(out.contains("a=fmtp:96"))
        assertEquals(out, OpusSdp.stereoReceive(out)) // idempotent
    }
}
