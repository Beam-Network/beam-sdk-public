package network.beam.media.contracts

/** Opus SDP parameters (S64). */
object OpusSdp {
    /** The Opus fmtp of a WHEP audio receive slot (`OPUS_FMTP_WHEP_SLOT`): the receiver accepts stereo. */
    const val WHEP_SLOT = "minptime=10;useinbandfec=1;stereo=1"

    /**
     * Offers [WHEP_SLOT] on every audio section: the receiver's decoder follows its own description, so `music`
     * tracks play in stereo; mono tracks are unchanged.
     */
    fun stereoReceive(sdp: String): String {
        val out = mutableListOf<String>()
        var section = mutableListOf<String>()
        fun flush() {
            out += withStereo(section)
            section = mutableListOf()
        }
        for (line in sdp.split("\r\n", "\n").filter { it.isNotEmpty() }) {
            if (line.startsWith("m=")) flush()
            section += line
        }
        flush()
        return out.joinToString("\r\n") + "\r\n"
    }

    private fun withStereo(section: List<String>): List<String> {
        if (section.firstOrNull()?.startsWith("m=audio") != true) return section
        val rtpmap = section.firstOrNull { it.startsWith("a=rtpmap:") && it.lowercase().contains(" opus/") } ?: return section
        val pt = rtpmap.removePrefix("a=rtpmap:").substringBefore(' ')
        val prefix = "a=fmtp:$pt "
        if (section.any { it.startsWith(prefix) }) {
            return section.map { line -> if (line.startsWith(prefix)) prefix + WHEP_SLOT else line }
        }
        val at = section.indexOf(rtpmap) + 1
        return section.subList(0, at) + (prefix + WHEP_SLOT) + section.subList(at, section.size)
    }
}
