package network.beam.media

import android.content.Context
import network.beam.media.contracts.BeamMediaException
import network.beam.media.contracts.DeliveryProfile
import network.beam.media.contracts.MediaDirectory
import network.beam.media.contracts.MediaHttp
import network.beam.media.contracts.MediaKeyProvider
import network.beam.media.contracts.MediaTransport
import network.beam.media.contracts.ReceiptKey
import network.beam.media.contracts.RttHint
import network.beam.media.contracts.TokenRequestReason
import network.beam.media.contracts.TokenSource

/** End-to-end encryption options: the session's key provider (section 7.6). */
class E2eeOptions(val keyProvider: MediaKeyProvider)

/** What arrives without asking: every track, audio only, or nothing. */
enum class AutoSubscribe { ALL, AUDIO, NONE }

/** Options of `connect`, `Call.join`, `Stage.join` and `Player.load`. */
class MediaOptions(
    val context: Context,
    /** `BEAM_MEDIA_DIRECTORY_URL` of the environment (configuration; the SDK has no default). */
    val directoryUrl: String,
    /** Required for `e2ee` sessions. */
    val e2ee: E2eeOptions? = null,
    val autoSubscribe: AutoSubscribe = AutoSubscribe.ALL,
    /** Receive slots of the WHEP connection (section 8.5 default: 3 video, 8 audio). */
    val videoSlots: Int = 3,
    val audioSlots: Int = 8,
    /** Gives up reconnecting after this long (`closed: connection_failed`). */
    val reconnectTimeoutMs: Long = 60_000,
    /** `topology_pending`, `no_capacity` and `rate_limited` are retried this long. */
    val joinTimeoutMs: Long = 30_000,
    val rttHints: List<RttHint> = emptyList(),
    val http: MediaHttp = MediaHttp.default,
) {
    internal fun directory(receiptKey: ReceiptKey) = MediaDirectory(directoryUrl, http, joinTimeoutMs, receiptKey)
}

/** A call (`interactive` profile): calls, DMs, screen share, voice agents; e2ee by default. */
class Call internal constructor(tokenSource: TokenSource, token: String, options: MediaOptions, join: network.beam.media.contracts.JoinResponse,
                                receiptKey: ReceiptKey) : RealtimeSession(tokenSource, token, options, join, receiptKey) {
    companion object {
        /** Joins a call session with a media token (or a token function). */
        suspend fun join(token: TokenSource, options: MediaOptions): Call {
            val value = token.resolve(TokenRequestReason.INITIAL)
            val receiptKey = ReceiptKey()
            val response = options.directory(receiptKey).join(value, MediaTransport.RTC, options.rttHints)
            if (response.deliveryProfile != DeliveryProfile.INTERACTIVE) {
                throw BeamMediaException.InvalidResponse("session ${response.sessionId} is ${response.deliveryProfile.wire}, not a call")
            }
            return Call(token, value, options, response, receiptKey).also { it.start() }
        }

        suspend fun join(token: String, options: MediaOptions): Call = join(TokenSource.of(token), options)
    }
}

/** A stage (`stage` profile): few speakers, many listeners through relays (`listenerCount`). */
class Stage internal constructor(tokenSource: TokenSource, token: String, options: MediaOptions, join: network.beam.media.contracts.JoinResponse,
                                 receiptKey: ReceiptKey) : RealtimeSession(tokenSource, token, options, join, receiptKey) {
    /**
     * Listener promotion: the app backend signs a `publish` token for the SAME identity. The WHEP
     * connection and the participant stay; the directory gives the origin's WHIP endpoint.
     */
    suspend fun promote(token: String) = adoptToken(token)

    companion object {
        suspend fun join(token: TokenSource, options: MediaOptions): Stage {
            val value = token.resolve(TokenRequestReason.INITIAL)
            val receiptKey = ReceiptKey()
            val response = options.directory(receiptKey).join(value, MediaTransport.RTC, options.rttHints)
            if (response.deliveryProfile != DeliveryProfile.STAGE) {
                throw BeamMediaException.InvalidResponse("session ${response.sessionId} is ${response.deliveryProfile.wire}, not a stage")
            }
            return Stage(token, value, options, response, receiptKey).also { it.start() }
        }

        suspend fun join(token: String, options: MediaOptions): Stage = join(TokenSource.of(token), options)
    }
}

/** What `BeamMedia.connect` returns, by the session's delivery profile. */
sealed class MediaConnection {
    class CallConnection(val call: Call) : MediaConnection()
    class StageConnection(val stage: Stage) : MediaConnection()
    class PlayerConnection(val player: Player) : MediaConnection()
}

object BeamMedia {
    /**
     * Joins whatever session the token names (`transport: "auto"`): a call, a stage, or HLS playback
     * for broadcasts and recordings.
     */
    suspend fun connect(token: TokenSource, options: MediaOptions): MediaConnection {
        val value = token.resolve(TokenRequestReason.INITIAL)
        val receiptKey = ReceiptKey()
        val response = options.directory(receiptKey).join(value, MediaTransport.AUTO, options.rttHints)
        return when {
            response.deliveryProfile == DeliveryProfile.INTERACTIVE && response.rtc != null ->
                MediaConnection.CallConnection(Call(token, value, options, response, receiptKey).also { it.start() })
            response.deliveryProfile == DeliveryProfile.STAGE && response.rtc != null ->
                MediaConnection.StageConnection(Stage(token, value, options, response, receiptKey).also { it.start() })
            else -> MediaConnection.PlayerConnection(Player.load(token, value, options, response, receiptKey))
        }
    }

    suspend fun connect(token: String, options: MediaOptions): MediaConnection = connect(TokenSource.of(token), options)
}
