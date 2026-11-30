package network.beam.media

import network.beam.media.contracts.BeamMediaException
import network.beam.media.contracts.MediaKeyRing
import network.beam.media.contracts.SFrameCodec
import network.beam.media.contracts.SFrameErrorCode
import network.beam.media.contracts.SFrameException
import network.beam.media.contracts.SFrameReceiver
import network.beam.media.contracts.SFrameSender
import network.beam.media.contracts.TrackSource
import org.webrtc.FrameDecryptor
import org.webrtc.FrameEncryptor
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/**
 * Called by libbeam_frame_crypto on libwebrtc threads for every encoded frame. Returns the
 * transformed frame, null to drop it, or [RECOVERABLE] (decryption without a key yet).
 */
interface FrameTransformer {
    fun transform(kind: Int, input: ByteArray): ByteArray?

    companion object {
        const val AUDIO = 0
        const val VIDEO = 1
        /** Zero-length marker: no key for the frame's KID yet; libwebrtc stashes and retries it. */
        val RECOVERABLE = ByteArray(0)
    }
}

internal object NativeFrameCrypto {
    init {
        System.loadLibrary("beam_frame_crypto")
    }

    @JvmStatic external fun nativeCreateEncryptor(transformer: FrameTransformer): Long
    @JvmStatic external fun nativeCreateDecryptor(transformer: FrameTransformer): Long
    @JvmStatic external fun nativeDetach(pointer: Long, encryptor: Boolean)
    @JvmStatic external fun nativeRelease(pointer: Long, encryptor: Boolean)
    /** False when the library's vtable layout failed its load-time self-check (see webrtc_abi.h). */
    @JvmStatic external fun nativeAbiOk(): Boolean

    fun requirePointer(pointer: Long): Long {
        if (pointer == 0L) throw BeamMediaException.E2eeUnsupported()
        return pointer
    }
}

/** A native libwebrtc frame encryptor bound to a transformer (org.webrtc.RtpSender.setFrameEncryptor). */
class BeamFrameEncryptor(transformer: FrameTransformer) : FrameEncryptor {
    private var pointer = NativeFrameCrypto.requirePointer(NativeFrameCrypto.nativeCreateEncryptor(transformer))
    override fun getNativeFrameEncryptor(): Long = pointer

    /** Stops forwarding and drops this reference (libwebrtc keeps its own until the sender goes). */
    @Synchronized
    fun dispose() {
        if (pointer == 0L) return
        NativeFrameCrypto.nativeDetach(pointer, true)
        NativeFrameCrypto.nativeRelease(pointer, true)
        pointer = 0L
    }
}

class BeamFrameDecryptor(transformer: FrameTransformer) : FrameDecryptor {
    private var pointer = NativeFrameCrypto.requirePointer(NativeFrameCrypto.nativeCreateDecryptor(transformer))
    override fun getNativeFrameDecryptor(): Long = pointer

    @Synchronized
    fun dispose() {
        if (pointer == 0L) return
        NativeFrameCrypto.nativeDetach(pointer, false)
        NativeFrameCrypto.nativeRelease(pointer, false)
        pointer = 0L
    }
}

/**
 * beam-sframe-v1 encryption of one outbound source. The sender index and slot come from the
 * session's first key document; the instance is the process start plus the track number. One per
 * source for the whole session, so counters survive reconnects (a (KID, CTR) is never reused).
 */
internal class SFrameEncryptTransformer(source: TrackSource, codec: SFrameCodec, private val keyRing: MediaKeyRing) : FrameTransformer {
    private val sender: SFrameSender

    init {
        // Each encryptor takes its own instance from the key ring: no two encryptors of this sender
        // pair ever share a KID (and so never a (KID, CTR)).
        val pair = keyRing.sender ?: throw BeamMediaException.InvalidKeyDocument("no key document yet")
        val instance = keyRing.allocateInstance(source)
            ?: throw BeamMediaException.E2eeUnsupported()
        sender = SFrameSender(codec, pair.first, pair.second, instance)
    }

    override fun transform(kind: Int, input: ByteArray): ByteArray? {
        // No key yet: drop rather than send in clear.
        val (epoch, key) = keyRing.currentSendingKey() ?: return null
        return try {
            sender.protect(epoch.toULong(), key, input)
        } catch (error: SFrameException) {
            null
        }
    }
}

/**
 * beam-sframe-v1 decryption of one receive slot. It uses the key ring's receivers (section 7.5
 * "Receiver lifetime"): one bounded receiver per codec for the session key context (256 live KIDs
 * and tombstones), shared by every slot and kept across speaker rotations and reconnects, so a
 * frame received before a reconnect is refused as a replay after it. Failures are counted by reason
 * (`kid_limit` becomes the beacon error `sframe_kid_limit`).
 */
internal class SFrameDecryptTransformer(keyRing: MediaKeyRing) : FrameTransformer {
    private val audio: SFrameReceiver = keyRing.receivers.receiver(SFrameCodec.OPUS)
    private val video: SFrameReceiver = keyRing.receivers.receiver(SFrameCodec.VP8)
    private val reasons = ConcurrentHashMap<String, AtomicInteger>()

    override fun transform(kind: Int, input: ByteArray): ByteArray? {
        val receiver = if (kind == FrameTransformer.VIDEO) video else audio
        return try {
            receiver.unprotect(input).first
        } catch (error: SFrameException) {
            if (error.code == SFrameErrorCode.NO_KEY) return FrameTransformer.RECOVERABLE
            reasons.getOrPut(error.code.wire) { AtomicInteger() }.incrementAndGet()
            null
        }
    }

    /** Frames dropped since the last call, by reason. */
    fun takeReasons(): Map<String, Int> {
        val out = HashMap<String, Int>()
        for ((reason, count) in reasons) {
            val value = count.getAndSet(0)
            if (value > 0) out[reason] = value
        }
        return out
    }
}
