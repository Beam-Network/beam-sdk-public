package network.beam.media.contracts

import java.security.SecureRandom
import javax.crypto.AEADBadTagException
import javax.crypto.Cipher
import javax.crypto.Mac
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

enum class SFrameCodec(val wire: String) { OPUS("opus"), VP8("vp8") }

enum class SFrameErrorCode(val wire: String) {
    AUTHENTICATION_FAILED("authentication_failed"),
    NO_KEY("no_key"),
    HEADER_INVALID("header_invalid"),
    FRAME_INVALID("frame_invalid"),
    REPLAY("replay"),
    COUNTER_EXHAUSTED("counter_exhausted"),
    /** The receiver's live KIDs and tombstones are full (section 7.5); counted as `sframe_kid_limit`. */
    KID_LIMIT("kid_limit"),
}

class SFrameException(val code: SFrameErrorCode) : Exception("sframe: ${code.wire}")

/** A parsed SFrame header: KID and CTR are 64-bit unsigned (held in Long bits). */
data class SFrameHeader(val kid: ULong, val ctr: ULong, val length: Int)

data class SFrameKidParts(val senderSlot: Int, val instance: Int, val senderIndex: Int, val epochBits: Int)

/**
 * beam-sframe-v1 (docs/media-delivery.md section 7): RFC 9605 SFrame, cipher suite
 * AES_128_GCM_SHA256_128 (0x0004), KID = sender slot (16) | instance (24) | sender index (16) |
 * epoch low 8 bits, and a codec clear prefix authenticated as SFrame metadata. AES-GCM and HMAC
 * from javax.crypto.
 */
object SFrame {
    const val SCHEME = "beam-sframe-v1"
    const val CIPHER_SUITE = 0x0004
    const val KEY_BYTES = 16
    const val NONCE_BYTES = 12
    const val TAG_BYTES = 16
    const val REPLAY_WINDOW = 1024uL
    const val MLS_EXPORTER_LABEL = "SFrame 1.0 Base Key"
    const val CUSTOMER_KEY_SALT = "beam-sframe-v1 customer key"
    const val SENDER_SWITCH_DELAY_MS = 1_000L
    const val PREVIOUS_EPOCH_GRACE_MS = 5_000L
    /** Largest expansion of a frame: header (1 + 8 + 8) and tag. */
    const val MAX_OVERHEAD = 17 + TAG_BYTES

    private fun minimalBigEndian(value: ULong): ByteArray {
        val bytes = ArrayList<Byte>()
        var rest = value
        do {
            bytes.add(0, (rest and 0xffu).toByte())
            rest = rest shr 8
        } while (rest > 0u)
        return bytes.toByteArray()
    }

    /** RFC 9605 section 4.3 header with minimal field lengths. */
    fun encodeHeader(kid: ULong, ctr: ULong): ByteArray {
        var config = 0
        var kidBytes = ByteArray(0)
        var ctrBytes = ByteArray(0)
        if (kid < 8u) config = config or (kid.toInt() shl 4) else {
            kidBytes = minimalBigEndian(kid)
            config = config or 0x80 or ((kidBytes.size - 1) shl 4)
        }
        if (ctr < 8u) config = config or ctr.toInt() else {
            ctrBytes = minimalBigEndian(ctr)
            config = config or 0x08 or (ctrBytes.size - 1)
        }
        return byteArrayOf(config.toByte()) + kidBytes + ctrBytes
    }

    /** Parses the header at the start of data; extended fields must be minimal. */
    fun decodeHeader(data: ByteArray, offset: Int = 0): SFrameHeader {
        if (data.size <= offset) throw SFrameException(SFrameErrorCode.HEADER_INVALID)
        val config = data[offset].toInt() and 0xff
        var position = offset + 1
        fun field(extended: Boolean, value: Int): ULong {
            if (!extended) return value.toULong()
            val size = value + 1
            if (data.size < position + size) throw SFrameException(SFrameErrorCode.HEADER_INVALID)
            var result = 0uL
            for (index in position until position + size) result = (result shl 8) or (data[index].toULong() and 0xffu)
            if (result < 8u || minimalBigEndian(result).size != size) throw SFrameException(SFrameErrorCode.HEADER_INVALID)
            position += size
            return result
        }
        val kid = field(config and 0x80 != 0, config shr 4 and 0x07)
        val ctr = field(config and 0x08 != 0, config and 0x07)
        return SFrameHeader(kid, ctr, position - offset)
    }

    internal fun hmac(key: ByteArray, data: ByteArray): ByteArray {
        val mac = Mac.getInstance("HmacSHA256")
        // HKDF-Extract with an empty salt uses HashLen zero bytes (RFC 5869).
        mac.init(SecretKeySpec(if (key.isEmpty()) ByteArray(32) else key, "HmacSHA256"))
        return mac.doFinal(data)
    }

    fun hkdfExtract(salt: ByteArray, ikm: ByteArray): ByteArray = hmac(salt, ikm)

    fun hkdfExpand(prk: ByteArray, info: ByteArray, length: Int): ByteArray {
        val out = ByteArray(length)
        var previous = ByteArray(0)
        var written = 0
        var counter = 1
        while (written < length) {
            previous = hmac(prk, previous + info + byteArrayOf(counter.toByte()))
            val take = minOf(previous.size, length - written)
            System.arraycopy(previous, 0, out, written, take)
            written += take
            counter++
        }
        return out
    }

    private fun u64(value: ULong): ByteArray = MediaEncoding.bigEndian(value.toLong(), 8)

    /** RFC 9605 section 4.4.2 for cipher suite 0x0004. */
    fun deriveKeySalt(kid: ULong, baseKey: ByteArray): Pair<ByteArray, ByteArray> {
        val secret = hkdfExtract(ByteArray(0), baseKey)
        val suffix = u64(kid) + MediaEncoding.bigEndian(CIPHER_SUITE.toLong(), 2)
        val key = hkdfExpand(secret, "SFrame 1.0 Secret key ".toByteArray(Charsets.US_ASCII) + suffix, KEY_BYTES)
        val salt = hkdfExpand(secret, "SFrame 1.0 Secret salt ".toByteArray(Charsets.US_ASCII) + suffix, NONCE_BYTES)
        return key to salt
    }

    internal fun nonce(salt: ByteArray, ctr: ULong): ByteArray {
        val out = MediaEncoding.bigEndian(ctr.toLong(), NONCE_BYTES)
        for (index in 0 until NONCE_BYTES) out[index] = (out[index].toInt() xor salt[index].toInt()).toByte()
        return out
    }

    internal fun seal(key: ByteArray, salt: ByteArray, ctr: ULong, aad: ByteArray, plaintext: ByteArray, offset: Int = 0, length: Int = plaintext.size): ByteArray {
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, SecretKeySpec(key, "AES"), GCMParameterSpec(TAG_BYTES * 8, nonce(salt, ctr)))
        cipher.updateAAD(aad)
        return cipher.doFinal(plaintext, offset, length)
    }

    internal fun open(key: ByteArray, salt: ByteArray, ctr: ULong, aad: ByteArray, body: ByteArray, offset: Int, length: Int): ByteArray {
        if (length < TAG_BYTES) throw SFrameException(SFrameErrorCode.AUTHENTICATION_FAILED)
        return try {
            val cipher = Cipher.getInstance("AES/GCM/NoPadding")
            cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(key, "AES"), GCMParameterSpec(TAG_BYTES * 8, nonce(salt, ctr)))
            cipher.updateAAD(aad)
            cipher.doFinal(body, offset, length)
        } catch (error: AEADBadTagException) {
            throw SFrameException(SFrameErrorCode.AUTHENTICATION_FAILED)
        } catch (error: java.security.GeneralSecurityException) {
            throw SFrameException(SFrameErrorCode.AUTHENTICATION_FAILED)
        }
    }

    /** RFC 9605 section 4.4.3: header || ciphertext || tag. */
    fun encrypt(baseKey: ByteArray, kid: ULong, ctr: ULong, metadata: ByteArray, plaintext: ByteArray): ByteArray {
        if (baseKey.size != KEY_BYTES) throw SFrameException(SFrameErrorCode.NO_KEY)
        val (key, salt) = deriveKeySalt(kid, baseKey)
        val header = encodeHeader(kid, ctr)
        return header + seal(key, salt, ctr, header + metadata, plaintext)
    }

    /** RFC 9605 section 4.4.4; `keyFor` returns the base key of a KID, or null. */
    fun decrypt(keyFor: (ULong) -> ByteArray?, metadata: ByteArray, ciphertext: ByteArray): Triple<ByteArray, ULong, ULong> {
        val header = decodeHeader(ciphertext)
        val baseKey = keyFor(header.kid)
        if (baseKey == null || baseKey.size != KEY_BYTES) throw SFrameException(SFrameErrorCode.NO_KEY)
        if (ciphertext.size - header.length < TAG_BYTES) throw SFrameException(SFrameErrorCode.AUTHENTICATION_FAILED)
        val (key, salt) = deriveKeySalt(header.kid, baseKey)
        val aad = ciphertext.copyOfRange(0, header.length) + metadata
        val plaintext = open(key, salt, header.ctr, aad, ciphertext, header.length, ciphertext.size - header.length)
        return Triple(plaintext, header.kid, header.ctr)
    }

    /** Composes a KID: sender slot (16) | instance (24) | sender index (16) | epoch low 8 bits. */
    fun kid(senderSlot: Int, instance: Int, senderIndex: Int, epoch: ULong): ULong {
        require(senderSlot in 0..0xffff && instance in 0..0xffffff && senderIndex in 0..0xffff) { "sframe: KID field out of range" }
        return (senderSlot.toULong() shl 48) or (instance.toULong() shl 24) or (senderIndex.toULong() shl 8) or (epoch and 0xffu)
    }

    fun splitKid(kid: ULong): SFrameKidParts = SFrameKidParts(
        senderSlot = (kid shr 48 and 0xffffu).toInt(),
        instance = (kid shr 24 and 0xffffffu).toInt(),
        senderIndex = (kid shr 8 and 0xffffu).toInt(),
        epochBits = (kid and 0xffu).toInt(),
    )

    /** A random 24-bit instance start, drawn once per process (section 7.3). */
    val processInstanceStart: Int = SecureRandom().nextInt(0x1000000)

    /** The instance of an encryptor: the process start plus the track number, modulo 2^24. */
    fun instanceForTrack(number: Int): Int = (processInstanceStart + number) and 0xffffff

    private fun mlsVarint(length: Int): ByteArray = when {
        length < (1 shl 6) -> byteArrayOf(length.toByte())
        length < (1 shl 14) -> byteArrayOf((0x40 or (length shr 8)).toByte(), (length and 0xff).toByte())
        else -> byteArrayOf((0x80 or (length shr 24 and 0x3f)).toByte(), (length shr 16 and 0xff).toByte(), (length shr 8 and 0xff).toByte(), (length and 0xff).toByte())
    }

    private fun mlsExpandWithLabel(secret: ByteArray, label: ByteArray, context: ByteArray, length: Int): ByteArray {
        val fullLabel = "MLS 1.0 ".toByteArray(Charsets.US_ASCII) + label
        val info = byteArrayOf((length shr 8).toByte(), (length and 0xff).toByte()) + mlsVarint(fullLabel.size) + fullLabel + mlsVarint(context.size) + context
        return hkdfExpand(secret, info, length)
    }

    /** RFC 9420 section 8.5 MLS-Exporter for SHA-256 MLS cipher suites. */
    fun mlsExporter(exporterSecret: ByteArray, label: ByteArray, context: ByteArray, length: Int): ByteArray {
        require(length in 1..255 * 32) { "mls exporter: length out of range" }
        val derived = mlsExpandWithLabel(exporterSecret, label, ByteArray(0), 32)
        return mlsExpandWithLabel(derived, "exported".toByteArray(Charsets.US_ASCII), MediaEncoding.sha256(context), length)
    }

    /** The base key of an MLS epoch: MLS-Exporter("SFrame 1.0 Base Key", "", 16). */
    fun baseKeyFromMls(exporterSecret: ByteArray): ByteArray =
        mlsExporter(exporterSecret, MLS_EXPORTER_LABEL.toByteArray(Charsets.US_ASCII), ByteArray(0), KEY_BYTES)

    /** Recommended customer-backend base key of a session epoch (section 7.6). */
    fun customerBaseKey(masterSecret: ByteArray, sessionId: String, epoch: ULong): ByteArray {
        val prk = hkdfExtract(CUSTOMER_KEY_SALT.toByteArray(Charsets.US_ASCII), masterSecret)
        return hkdfExpand(prk, sessionId.toByteArray(Charsets.UTF_8) + byteArrayOf(0) + u64(epoch), KEY_BYTES)
    }

    /** Leading bytes of an encoded frame left in clear (section 7.4). */
    fun clearPrefixLength(codec: SFrameCodec, frame: ByteArray): Int {
        if (frame.isEmpty()) throw SFrameException(SFrameErrorCode.FRAME_INVALID)
        return when (codec) {
            SFrameCodec.OPUS -> 0
            SFrameCodec.VP8 -> {
                val prefix = if (frame[0].toInt() and 0x01 == 0) 10 else 3
                if (frame.size < prefix) throw SFrameException(SFrameErrorCode.FRAME_INVALID)
                prefix
            }
        }
    }

    /** Encrypts one encoded frame: clear prefix || SFrame header || ciphertext || tag. */
    fun protectFrame(codec: SFrameCodec, baseKey: ByteArray, kid: ULong, ctr: ULong, frame: ByteArray): ByteArray {
        val prefix = clearPrefixLength(codec, frame)
        val clear = frame.copyOfRange(0, prefix)
        return clear + encrypt(baseKey, kid, ctr, clear, frame.copyOfRange(prefix, frame.size))
    }

    /** Reverses protectFrame. */
    fun unprotectFrame(codec: SFrameCodec, keyFor: (ULong) -> ByteArray?, protectedFrame: ByteArray): Triple<ByteArray, ULong, ULong> {
        val prefix = clearPrefixLength(codec, protectedFrame)
        val clear = protectedFrame.copyOfRange(0, prefix)
        val (plaintext, kid, ctr) = decrypt(keyFor, clear, protectedFrame.copyOfRange(prefix, protectedFrame.size))
        return Triple(clear + plaintext, kid, ctr)
    }
}

/** Derived key and salt per KID, refreshed when the base key changes; bounded against forged KIDs. */
internal class SFrameKeyCache {
    private class Entry(val baseKey: ByteArray, val key: ByteArray, val salt: ByteArray)
    private val entries = HashMap<ULong, Entry>()

    fun get(kid: ULong, baseKey: ByteArray): Pair<ByteArray, ByteArray> {
        entries[kid]?.let { if (it.baseKey.contentEquals(baseKey)) return it.key to it.salt }
        if (entries.size >= 512) entries.clear()
        val (key, salt) = SFrame.deriveKeySalt(kid, baseKey)
        entries[kid] = Entry(baseKey.copyOf(), key, salt)
        return key to salt
    }
}

/**
 * One encryptor instance (one outbound track): sender index and slot from the key provider, a
 * 24-bit instance and a counter per KID. Thread-safe: the counter is reserved under the lock before
 * encrypting, so concurrent calls never share one and a counter is never reused.
 */
class SFrameSender(val codec: SFrameCodec, val senderIndex: Int, val senderSlot: Int, val instance: Int) {
    private val counters = HashMap<ULong, ULong>()
    private val exhausted = HashSet<ULong>()
    private val keys = SFrameKeyCache()

    init {
        SFrame.kid(senderSlot, instance, senderIndex, 0u)
    }

    fun kid(epoch: ULong): ULong = SFrame.kid(senderSlot, instance, senderIndex, epoch)

    fun protect(epoch: ULong, baseKey: ByteArray, frame: ByteArray): ByteArray {
        if (baseKey.size != SFrame.KEY_BYTES) throw SFrameException(SFrameErrorCode.NO_KEY)
        val prefix = SFrame.clearPrefixLength(codec, frame)
        val kid = kid(epoch)
        val (ctr, derived) = synchronized(this) {
            if (kid in exhausted) throw SFrameException(SFrameErrorCode.COUNTER_EXHAUSTED)
            val reserved = counters[kid] ?: 0uL
            if (reserved == ULong.MAX_VALUE) exhausted.add(kid) else counters[kid] = reserved + 1u
            reserved to keys.get(kid, baseKey)
        }
        val clear = frame.copyOfRange(0, prefix)
        val header = SFrame.encodeHeader(kid, ctr)
        return clear + header + SFrame.seal(derived.first, derived.second, ctr, header + clear, frame, prefix, frame.size - prefix)
    }
}

/**
 * Per-KID replay window (RFC 9605 section 7.4): highest counter and counters seen within 1,024
 * below. A window revived from a tombstone refuses every counter at or below its [floor].
 */
internal class SFrameReplayWindow(val floor: ULong? = null) {
    private var highest: ULong? = null
    private val seen = HashSet<ULong>()

    /** The highest authenticated counter (or the floor): what a tombstone keeps. */
    val top: ULong?
        get() {
            val high = highest ?: return floor
            val low = floor ?: return high
            return if (high > low) high else low
        }

    fun accept(ctr: ULong): Boolean {
        floor?.let { if (ctr <= it) return false }
        val top = highest
        if (top != null) {
            if (top >= SFrame.REPLAY_WINDOW && ctr <= top - SFrame.REPLAY_WINDOW) return false
            if (ctr in seen) return false
        }
        seen.add(ctr)
        if (top == null || ctr > top) {
            highest = ctr
            if (ctr >= SFrame.REPLAY_WINDOW) {
                val floor = ctr - SFrame.REPLAY_WINDOW
                seen.removeAll { it <= floor }
            }
        }
        return true
    }
}

/**
 * Decrypts the frames of one inbound track or receive slot (rotating speakers included): base keys
 * by epoch (one per low 8 bits), and per KID a derived key and a replay window (section 7.5).
 * Thread-safe.
 *
 * - Per-KID state is created only after a frame of that KID authenticates: forged frames with
 *   arbitrary KIDs cost CPU, never memory.
 * - At most [maxKids] live KIDs (256): beyond, the least recently used one is evicted into a
 *   tombstone (KID -> highest authenticated CTR), so when it returns only counters above it are
 *   accepted. A new KID is refused (`kid_limit`) only when [maxTombstones] (4,096) are held.
 * - Removing or replacing an epoch drops its KIDs and tombstones, and the receiver never installs
 *   that epoch again (the last 64 removed epochs are remembered, older ones fall below a floor).
 *   A new session uses a new receiver; a reconnect within the session keeps it (one receiver per
 *   session key context and codec: [SFrameSessionReceivers]).
 *
 * Bounds that are not positive fall back to the contract's (vectors lower them to test the rules).
 */
class SFrameReceiver(val codec: SFrameCodec, maxKids: Int = MAX_KIDS, maxTombstones: Int = MAX_TOMBSTONES) {
    companion object {
        /** Live KIDs with state per receiver (section 7.5). */
        const val MAX_KIDS = 256
        /** Tombstones of evicted KIDs per receiver. */
        const val MAX_TOMBSTONES = 4_096
        /** Removed or replaced epochs a receiver remembers (older ones fall below its floor). */
        const val REMOVED_EPOCHS = 64
    }

    private class Epoch(val epoch: ULong, val baseKey: ByteArray)
    private class KidState(var baseKey: ByteArray, var key: ByteArray, var salt: ByteArray, val window: SFrameReplayWindow)

    val maxKids: Int = if (maxKids > 0) maxKids else MAX_KIDS
    val maxTombstones: Int = if (maxTombstones > 0) maxTombstones else MAX_TOMBSTONES
    private val epochs = HashMap<Int, Epoch>()
    /** Live KIDs in least-recently-used order (insertion order, refreshed on every accepted frame). */
    private val kids = LinkedHashMap<ULong, KidState>()
    private val tombstones = HashMap<ULong, ULong>()
    private val removed = ArrayDeque<ULong>()
    private var removedFloor: ULong? = null

    /** Live KIDs with state (for tests and metrics). */
    val kidCount: Int
        @Synchronized get() = kids.size

    /** Tombstones of evicted KIDs (for tests and metrics). */
    val tombstoneCount: Int
        @Synchronized get() = tombstones.size

    /**
     * Installs an epoch's key. Installing the epoch already held (same epoch and key) changes
     * nothing; an older epoch with the same low 8 bits is replaced (and remembered as removed). An
     * epoch this receiver removed or replaced, or older than the one it holds for those low bits,
     * is ignored.
     */
    @Synchronized
    fun setEpoch(epoch: ULong, baseKey: ByteArray) {
        if (wasRemoved(epoch)) return
        val bits = (epoch and 0xffu).toInt()
        val current = epochs[bits]
        if (current != null && current.epoch > epoch) return
        if (current != null && current.epoch == epoch && current.baseKey.contentEquals(baseKey)) return
        epochs[bits] = Epoch(epoch, baseKey.copyOf())
        if (current != null && current.epoch != epoch) {
            markRemoved(current.epoch)
            dropKids(bits)
        }
    }

    /** Drops an epoch's key and its KIDs' state (after the previous-epoch grace); it is never installed again. */
    @Synchronized
    fun removeEpoch(epoch: ULong) {
        val bits = (epoch and 0xffu).toInt()
        if (epochs[bits]?.epoch != epoch) return
        epochs.remove(bits)
        dropKids(bits)
        markRemoved(epoch)
    }

    private fun wasRemoved(epoch: ULong): Boolean {
        removedFloor?.let { if (epoch <= it) return true }
        return epoch in removed
    }

    private fun markRemoved(epoch: ULong) {
        if (epoch in removed) return
        removed.addLast(epoch)
        if (removed.size > REMOVED_EPOCHS) {
            val oldest = removed.removeFirst()
            val floor = removedFloor
            if (floor == null || oldest > floor) removedFloor = oldest
        }
    }

    private fun dropKids(bits: Int) {
        kids.keys.removeAll { (it and 0xffu).toInt() == bits }
        tombstones.keys.removeAll { (it and 0xffu).toInt() == bits }
    }

    @Synchronized
    fun unprotect(protectedFrame: ByteArray): Triple<ByteArray, ULong, ULong> {
        val prefix = SFrame.clearPrefixLength(codec, protectedFrame)
        val header = SFrame.decodeHeader(protectedFrame, prefix)
        val epoch = epochs[(header.kid and 0xffu).toInt()] ?: throw SFrameException(SFrameErrorCode.NO_KEY)
        val bodyStart = prefix + header.length
        val bodyLength = protectedFrame.size - bodyStart
        if (bodyLength < SFrame.TAG_BYTES) throw SFrameException(SFrameErrorCode.AUTHENTICATION_FAILED)
        // A new KID's key is derived without being kept until its frame authenticates.
        val known = kids[header.kid]
        val (key, salt) = if (known != null && known.baseKey.contentEquals(epoch.baseKey)) {
            known.key to known.salt
        } else {
            SFrame.deriveKeySalt(header.kid, epoch.baseKey)
        }
        val clear = protectedFrame.copyOfRange(0, prefix)
        val aad = protectedFrame.copyOfRange(prefix, bodyStart) + clear
        val plaintext = SFrame.open(key, salt, header.ctr, aad, protectedFrame, bodyStart, bodyLength)
        val state = if (known != null) {
            known.baseKey = epoch.baseKey
            known.key = key
            known.salt = salt
            known
        } else {
            val tombstone = tombstones[header.kid]
            if (tombstone != null && header.ctr <= tombstone) throw SFrameException(SFrameErrorCode.REPLAY)
            if (kids.size >= maxKids) {
                val held = tombstones.size - (if (tombstone != null) 1 else 0)
                if (held >= maxTombstones) throw SFrameException(SFrameErrorCode.KID_LIMIT)
                val lru = kids.entries.iterator()
                val (lruKid, lruState) = lru.next()
                lru.remove()
                lruState.window.top?.let { tombstones[lruKid] = it }
            }
            tombstones.remove(header.kid)
            KidState(epoch.baseKey, key, salt, SFrameReplayWindow(tombstone)).also { kids[header.kid] = it }
        }
        if (!state.window.accept(header.ctr)) throw SFrameException(SFrameErrorCode.REPLAY)
        // Most recently used last.
        kids.remove(header.kid)
        kids[header.kid] = state
        return Triple(clear + plaintext, header.kid, header.ctr)
    }
}

/**
 * The SFrame receive state of one session key context (section 7.5 "Receiver lifetime", S40): one
 * bounded receiver per codec, shared by every receive slot and connection of the session and kept
 * across reconnects. Mirrors the reference `SFrameSessionReceivers` of the media contracts.
 *
 * Receiver state belongs to the session's key context, not to a connection: a receiver made per
 * connection would start with empty replay windows after a reconnect that an untrusted SFU can
 * force, and accept again every frame of the current epoch. Create it when the session's key
 * context starts, install and remove epochs through it, and hand [receiver] to every receive slot
 * of every connection of that session, the ones opened after a reconnect included. Reinstalling the
 * held epochs after a reconnect changes nothing, and an epoch removed before it stays removed. A new
 * session or key context uses a new instance. Thread-safe.
 */
class SFrameSessionReceivers(
    val sessionId: String,
    maxKids: Int = SFrameReceiver.MAX_KIDS,
    maxTombstones: Int = SFrameReceiver.MAX_TOMBSTONES,
) {
    private val receivers: Map<SFrameCodec, SFrameReceiver> =
        SFrameCodec.entries.associateWith { SFrameReceiver(it, maxKids, maxTombstones) }

    /** The receiver every slot of this session uses for [codec] (the same object on every call). */
    fun receiver(codec: SFrameCodec): SFrameReceiver = receivers.getValue(codec)

    /** Installs an epoch's key in every codec's receiver ([SFrameReceiver.setEpoch]). */
    fun setEpoch(epoch: ULong, baseKey: ByteArray) {
        for (receiver in receivers.values) receiver.setEpoch(epoch, baseKey)
    }

    /** Removes an epoch from every codec's receiver; it is never installed again in this session. */
    fun removeEpoch(epoch: ULong) {
        for (receiver in receivers.values) receiver.removeEpoch(epoch)
    }

    /** Decrypts one frame of [codec] with the session's receiver for it. */
    fun unprotect(codec: SFrameCodec, protectedFrame: ByteArray): Triple<ByteArray, ULong, ULong> =
        receiver(codec).unprotect(protectedFrame)
}
